#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>

#include <algorithm>
#include <charconv>
#include <base/EnumReflection.h>
#include <base/scope_guard.h>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeSessionsEndedByFence;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_STATUS_OF_INSERT;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_join_throw_before_confirmation[];
    extern const char smt_commit_write_zk_fail_before_op[];
    extern const char smt_commit_write_zk_fail_after_op[];
    extern const char smt_commit_merge_mutate_zk_fail_before_op[];
    extern const char smt_commit_merge_mutate_zk_fail_after_op[];
    extern const char smt_commit_partition_zk_fail_before_op[];
    extern const char smt_commit_partition_zk_fail_after_op[];
}

using namespace SharedMergeTree;
using zkutil::joinZooKeeperPath;
using zkutil::makeCheckRequest;
using zkutil::makeCreateRequest;
using zkutil::makeRemoveRequest;
using zkutil::makeSetRequest;
using Coordination::Error;
using Coordination::Requests;
using Coordination::Responses;

namespace
{

void checkFeatures(zkutil::ZooKeeper & keeper)
{
    for (auto feature : {KeeperFeatureFlag::MULTI_READ, KeeperFeatureFlag::CHECK_NOT_EXISTS,
                         KeeperFeatureFlag::CREATE_IF_NOT_EXISTS, KeeperFeatureFlag::CHECK_STAT})
        if (!keeper.isFeatureEnabled(feature))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SharedMergeTree requires Keeper feature {}", magic_enum::enum_name(feature));
}

void checkComponent(std::string_view name)
{
    if (name == "replicas" || name == "dropped")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Reserved SharedMergeTree node name {}", name);
    if (name.empty() || name == "." || name == ".." || name.find_first_of("/\0", 0, 2) != std::string_view::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid SharedMergeTree node name");
}

void checkPartition(std::string_view partition)
{
    checkComponent(partition);
    if (!isValidPartitionID(partition))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid SharedMergeTree partition id");
}

void checkTokenHash(const String & hash, const String & partition)
{
    if (!hash.starts_with(partition + "_"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The deduplication hash {} does not begin with the partition id {}", hash, partition);
}

Int64 suffix(std::string_view name, std::string_view prefix)
{
    if (name.starts_with(prefix))
    {
        auto digits = name.substr(prefix.size());
        if (digits.size() >= 10 && (digits.size() == 10 || digits.front() != '0') && digits.front() >= '0' && digits.front() <= '9')
        {
            Int64 result;
            auto [end, error] = std::from_chars(digits.data(), digits.data() + digits.size(), result);
            if (error == std::errc{} && end == digits.data() + digits.size())
                return result;
        }
    }

    throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid SharedMergeTree sequential node '{}'", name);
}

void persistent(Requests & ops, const String & path, const String & data = {})
{
    ops.emplace_back(makeCreateRequest(path, data, zkutil::CreateMode::Persistent));
}

void checkPathComponents(std::string_view path)
{
    checkKeeperPath(path);
    while (!path.empty())
    {
        path.remove_prefix(1);
        const auto component = path.substr(0, path.find('/'));
        if (component == "format" || component == "replicas" || component == "dropped"
            || component.starts_with("table-") || component.starts_with("dropping-")
            || component.starts_with("recovering-") || component.starts_with("abandoning-"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Reserved SharedMergeTree path component '{}'", component);
        path.remove_prefix(component.size());
    }
}

void prepareAncestors(zkutil::ZooKeeper & keeper, Requests & ops, const String & path)
{
    Strings parents;
    for (auto pos = path.find('/', 1); pos != String::npos; pos = path.find('/', pos + 1))
        parents.emplace_back(path.substr(0, pos));
    if (parents.empty())
        return;

    /// A replicated database keeps its name in the root node even after it
    /// removes the last replica. Checking only the children can miss a drop.
    auto reads = keeper.tryGet(parents);
    for (size_t i = 0; i < parents.size(); ++i)
    {
        const auto & parent = parents[i];
        const auto & read = reads[i];
        if (read.error == Error::ZNONODE)
        {
            /// A concurrent creator must make us re-read its data and markers.
            persistent(ops, parent);
            continue;
        }
        if (read.error != Error::ZOK)
            throw Coordination::Exception::fromPath(read.error, parent);
        if (!read.data.empty() || read.stat.ephemeralOwner)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "SharedMergeTree ancestor {} has data or is ephemeral", parent);
        ops.emplace_back(checkIdentity(parent, read.stat.czxid, read.stat.version));
        for (const auto * reserved : {"format", "replicas", "dropped", "max_log_ptr"})
            ops.emplace_back(makeCheckRequest(joinZooKeeperPath(parent, reserved), -1, true));
    }
}

void checkCreateResult(Error code, const Requests & ops, const Responses & responses)
{
    if (code == Error::ZNODEEXISTS)
    {
        const auto & op = ops.at(zkutil::getFailedOpIndex(code, responses));
        if (const auto * check = dynamic_cast<const Coordination::CheckRequest *>(op.get()); check && check->not_exists)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Reserved table or database marker {} exists", check->path);
    }
    zkutil::KeeperMultiException::check(code, ops, responses);
}

/// Only Keeper knows the name of an ephemeral sequential node until we
/// receive the response. Do not lose that name to a local memory limit.
/// `take_names` moves the names of the new nodes out of the responses.
Error tryCreateFences(
    zkutil::ZooKeeper & keeper, bool finalize_on_loss, const Requests & ops, Responses & responses, const std::function<void()> & take_names)
{
    static const String reason = "Lost the name of a SharedMergeTree fence";
    responses.reserve(ops.size());
    {
        LockMemoryExceptionInThread lock(VariableContext::Global);
        try
        {
            auto code = tryWrite(keeper, ops, responses);
            if (code == Error::ZOK)
                take_names();
            return code;
        }
        catch (const Coordination::Exception &)
        {
            /// A Keeper rejection creates nothing. On a timeout the client
            /// already ends the session and expires its ephemeral nodes.
            throw;
        }
        catch (...)
        {
            if (finalize_on_loss && !keeper.expired())
            {
                tryLogCurrentException("SharedMergeTreeKeeper", reason);
                keeper.finalize(reason);
            }
            throw;
        }
    }
}

String takeName(const Coordination::ResponsePtr & response)
{
    return std::move(dynamic_cast<Coordination::CreateResponse &>(*response).path_created);
}

Error tryCreateSequentialFence(
    zkutil::ZooKeeper & keeper, bool finalize_on_loss, const Requests & ops, Responses & responses, String & fence)
{
    return tryCreateFences(keeper, finalize_on_loss, ops, responses, [&] { fence = takeName(responses.back()); });
}

String createSequentialFence(zkutil::ZooKeeper & keeper, bool finalize_on_loss, const Requests & ops)
{
    Responses responses;
    String fence;
    auto code = tryCreateSequentialFence(keeper, finalize_on_loss, ops, responses, fence);
    zkutil::KeeperMultiException::check(code, ops, responses);
    return fence;
}

/// Overlapping and adjacent ranges become one.
VectorWithMemoryTracking<BlockRange> joinRanges(VectorWithMemoryTracking<BlockRange> ranges)
{
    std::ranges::sort(ranges, {}, &BlockRange::first);
    VectorWithMemoryTracking<BlockRange> result;
    for (const auto & range : ranges)
    {
        if (!result.empty() && range.first <= result.back().last + 1)
            result.back().last = std::max(result.back().last, range.last);
        else
            result.push_back(range);
    }
    return result;
}

void appendLog(Requests & ops, const String & table, const String & data)
{
    ops.emplace_back(makeCreateRequest(joinZooKeeperPath(table, "log/log-"), data, zkutil::CreateMode::PersistentSequential));
}

void closeFreshAuthor(Requests & ops, const String & table, const LogEntry & entry)
{
    if (entry.id != AttemptID{entry.epoch, 'f', 0}.toString() || entry.resolved != Resolved{})
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a fresh epoch for entry {}", entry.id);
    persistent(ops, joinZooKeeperPath(table, "closed_epochs", entry.epoch), serializeRecord(ClosedEpoch{entry.created, {}}));
}

void closeEpoch(
    Requests & ops, const String & table, const String & epoch, Int64 czxid, const LogEntry & close, bool remove_active,
    std::optional<SharedMergeTreeKeeper::Observation> observation = {})
{
    if (close.type != "close epoch" || close.closed != epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a log entry closing epoch {}", epoch);
    if (observation && (remove_active || observation->epoch_cversion == -1 || observation->alive_version == -1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid observation of epoch {}", epoch);

    const auto path = joinZooKeeperPath(table, "epochs", epoch);
    /// A reconnect changes the child version even if the session has already
    /// expired again. Check the version of `alive` directly as well, without
    /// relying on a set to change the child version of its parent.
    ops.emplace_back(checkIdentity(path, czxid, -1, observation ? observation->epoch_cversion : -1));
    /// Leave another process's liveness node alone. If it reconnects, removing its
    /// epoch will fail with `ZNOTEMPTY` and abort this entire multi.
    if (remove_active)
        ops.emplace_back(makeRemoveRequest(path + "/active", -1));
    ops.emplace_back(makeRemoveRequest(path + "/alive", observation ? observation->alive_version : -1));
    ops.emplace_back(makeRemoveRequest(path + "/position", -1));
    ops.emplace_back(makeRemoveRequest(path, -1));
    persistent(ops, joinZooKeeperPath(table, "closed_epochs", epoch), serializeRecord(ClosedEpoch{close.created, {}}));
    appendLog(ops, table, serializeRecord(close));
}

bool sameOwner(const Replica & lhs, const Replica & rhs)
{
    return lhs.server == rhs.server && lhs.table_uuid == rhs.table_uuid && lhs.table_uuid != "00000000000000000000000000000000";
}

struct EpochState
{
    bool open = false;
    bool active = false;
    Int64 czxid = -1;
    std::optional<SharedMergeTreeKeeper::Observation> observation;
    std::optional<String> data_directory;
    UInt64 session_timeout_ms = 0;
    ClosedEpochs compacted;
    Int32 version = 0;
};

/// Reading the proofs separately can miss one that the cleaner has just compacted.
EpochState readEpoch(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & storage, const String & replica, const Replica * previous)
{
    const auto & table = storage.tablePath();
    const auto list = table + "/closed_epochs";
    Strings paths{list};
    if (previous)
    {
        const auto path = table + "/epochs/" + previous->epoch;
        paths.push_back(path);
        paths.push_back(list + "/" + previous->epoch);
        paths.push_back(path + "/active");
        paths.push_back(path + "/position");
        paths.push_back(path + "/alive");
    }

    /// The table may have been dropped and its path reused since reading the member.
    paths.push_back(storage.markerPath());
    auto reads = keeper.tryGet(paths);
    if (auto code = reads[paths.size() - 1].error; code != Error::ZOK)
        throw Coordination::Exception::fromPath(code, paths.back());
    if (reads[0].error == Error::ZNONODE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", list);
    for (size_t i = 0; i < paths.size(); ++i)
        if (reads[i].error != Error::ZOK && !(i && reads[i].error == Error::ZNONODE))
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);

    EpochState result;
    result.compacted = parseRecord<ClosedEpochs>(reads[0].data);
    result.version = reads[0].stat.version;
    if (!previous)
        return result;

    result.open = reads[1].error == Error::ZOK;
    result.active = reads[3].error == Error::ZOK;
    if (reads[2].error == Error::ZOK)
        parseRecord<ClosedEpoch>(reads[2].data);
    const bool closed = reads[2].error == Error::ZOK || std::ranges::contains(result.compacted.epochs, previous->epoch);
    if (result.open == closed)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Inconsistent epoch {} for replica {} in {}", previous->epoch, replica, table);
    if (result.open)
    {
        result.czxid = reads[1].stat.czxid;
        auto epoch = parseRecord<Epoch>(reads[1].data);
        if (epoch.replica != replica || epoch.server != previous->server)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Epoch {} does not belong to replica {} in {}", previous->epoch, replica, table);
        if (reads[4].error != Error::ZOK || reads[4].stat.ephemeralOwner || reads[4].stat.czxid != result.czxid)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing or invalid position for epoch {} in {}", previous->epoch, table);
        parseRecord<Position>(reads[4].data);
        const auto & alive = reads[5];
        if (alive.error != Error::ZOK || alive.stat.ephemeralOwner || alive.stat.czxid != result.czxid
            || alive.stat.numChildren || !alive.data.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing or invalid sign of life for epoch {} in {}", previous->epoch, table);
        result.observation = SharedMergeTreeKeeper::Observation{reads[1].stat.cversion, alive.stat.version};
        result.data_directory = std::move(epoch.data_directory);
        result.session_timeout_ms = epoch.session_timeout_ms;
    }
    if (result.active && parseRecord<Active>(reads[3].data).server != previous->server)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong active server for epoch {} in {}", previous->epoch, table);
    return result;
}

}

SharedMergeTreeBlockNumbers::SharedMergeTreeBlockNumbers(String partition_, Int64 base_)
    : partition(std::move(partition_)), base(base_)
{
    if (base < 0 || base > MergeTreePartInfo::MAX_BLOCK_NUMBER)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad block number base {} for partition {}", base, partition);
}

Int64 SharedMergeTreeBlockNumbers::fromNodeName(std::string_view name) const
{
    Int64 value = suffix(name, "block-");
    if (value > MergeTreePartInfo::MAX_BLOCK_NUMBER - base)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "No block numbers left in partition {}", partition);
    return value + base;
}

CommittingBlock SharedMergeTreeBlockNumbers::parse(std::string_view name, std::string_view data) const
{
    ReadBufferFromString in(data);
    auto op = deserializeCommittingBlockOpFromBuffer(in);
    assertEOF(in);
    if (serializeCommittingBlockOpToString(op) != data)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Noncanonical block operation for partition {}", partition);
    return {op, fromNodeName(name)};
}

SharedMergeTreeKeeper::SharedMergeTreeKeeper(TableMarker marker_, RegistryEntry registry_, bool has_recovery_)
    : marker(std::move(marker_)), registry(std::move(registry_)), has_recovery(has_recovery_)
{
    /// Validate even locally constructed identities before deriving paths from them.
    serializeRecord(marker);
    serializeRecord(registry);
    checkPathComponents(marker.root);
    checkPathComponents(tablePath());
    if (tablePath() == marker.root || tablePath().starts_with(marker.root + "/") || marker.root.starts_with(tablePath() + "/"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SharedMergeTree table path {} overlaps root {}", tablePath(), marker.root);
    if (marker.incarnation != registry.incarnation || marker.root_id != registry.root_id || marker.shards != registry.shards)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "SharedMergeTree marker and registry disagree for {}", registry.table_path);
}

String SharedMergeTreeKeeper::newEpoch(const zkutil::ZooKeeper & keeper, const UUID & random) const
{
    /// Two copies of a server can have the same random state. Different
    /// sessions must not claim the same epoch, even for the same table.
    /// The incarnation separates owners of references across tables.
    SipHash hash;
    auto incarnation = parseUUID({reinterpret_cast<const UInt8 *>(marker.incarnation.data()), marker.incarnation.size()});
    hash.update(incarnation.toUnderType());
    hash.update(keeper.getClientID());
    hash.update(random.toUnderType());
    return getSipHash128AsHexString(hash);
}

String SharedMergeTreeKeeper::markerPath() const
{
    return joinZooKeeperPath(tablePath(), "table-" + marker.incarnation);
}

String SharedMergeTreeKeeper::metadataPath() const
{
    return joinZooKeeperPath(tablePath(), "metadata");
}

String SharedMergeTreeKeeper::columnsPath() const
{
    return joinZooKeeperPath(tablePath(), "columns");
}

String SharedMergeTreeKeeper::partsPath() const
{
    return joinZooKeeperPath(tablePath(), "parts");
}

String SharedMergeTreeKeeper::detachedPath() const
{
    return joinZooKeeperPath(tablePath(), "detached");
}

String SharedMergeTreeKeeper::mutationsPath() const
{
    return joinZooKeeperPath(tablePath(), "mutations");
}

String SharedMergeTreeKeeper::blockNumbersPath(const String & partition) const
{
    checkPartition(partition);
    return joinZooKeeperPath(tablePath(), "block_numbers", partition);
}

String SharedMergeTreeKeeper::jobsPath(const String & partition) const
{
    checkPartition(partition);
    return joinZooKeeperPath(tablePath(), "jobs", partition);
}

String SharedMergeTreeKeeper::replicaPath(const String & name) const
{
    checkComponent(name);
    return joinZooKeeperPath(tablePath(), "members", name);
}

String SharedMergeTreeKeeper::epochPath(const String & epoch) const
{
    checkComponent(epoch);
    return joinZooKeeperPath(tablePath(), "epochs", epoch);
}

String SharedMergeTreeKeeper::activePath(const String & epoch) const
{
    return epochPath(epoch) + "/active";
}

String SharedMergeTreeKeeper::alivePath(const String & epoch) const
{
    return epochPath(epoch) + "/alive";
}

String SharedMergeTreeKeeper::positionPath(const String & epoch) const
{
    return epochPath(epoch) + "/position";
}

String SharedMergeTreeKeeper::tokenPath(const String & hash) const
{
    checkComponent(hash);
    return joinZooKeeperPath(tablePath(), "deduplication_hashes", hash);
}

String SharedMergeTreeKeeper::recoveryPath() const
{
    return joinZooKeeperPath(tablePath(), "recovery");
}

String SharedMergeTreeKeeper::replacedPath() const
{
    return joinZooKeeperPath(tablePath(), "replaced");
}

String SharedMergeTreeKeeper::cleanerPath() const
{
    return joinZooKeeperPath(tablePath(), "cleaner");
}

String SharedMergeTreeKeeper::cleaningPath() const
{
    return joinZooKeeperPath(tablePath(), "cleaning");
}

String SharedMergeTreeKeeper::lastCleaningPath() const
{
    return joinZooKeeperPath(tablePath(), "last_cleaning");
}

String SharedMergeTreeKeeper::retiredPath(const String & uid) const
{
    checkComponent(uid);
    return joinZooKeeperPath(tablePath(), "retired", uid);
}

String SharedMergeTreeKeeper::referencesPath(const String & uid) const
{
    checkComponent(uid);
    return joinZooKeeperPath(marker.root, "refs", uid);
}

String SharedMergeTreeKeeper::referencePath(const String & owner, const String & referrer) const
{
    checkComponent(referrer);
    return joinZooKeeperPath(referencesPath(owner), referrer);
}

String SharedMergeTreeKeeper::logPath() const
{
    return joinZooKeeperPath(tablePath(), "log");
}

String SharedMergeTreeKeeper::logPath(Int64 sequence) const
{
    if (sequence < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Negative log sequence {}", sequence);
    return fmt::format("{}/log-{:010}", logPath(), sequence);
}

Int64 SharedMergeTreeKeeper::parseLogName(std::string_view name)
{
    return suffix(name, "log-");
}

RootID SharedMergeTreeKeeper::initializeRoot(zkutil::ZooKeeper & keeper, const String & root, const String & candidate_id)
{
    checkFeatures(keeper);
    checkPathComponents(root);
    RootID candidate{candidate_id, {}};
    const auto path = joinZooKeeperPath(root, "id");
    Requests ops;
    prepareAncestors(keeper, ops, root);
    const auto root_index = ops.size();
    persistent(ops, root);
    persistent(ops, path, serializeRecord(candidate));
    for (const auto * dir : {"tables", "dropped_tables", "refs", "creating"})
        persistent(ops, joinZooKeeperPath(root, dir));

    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == root_index)
        return parseRecord<RootID>(keeper.get(path));
    checkCreateResult(code, ops, responses);
    return candidate;
}

SharedMergeTreeKeeper::Creation SharedMergeTreeKeeper::reserveIncarnation(
    zkutil::ZooKeeper & keeper, const String & root, const String & root_id, const UUID & random)
{
    checkFeatures(keeper);
    checkPathComponents(root);
    Coordination::Stat stat;
    const auto id_path = root + "/id";
    if (parseRecord<RootID>(keeper.get(id_path, &stat)).root_id != root_id)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Wrong SharedMergeTree root id for {}", root);

    Creation result({}, {}, root_id);
    /// An unused reservation blocks no other operation. Losing its name
    /// does not justify ending the session of all the other tables.
    result.fence = createSequentialFence(keeper, /* finalize_on_loss */ false, {
        checkIdentity(id_path, stat.czxid, stat.version),
        makeCreateRequest(root + "/creating/create-", "", zkutil::CreateMode::EphemeralSequential)});
    SCOPE_FAIL({
        try
        {
            result.cancel(keeper);
        }
        catch (...)
        {
            tryLogCurrentException("SharedMergeTreeKeeper", "Cannot release an unused creation fence");
        }
    });
    const auto number = suffix(zkutil::zooKeeperNodeName(result.fence), "create-");
    /// The sequential number distinguishes cloned random generators. The
    /// random value distinguishes equal numbers after a Keeper restore.
    SipHash hash;
    hash.update(parseUUID({reinterpret_cast<const UInt8 *>(root_id.data()), root_id.size()}).toUnderType());
    hash.update(number);
    hash.update(random.toUnderType());
    result.id = getSipHash128AsHexString(hash);
    return result;
}

void SharedMergeTreeKeeper::Creation::cancel(zkutil::ZooKeeper & keeper)
{
    if (state != State::Reserved || fence.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Only an unused SharedMergeTree reservation can be cancelled");
    auto code = keeper.tryRemove(fence);
    if (code != Error::ZOK && code != Error::ZNONODE)
        throw Coordination::Exception::fromPath(code, fence);
    state = State::Refused;
}

void SharedMergeTreeKeeper::checkCreation(const Creation & creation) const
{
    if (creation.id != marker.incarnation || creation.root_id != marker.root_id || !creation.fence.starts_with(marker.root + "/creating/create-"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong SharedMergeTree reservation for {}", tablePath());
}

bool SharedMergeTreeKeeper::resolveCreate(zkutil::ZooKeeper & keeper, Creation & creation) const
{
    checkCreation(creation);
    if (creation.state == Creation::State::Reserved)
        creation.cancel(keeper);
    if (creation.state != Creation::State::Sent)
        return creation.state == Creation::State::Created;

    auto code = keeper.tryRemove(creation.fence);
    if (code == Error::ZOK)
    {
        creation.state = Creation::State::Absent;
        return false;
    }
    if (code != Error::ZNONODE)
        throw Coordination::Exception::fromPath(code, creation.fence);

    keeper.sync(marker.root);
    Strings paths{
        joinZooKeeperPath(marker.root, "tables", marker.incarnation),
        joinZooKeeperPath(marker.root, "dropped_tables", marker.incarnation)};
    auto reads = keeper.tryGet(paths);
    bool created = false;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (reads[i].error == Error::ZNONODE)
            continue;
        if (reads[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
        const auto location = parseRecord<RegistryEntry>(reads[i].data);
        if (created || location.incarnation != marker.incarnation || location.root_id != marker.root_id || location.table_path != tablePath())
            throw Exception(ErrorCodes::METADATA_MISMATCH, "Conflicting SharedMergeTree registry entry at {}", paths[i]);
        created = true;
    }
    creation.state = created ? Creation::State::Created : Creation::State::Absent;
    return created;
}

void SharedMergeTreeKeeper::createTable(zkutil::ZooKeeper & keeper, const LogEntry & create, Creation & creation) const
{
    auto ops = prepareCreate(keeper, create, creation);
    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZOK)
        creation.state = Creation::State::Created;
    else
    {
        creation.state = Creation::State::Refused;
        auto removed = keeper.tryRemove(creation.fence);
        if (removed != Error::ZOK && removed != Error::ZNONODE)
            throw Coordination::Exception::fromPath(removed, creation.fence);
    }
    checkCreateResult(code, ops, responses);
}

Requests SharedMergeTreeKeeper::prepareCreate(zkutil::ZooKeeper & keeper, const LogEntry & create, Creation & creation) const
{
    checkCreation(creation);
    if (creation.state != Creation::State::Reserved)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Already used SharedMergeTree reservation for {}", tablePath());
    checkFeatures(keeper);
    Coordination::Stat root_stat;
    const auto id_path = marker.root + "/id";
    if (parseRecord<RootID>(keeper.get(id_path, &root_stat)).root_id != marker.root_id)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Wrong SharedMergeTree root id for {}", tablePath());
    if (create.type != "create" || create.metadata_version != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a create entry at metadata version zero");
    auto data = serializeRecord(create);
    Requests ops{checkIdentity(id_path, root_stat.czxid, root_stat.version), makeRemoveRequest(creation.fence, -1)};
    prepareAncestors(keeper, ops, tablePath());
    Coordination::Stat stat;
    if (keeper.exists(tablePath(), &stat))
    {
        if (stat.ephemeralOwner || stat.dataLength != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an empty persistent node at {}", tablePath());
        if (stat.numChildren)
            throw Coordination::Exception::fromPath(Error::ZNODEEXISTS, tablePath());
        ops.emplace_back(makeCheckRequest(tablePath(), -1, false, Coordination::Stat{
            .czxid = stat.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = stat.version, .cversion = stat.cversion,
            .aversion = -1, .ephemeralOwner = 0, .dataLength = 0, .numChildren = 0, .pzxid = -1}));
    }
    else
        persistent(ops, tablePath());
    persistent(ops, markerPath(), serializeRecord(marker));
    Format format;
    Recovery recovery;
    if (has_recovery)
    {
        format.features.emplace_back(Format::recovery);
        recovery = {.generation = 1, .state = "starting", .position = 0, .id = create.id, .extensions = {}};
    }
    persistent(ops, tablePath() + "/format", serializeRecord(format));
    persistent(ops, metadataPath(), *create.metadata);
    persistent(ops, columnsPath(), *create.columns);
    for (const auto * dir : {"parts", "log", "block_numbers", "jobs", "attempts", "deduplication_hashes", "members", "epochs", "detached", "retired"})
        persistent(ops, joinZooKeeperPath(tablePath(), dir));
    persistent(ops, mutationsPath(), serializeRecord(Mutations{}));
    persistent(ops, tablePath() + "/cleaning", serializeRecord(Cleaning{}));
    persistent(ops, tablePath() + "/closed_epochs", serializeRecord(ClosedEpochs{}));
    closeFreshAuthor(ops, tablePath(), create);
    persistent(ops, recoveryPath(), serializeRecord(recovery));
    persistent(ops, joinZooKeeperPath(marker.root, "tables", marker.incarnation), serializeRecord(registry));
    appendLog(ops, tablePath(), data);
    creation.state = Creation::State::Sent;
    return ops;
}

Coordination::RequestPtr SharedMergeTreeKeeper::TableState::checkMarker(const String & path) const
{
    return checkIdentity(path, marker_czxid);
}

SharedMergeTreeKeeper::TableState SharedMergeTreeKeeper::readTableAt(
    zkutil::ZooKeeper & keeper, const String & path, const String & root, const String & incarnation,
    bool dropping, const String & replica, OpenResult * result)
{
    checkFeatures(keeper);
    Strings paths{
        joinZooKeeperPath(path, (dropping ? "dropping-" : "table-") + incarnation),
        joinZooKeeperPath(root, dropping ? "dropped_tables" : "tables", incarnation), root + "/id", path + "/format", path + "/recovery"};
    if (!dropping && result)
    {
        paths.emplace_back(path + "/metadata");
        paths.emplace_back(path + "/columns");
        if (!replica.empty())
            paths.emplace_back(joinZooKeeperPath(path, "members", replica));
    }

    auto reads = keeper.tryGet(paths);
    /// A disappearing marker invalidates the earlier directory listing.
    if (reads[0].error != Error::ZOK)
        throw Coordination::Exception::fromPath(reads[0].error, paths.front());
    auto stored = parseRecord<TableMarker>(reads[0].data);
    if (stored.root != root)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "SharedMergeTree table {} belongs to root {}, configured root is {}", path, stored.root, root);

    for (size_t i = 1; i < paths.size(); ++i)
    {
        if (reads[i].error == Error::ZNONODE)
        {
            /// The member is optional, and another process may have removed
            /// the recovery state while completing the drop.
            if (i == 7 || (i == 4 && dropping))
                continue;
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", paths[i]);
        }
        if (reads[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
    }
    auto location = parseRecord<RegistryEntry>(reads[1].data);
    auto root_id = parseRecord<RootID>(reads[2].data);
    const auto format = parseRecord<Format>(reads[3].data);
    if (stored.incarnation != incarnation || stored.root_id != root_id.root_id
        || location.incarnation != incarnation || location.table_path != path || location.root_id != stored.root_id
        || location.shards != stored.shards)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Inconsistent SharedMergeTree identities at {}", path);

    if (reads[4].error == Error::ZOK)
    {
        auto recovery = parseRecord<Recovery>(reads[4].data);
        /// It cannot be turned off, so this is damage in both cases. With the feature, a statement would not wait for the object storage.
        if ((recovery.state != "off") != format.has(Format::recovery))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected SharedMergeTree recovery state {} at {}", recovery.state, paths[4]);
        if (result)
        {
            result->recovery = std::move(recovery);
            result->recovery_version = reads[4].stat.version;
        }
    }
    if (result)
        result->marker_czxid = reads[0].stat.czxid;
    if (!dropping && result)
    {
        result->metadata = std::move(reads[5].data);
        result->metadata_version = reads[5].stat.version;
        result->columns = std::move(reads[6].data);
        if (!replica.empty() && reads[7].error == Error::ZOK)
            result->member = parseRecord<Replica>(reads[7].data);
    }

    /// Carry original bytes, including optional fields, across the last replica's drop.
    return {std::move(stored), std::move(location), std::move(reads[0].data), std::move(reads[1].data),
            reads[0].stat.czxid, reads[3].stat.version, format.has(Format::recovery)};
}

SharedMergeTreeKeeper::TableState SharedMergeTreeKeeper::readTable(zkutil::ZooKeeper & keeper, bool dropping) const
{
    auto table = readTableAt(keeper, tablePath(), marker.root, marker.incarnation, dropping, {}, nullptr);
    const auto & location = table.location;
    if (table.identity.root_id != marker.root_id || table.identity.shards != marker.shards
        || location.object_storage != registry.object_storage || location.endpoint != registry.endpoint || location.bucket != registry.bucket
        || location.prefix != registry.prefix)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Wrong SharedMergeTree identity or object storage for {}", tablePath());
    return table;
}

SharedMergeTreeKeeper::OpenResult SharedMergeTreeKeeper::tryOpen(
    zkutil::ZooKeeper & keeper, const String & table_path, const String & configured_root, const String & replica,
    const std::function<void()> & check_cancelled)
{
    checkPathComponents(configured_root);
    checkPathComponents(table_path);
    if (!replica.empty())
        checkComponent(replica);

    while (true)
    {
        try
        {
            return tryOpenOnce(keeper, table_path, configured_root, replica);
        }
        catch (const Coordination::Exception & e)
        {
            if (e.code != Error::ZNONODE)
                throw;
            /// A concurrent drop changed the marker. Start with a new listing.
            if (check_cancelled)
                check_cancelled();
        }
    }
}

SharedMergeTreeKeeper::OpenResult SharedMergeTreeKeeper::tryOpenOnce(
    zkutil::ZooKeeper & keeper, const String & table_path, const String & configured_root, const String & replica)
{
    keeper.sync(table_path);
    Coordination::Stat stat;
    Strings children;
    OpenResult result;
    if (keeper.tryGetChildren(table_path, children, &stat) == Error::ZNONODE)
    {
        result.state = OpenState::Missing;
        return result;
    }
    if (stat.ephemeralOwner || stat.dataLength != 0 || children.empty())
    {
        result.state = (stat.ephemeralOwner || stat.dataLength != 0) ? OpenState::Foreign : OpenState::Empty;
        return result;
    }

    result.state = OpenState::Foreign;
    String incarnation;
    for (const auto & name : children)
    {
        if (!name.starts_with("table-") && !name.starts_with("dropping-") && !name.starts_with("recovering-") && !name.starts_with("abandoning-"))
            continue;
        if (result.state != OpenState::Foreign)
        {
            result.state = OpenState::Damaged;
            result.error = std::make_exception_ptr(Exception(ErrorCodes::CORRUPTED_DATA, "Several SharedMergeTree markers at {}", table_path));
            return result;
        }
        incarnation = name.substr(name.find('-') + 1);
        if (name.starts_with("table-"))
            result.state = OpenState::Table;
        else if (name.starts_with("dropping-"))
            result.state = OpenState::Dropping;
        else
            result.state = OpenState::Recovery;
    }

    if (result.state != OpenState::Table && result.state != OpenState::Dropping)
        return result;
    try
    {
        if (incarnation.size() != 32 || incarnation.find_first_not_of("0123456789abcdef") != String::npos)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid SharedMergeTree incarnation at {}", table_path);
        auto table = readTableAt(keeper, table_path, configured_root, incarnation, result.state == OpenState::Dropping, replica, &result);
        result.table = std::make_unique<SharedMergeTreeKeeper>(std::move(table.identity), std::move(table.location), table.has_recovery);
        if (result.member)
        {
            auto state = readEpoch(keeper, *result.table, replica, &*result.member);
            result.member_open = state.open;
            result.member_active = state.active;
            result.observation = state.observation;
            result.member_data_directory = std::move(state.data_directory);
            result.member_session_timeout_ms = state.session_timeout_ms;
            result.member_epoch_czxid = state.czxid;
        }
        return result;
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CORRUPTED_DATA && e.code() != ErrorCodes::METADATA_MISMATCH
            && e.code() != ErrorCodes::UNKNOWN_FORMAT_VERSION)
            throw;
        OpenResult damaged;
        damaged.state = OpenState::Damaged;
        damaged.error = std::current_exception();
        return damaged;
    }
}

SharedMergeTreeKeeper::JoinedEpoch SharedMergeTreeKeeper::join(
    zkutil::ZooKeeper & keeper, const Replica & owner, const Epoch & record, JoinMode mode, const LogEntry * close_previous,
    std::optional<Observation> observation) const
{
    auto ops = prepareJoin(keeper, owner, record, mode, close_previous, observation);
    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if ((code == Error::ZNOTEMPTY || code == Error::ZBADVERSION) && observation && close_previous && close_previous->closed)
    {
        const auto & failed = ops.at(zkutil::getFailedOpIndex(code, responses))->getPath();
        if (failed == epochPath(*close_previous->closed) || failed == alivePath(*close_previous->closed))
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} was alive during takeover", record.replica);
    }
    zkutil::KeeperMultiException::check(code, ops, responses);

    fiu_do_on(FailPoints::smt_join_throw_before_confirmation,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the epoch was created, before it was confirmed");
    });

    /// A create response contains only the path. Read both identities in this
    /// session before allowing any operation to rely on the new epoch.
    auto reads = keeper.get(Strings{markerPath(), epochPath(owner.epoch)});
    auto stored = parseRecord<TableMarker>(reads[0].data);
    if (stored.incarnation != marker.incarnation || stored.root != marker.root || stored.root_id != marker.root_id
        || stored.shards != marker.shards || reads[1].data != serializeRecord(record))
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Changed table or epoch while joining {}", tablePath());
    return {owner.epoch, reads[0].stat.czxid, reads[1].stat.czxid};
}

void SharedMergeTreeKeeper::setRecoveryOn(
    zkutil::ZooKeeper & keeper, const OpenResult & opened, Int64 position, const String & id) const
{
    if (opened.recovery.state != "starting")
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The recovery of the table {} is {} instead of starting", tablePath(), opened.recovery.state);

    auto recovery = opened.recovery;
    recovery.state = "on";
    recovery.position = position;
    recovery.id = id;
    /// The path can belong to another table by now, whose record can have the same version.
    Requests ops{
        checkIdentity(markerPath(), opened.marker_czxid),
        zkutil::makeSetRequest(recoveryPath(), serializeRecord(recovery), opened.recovery_version)};
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
}

void SharedMergeTreeKeeper::checkNotReplaced(Requests & ops) const
{
    if (has_recovery)
        ops.emplace_back(makeCheckRequest(replacedPath(), -1, /*not_exists=*/ true));
}

UInt64 SharedMergeTreeKeeper::signPeriodMs(UInt64 owner_timeout_ms)
{
    return (owner_timeout_ms + 2) / 3;
}

UInt64 SharedMergeTreeKeeper::observationTimeoutMs(UInt64 observer_timeout_ms, UInt64 owner_timeout_ms)
{
    /// An owner without `active` can lose contact just before its next
    /// sign is due. Give it a full timeout from that last contact.
    return std::max(observer_timeout_ms, owner_timeout_ms) + signPeriodMs(owner_timeout_ms);
}

bool SharedMergeTreeKeeper::signalLife(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    /// An empty set raises the version. Keeper since 26.8 accepts it above
    /// its soft limit. Report a refusal from an older Keeper as usual.
    Requests ops{checkEpoch(joined), makeSetRequest(alivePath(joined.epoch), "", -1)};
    Responses responses;
    auto code = tryWrite(keeper, ops, responses, nullptr, SharedMergeTreeKeeperBackoff::Write::SignOfLife);
    if ((code == Error::ZNONODE || code == Error::ZBADVERSION) && zkutil::getFailedOpIndex(code, responses) == 0)
        return false;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return true;
}

SharedMergeTreeKeeper::CloseResult SharedMergeTreeKeeper::closeOwnEpoch(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const LogEntry & close) const
{
    if (close.epoch != joined.epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a close entry by epoch {}", joined.epoch);
    const auto active = activePath(joined.epoch);
    Requests ops;
    closeEpoch(ops, tablePath(), joined.epoch, joined.epoch_czxid, close, keeper.exists(active));
    checkNotReplaced(ops);
    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZNONODE || code == Error::ZBADVERSION || code == Error::ZNOTEMPTY)
    {
        const auto index = zkutil::getFailedOpIndex(code, responses);
        if (index == 0)
            return CloseResult::Gone;
        if ((code == Error::ZNONODE && ops.at(index)->getPath() == active)
            || (code == Error::ZNOTEMPTY && ops.at(index)->getPath() == epochPath(joined.epoch)))
            return CloseResult::Retry;
    }
    zkutil::KeeperMultiException::check(code, ops, responses);
    return CloseResult::Closed;
}

SharedMergeTreeKeeper::EpochStatus SharedMergeTreeKeeper::getEpochStatus(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    const auto list = tablePath() + "/closed_epochs";
    const Strings paths{markerPath(), list, list + "/" + joined.epoch, epochPath(joined.epoch)};
    keeper.sync(tablePath());
    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (reads[i].error != Error::ZOK && reads[i].error != Error::ZNONODE)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);

    if (reads[0].error == Error::ZNONODE || reads[0].stat.czxid != joined.marker_czxid)
        return EpochStatus::OtherTable;
    if (reads[1].error == Error::ZNONODE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", list);
    if (reads[3].error == Error::ZOK)
        return EpochStatus::Open;
    if (reads[2].error == Error::ZOK || std::ranges::contains(parseRecord<ClosedEpochs>(reads[1].data).epochs, joined.epoch))
        return EpochStatus::Closed;
    return EpochStatus::Lost;
}

std::optional<Requests> SharedMergeTreeKeeper::prepareReconnect(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    checkFeatures(keeper);
    const auto epoch = epochPath(joined.epoch);
    const auto active = activePath(joined.epoch);
    keeper.sync(epoch);
    auto reads = keeper.tryGet(Strings{epoch, active});
    if (reads[0].error == Error::ZNONODE)
        return {};
    if (reads[0].error != Error::ZOK)
        throw Coordination::Exception::fromPath(reads[0].error, epoch);
    const auto & stat = reads[0].stat;
    if (stat.czxid != joined.epoch_czxid)
        return {};
    if (stat.cversion == -1)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Cannot check child version for {}", epoch);

    const auto record = parseRecord<Epoch>(reads[0].data);
    Active node{record.server, {}};
    /// A delayed request from an earlier session must not replace the active
    /// node just installed by this session, even if both sessions are alive.
    Requests ops{checkIdentity(epoch, joined.epoch_czxid, -1, stat.cversion)};
    if (reads[1].error == Error::ZOK)
    {
        node = parseRecord<Active>(reads[1].data);
        if (node.server != record.server || !reads[1].stat.ephemeralOwner)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree active node at {}", active);
        ops.emplace_back(makeRemoveRequest(active, -1));
    }
    else if (reads[1].error != Error::ZNONODE)
        throw Coordination::Exception::fromPath(reads[1].error, active);
    ops.emplace_back(makeCreateRequest(active, serializeRecord(node), zkutil::CreateMode::Ephemeral));
    return ops;
}

SharedMergeTreeKeeper::ReconnectResult SharedMergeTreeKeeper::reconnect(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    auto ops = prepareReconnect(keeper, joined);
    if (!ops)
        return ReconnectResult::Closed;
    Responses responses;
    auto code = tryWrite(keeper, *ops, responses);
    if (code == Error::ZBADVERSION || code == Error::ZNONODE || code == Error::ZNODEEXISTS)
        return ReconnectResult::Retry;
    zkutil::KeeperMultiException::check(code, *ops, responses);
    return ReconnectResult::Active;
}

Coordination::RequestPtr SharedMergeTreeKeeper::checkEpoch(const JoinedEpoch & joined) const
{
    return checkIdentity(epochPath(joined.epoch), joined.epoch_czxid);
}

Coordination::RequestPtr SharedMergeTreeKeeper::checkMarker(const JoinedEpoch & joined) const
{
    return checkIdentity(markerPath(), joined.marker_czxid);
}

Requests SharedMergeTreeKeeper::prepareJoin(
    zkutil::ZooKeeper & keeper, const Replica & owner, const Epoch & record, JoinMode mode, const LogEntry * close_previous,
    std::optional<Observation> observation) const
{
    if (record.supported_layout != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "This server can only advertise SharedMergeTree layout 1");
    if (owner.table_uuid == "00000000000000000000000000000000")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SharedMergeTree requires a nonzero table UUID");
    if (owner.server != record.server)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The replica and epoch name different servers");

    auto table = readTable(keeper);
    const auto path = epochPath(owner.epoch);
    const auto name = replicaPath(record.replica);
    String data;
    Coordination::Stat stat;
    std::optional<Replica> previous;
    if (keeper.tryGet(name, data, &stat))
        previous = parseRecord<Replica>(data);
    const bool own_name = previous && sameOwner(*previous, owner);
    if ((mode == JoinMode::Attach || mode == JoinMode::ReplaceOwn) && !own_name)
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "This table no longer owns replica {}", record.replica);
    if (mode == JoinMode::Create && previous && !own_name)
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} belongs to another table or server", record.replica);
    if ((observation || mode == JoinMode::ReplaceOwn) && previous && (!close_previous || close_previous->closed != previous->epoch))
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} changed while waiting for it to reconnect", record.replica);

    auto state = readEpoch(keeper, *this, record.replica, previous ? &*previous : nullptr);
    if ((previous && previous->epoch == owner.epoch) || std::ranges::contains(state.compacted.epochs, owner.epoch))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot reuse epoch {}", owner.epoch);

    const auto list = tablePath() + "/closed_epochs";
    Requests ops{
        table.checkMarker(markerPath()),
        makeCheckRequest(tablePath() + "/format", table.format_version),
        /// The cleaner can move the proof from the child into the list between
        /// the read and this multi. Neither check alone would see that proof.
        makeCheckRequest(list, state.version),
        makeCheckRequest(list + "/" + owner.epoch, -1, true),
        makeSetRequest(tablePath() + "/epochs", "", -1)};

    if (previous)
    {
        ops.emplace_back(checkIdentity(name, stat.czxid, stat.version));
        if (state.open)
        {
            /// A copy on a different volume has both UUIDs. Another table
            /// on this server can have the same data directory.
            const bool same_directory = own_name && record.data_directory && record.data_directory == state.data_directory;
            const bool may_replace = mode == JoinMode::ReplaceOwn || (mode != JoinMode::TakeOverInactive && same_directory);
            if (state.active && (!may_replace || observation))
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} is active on another table or server", record.replica);
            if (!may_replace && !observation)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "No confirmed inactivity for replica {}", record.replica);
            if (!close_previous)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Open epoch {} must be closed when taking over {}", previous->epoch, name);
            if (close_previous->epoch != owner.epoch)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a close entry by the joining epoch {}", owner.epoch);
            closeEpoch(ops, tablePath(), previous->epoch, state.czxid, *close_previous, state.active, observation);
        }

        auto updated = owner;
        updated.extensions = std::move(previous->extensions);
        ops.emplace_back(makeSetRequest(name, serializeRecord(updated), stat.version));
    }
    else
        persistent(ops, name, serializeRecord(owner));

    persistent(ops, path, serializeRecord(record));
    ops.emplace_back(makeCreateRequest(path + "/active", serializeRecord(Active{record.server, {}}), zkutil::CreateMode::Ephemeral));
    persistent(ops, path + "/alive");
    persistent(ops, path + "/position", serializeRecord(Position{}));
    return ops;
}

SharedMergeTreeKeeper::DropResult SharedMergeTreeKeeper::dropReplica(
    zkutil::ZooKeeper & keeper, const String & replica, const Replica & owner, const LogEntry & close, DropAuthor author,
    std::optional<Observation> observation, const std::optional<String> & local_data_directory) const
{
    if (owner.epoch.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing epoch of the leaving replica {}", replica);
    auto result = leave(keeper, replica, owner.epoch, close, &owner, nullptr, author, observation, local_data_directory);
    switch (result.status)
    {
        case RemoveResult::NotFound: return DropResult::NotOwner;
        case RemoveResult::Retry: return DropResult::Retry;
        case RemoveResult::Removed: return result.dropping ? DropResult::Dropping : DropResult::Left;
        case RemoveResult::Active: return DropResult::Active;
    }
}

SharedMergeTreeKeeper::RemoveResult SharedMergeTreeKeeper::removeMember(
    zkutil::ZooKeeper & keeper, const String & replica, const String & expected_epoch, const LogEntry & close, const JoinedEpoch * author,
    std::optional<Observation> observation, const std::optional<String> & must_not_exist) const
{
    if (expected_epoch.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing expected epoch of replica {}", replica);
    return leave(keeper, replica, expected_epoch, close, nullptr, author, DropAuthor::FreshEpoch, observation, {}, must_not_exist).status;
}

Strings SharedMergeTreeKeeper::findMembers(zkutil::ZooKeeper & keeper, const DatabaseReplica & database_replica) const
{
    const auto names = keeper.getChildren(tablePath() + "/members");
    Strings paths;
    for (const auto & name : names)
        paths.push_back(replicaPath(name));
    if (paths.empty())
        return {};

    Strings result;
    auto members = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        /// Dropped since then.
        if (members[i].error == Error::ZNONODE)
            continue;
        if (members[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(members[i].error, paths[i]);
        try
        {
            if (parseRecord<Replica>(members[i].data).database_replica == database_replica)
                result.push_back(names[i]);
        }
        catch (Exception & e)
        {
            e.addMessage("while reading {}", paths[i]);
            throw;
        }
    }
    return result;
}

bool SharedMergeTreeKeeper::hasNoMembers(zkutil::ZooKeeper & keeper) const
{
    Strings names;
    return keeper.tryGetChildren(tablePath() + "/members", names) == Error::ZOK && names.empty();
}

SharedMergeTreeKeeper::LeaveResult SharedMergeTreeKeeper::leave(
    zkutil::ZooKeeper & keeper, const String & replica, const String & expected_epoch, const LogEntry & close,
    const Replica * owner, const JoinedEpoch * author, DropAuthor drop_author, std::optional<Observation> observation,
    const std::optional<String> & local_data_directory, const std::optional<String> & must_not_exist) const
{
    const bool is_own_epoch = owner && drop_author == DropAuthor::OwnEpoch;
    const auto name = replicaPath(replica);
    const auto members = tablePath() + "/members";
    keeper.sync(tablePath());
    if (!keeper.exists(markerPath()))
        return {RemoveResult::NotFound};

    Coordination::Stat membership;
    Strings names;
    if (keeper.tryGetChildren(members, names, &membership) == Error::ZNONODE)
    {
        if (!keeper.exists(markerPath()))
            return {RemoveResult::NotFound};
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", members);
    }
    if (!std::ranges::contains(names, replica))
        return {RemoveResult::NotFound};

    Coordination::Stat stat;
    String data;
    if (!keeper.tryGet(name, data, &stat))
        return {RemoveResult::NotFound};
    const auto current = parseRecord<Replica>(data);
    if (current.epoch != expected_epoch || (owner && !sameOwner(current, *owner)))
        return {RemoveResult::NotFound};

    TableState table;
    EpochState state;
    try
    {
        table = readTable(keeper);
        state = readEpoch(keeper, *this, replica, &current);
    }
    catch (const Coordination::Exception & e)
    {
        if (e.code == Error::ZNONODE)
            return {RemoveResult::NotFound};
        throw;
    }
    /// A found epoch still needs a fresh author even if the directory proves
    /// the old process has stopped. Its last fence number is unknown.
    const bool same_directory = owner && local_data_directory && local_data_directory == state.data_directory;
    const bool may_remove_active = is_own_epoch || same_directory;
    if (!may_remove_active && state.active)
        return {RemoveResult::Active};

    Requests ops;
    if (author)
        ops.emplace_back(checkEpoch(*author));
    ops.emplace_back(table.checkMarker(markerPath()));
    ops.emplace_back(makeCheckRequest(tablePath() + "/format", table.format_version));
    ops.emplace_back(checkIdentity(name, stat.czxid, stat.version));
    if (!owner)
        checkNotReplaced(ops);
    if (must_not_exist)
        ops.emplace_back(makeCheckRequest(*must_not_exist, -1, true));
    const bool last = owner && names.size() == 1;
    if (!last)
    {
        /// If two replicas leave concurrently, one has to reread the children and
        /// discover that it is now last. The last replica removes the parent itself.
        ops.emplace_back(makeCheckRequest(members, -1, false, Coordination::Stat{
            .czxid = -1, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = membership.cversion,
            .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1}));
    }

    if (state.open)
    {
        if (author || is_own_epoch)
        {
            if (close.epoch != (author ? author->epoch : current.epoch))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a close entry by the joined epoch");
        }
        else
        {
            /// An unjoined author must not reuse either an open epoch or a
            /// proof the cleaner is moving into the compacted list.
            if (std::ranges::contains(state.compacted.epochs, close.epoch))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot reuse epoch {}", close.epoch);
            const auto list = tablePath() + "/closed_epochs";
            ops.emplace_back(makeCheckRequest(list, state.version));
            ops.emplace_back(makeCheckRequest(list + "/" + close.epoch, -1, true));
            ops.emplace_back(makeCheckRequest(epochPath(close.epoch), -1, true));
            closeFreshAuthor(ops, tablePath(), close);
        }
        if (!may_remove_active && !observation)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No confirmed inactivity for replica {}", replica);
        closeEpoch(ops, tablePath(), current.epoch, state.czxid, close, may_remove_active && state.active,
                   may_remove_active ? std::nullopt : observation);
    }
    ops.emplace_back(makeRemoveRequest(name, -1));
    if (last)
    {
        ops.emplace_back(makeRemoveRequest(members, -1));
        ops.emplace_back(makeRemoveRequest(tablePath() + "/epochs", -1));
        ops.emplace_back(makeRemoveRequest(markerPath(), -1));
        persistent(ops, tablePath() + "/dropping-" + marker.incarnation, table.marker_data);
        ops.emplace_back(makeRemoveRequest(joinZooKeeperPath(marker.root, "tables", marker.incarnation), -1));
        persistent(ops, joinZooKeeperPath(marker.root, "dropped_tables", marker.incarnation), table.registry_data);
    }

    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if (last && code == Error::ZNOTEMPTY && ops.at(zkutil::getFailedOpIndex(code, responses))->getPath() == tablePath() + "/epochs")
    {
        /// A join changes the membership or replaces the member of the same
        /// name. Check both versions before diagnosing an unowned epoch.
        Strings paths{markerPath(), members, name, tablePath() + "/epochs"};
        auto reads = keeper.tryGetChildren(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (reads[i].error == Error::ZNONODE)
                return {RemoveResult::Retry};
            if (reads[i].error != Error::ZOK)
                throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
        }
        if (reads[0].stat.czxid == table.marker_czxid && reads[1].stat.cversion == membership.cversion
            && reads[2].stat.czxid == stat.czxid && reads[2].stat.version == stat.version)
            for (const auto & epoch : reads[3].names)
                if (epoch != current.epoch)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "SharedMergeTree epoch {}/{} has no member", paths[3], epoch);
    }
    if ((code == Error::ZNOTEMPTY || code == Error::ZBADVERSION || code == Error::ZNONODE)
        && (!author || zkutil::getFailedOpIndex(code, responses) != 0))
        return {RemoveResult::Retry};
    if (must_not_exist && code == Error::ZNODEEXISTS && ops.at(zkutil::getFailedOpIndex(code, responses))->getPath() == *must_not_exist)
        return {RemoveResult::Active};
    zkutil::KeeperMultiException::check(code, ops, responses);
    return {RemoveResult::Removed, last};
}

Int64 SharedMergeTreeKeeper::partitionBase(
    ZooKeeperWithFaultInjection & client, zkutil::ZooKeeper & session, const JoinedEpoch & joined, const String & partition) const
{
    {
        std::lock_guard lock(bases_mutex);
        if (auto it = bases.find(partition); it != bases.end())
            return it->second;
    }

    /// The base is immutable for this incarnation. Read it in a session that has
    /// already seen the epoch, so a stale read cannot seed the cache after a drop.
    /// A partition with parts must already have the version that serializes
    /// merge assignments. Neither parent is ever reset by a later insert.
    auto path = blockNumbersPath(partition);
    Requests ops{
        checkEpoch(joined),
        makeCreateRequest(path, serializeRecord(BlockNumbers{}), zkutil::CreateMode::Persistent, true),
        makeCreateRequest(jobsPath(partition), "", zkutil::CreateMode::Persistent, true)};
    Responses responses;
    auto code = tryWrite(session, ops, responses, &client);
    zkutil::KeeperMultiException::check(code, ops, responses);
    auto base = parseRecord<BlockNumbers>(client.get(path)).base;
    std::lock_guard lock(bases_mutex);
    return bases.emplace(partition, base).first->second;
}

VectorWithMemoryTracking<Int64> SharedMergeTreeKeeper::readBases(zkutil::ZooKeeper & session, const Strings & partitions) const
{
    VectorWithMemoryTracking<Int64> result(partitions.size());
    VectorWithMemoryTracking<size_t> missing;
    Strings paths;
    {
        std::lock_guard lock(bases_mutex);
        for (size_t i = 0; i < partitions.size(); ++i)
        {
            if (auto it = bases.find(partitions[i]); it != bases.end())
            {
                result[i] = it->second;
                continue;
            }
            missing.push_back(i);
            paths.push_back(blockNumbersPath(partitions[i]));
        }
    }
    if (missing.empty())
        return result;

    auto reads = session.get(paths);
    std::lock_guard lock(bases_mutex);
    for (size_t i = 0; i < missing.size(); ++i)
    {
        const auto base = parseRecord<BlockNumbers>(reads[i].data).base;
        result[missing[i]] = base;
        bases.emplace(partitions[missing[i]], base);
    }
    return result;
}

SharedMergeTreeKeeper::Commit::Commit(
    std::shared_ptr<ZooKeeperWithFaultInjection> client_, std::shared_ptr<zkutil::ZooKeeper> session_,
    const SharedMergeTreeKeeper & table, const JoinedEpoch & joined_, Kind kind_, String partition_)
    : client(std::move(client_))
    , session(std::move(session_))
    , joined(joined_)
    , marker(table.markerPath())
    , incarnation(table.marker.incarnation)
    , root(table.marker.root)
    , shards(table.marker.shards)
    , has_recovery(table.has_recovery)
    , epoch_path(table.epochPath(joined.epoch))
    , kind(kind_)
    , partition(std::move(partition_))
{
    if (!session)
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::adoptFence(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, std::shared_ptr<zkutil::ZooKeeper> session,
    const JoinedEpoch & joined, String fence_path) const
{
    checkKeeperPath(fence_path);
    const auto parent = zkutil::parentZooKeeperPath(fence_path);
    const auto fence_id = AttemptID::parse(zkutil::zooKeeperNodeName(fence_path));
    if (!fence_id.isFence() || fence_id.epoch != joined.epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong SharedMergeTree fence {} for epoch {}", fence_path, joined.epoch);

    String partition;
    auto kind = Commit::Kind::Attempt;
    if (parent != tablePath() + "/attempts")
    {
        partition = zkutil::zooKeeperNodeName(parent);
        if (parent != jobsPath(partition))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong SharedMergeTree job path {}", fence_path);
        kind = Commit::Kind::Job;
    }

    std::unique_ptr<Commit> result(new Commit(std::move(client), std::move(session), *this, joined, kind, std::move(partition)));
    result->fence = std::move(fence_path);
    return result;
}

SharedMergeTreeKeeper::TokenHashes SharedMergeTreeKeeper::findTokens(
    ZooKeeperWithFaultInjection & client, const TokenHashes & hashes) const
{
    TokenHashes result;
    if (hashes.empty())
        return result;

    Strings paths;
    paths.reserve(hashes.size());
    for (const auto & hash : hashes)
        paths.push_back(tokenPath(hash));
    auto reads = client.exists(paths);
    for (size_t i = 0; i < hashes.size(); ++i)
    {
        if (reads[i].error == Error::ZOK)
            result.push_back(hashes[i]);
        else if (reads[i].error != Error::ZNONODE)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
    }
    return result;
}

SharedMergeTreeKeeper::TokenView SharedMergeTreeKeeper::readTokens(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & partition,
    const TokenHashes & hashes, const String & uid) const
{
    Strings paths{markerPath(), epochPath(joined.epoch), blockNumbersPath(partition)};
    const size_t first_token = paths.size();
    paths.reserve(first_token + hashes.size());
    for (const auto & hash : hashes)
    {
        checkTokenHash(hash, partition);
        paths.push_back(tokenPath(hash));
    }

    /// A Keeper node that lags could show a token whose rows were already
    /// removed by an acknowledged statement. One multi-read shows one state.
    keeper.sync(tablePath());
    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (reads[i].error != Error::ZOK && reads[i].error != Error::ZNONODE)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);

    auto is_same = [&](size_t index, Int64 czxid) { return reads[index].error == Error::ZOK && reads[index].stat.czxid == czxid; };
    if (!is_same(0, joined.marker_czxid))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The table {} was dropped while deduplication tokens were read", tablePath());

    TokenView result;
    result.epoch_open = is_same(1, joined.epoch_czxid);
    std::optional<BlockNumbers> numbers;
    if (reads[2].error == Error::ZOK)
    {
        numbers = parseRecord<BlockNumbers>(reads[2].data);
        result.void_version = reads[2].stat.version;
    }

    result.tokens.reserve(hashes.size());
    for (size_t i = 0; i < hashes.size(); ++i)
    {
        auto & item = result.tokens.emplace_back();
        item.hash = hashes[i];
        const auto & read = reads[first_token + i];
        if (read.error == Error::ZNONODE)
            continue;

        const auto token = parseRecord<SharedMergeTree::Token>(read.data);
        const auto info = MergeTreePartInfo::fromPartName(token.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        if (info.getPartitionId() != partition)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The deduplication token {} of the part {} does not belong to the partition {}", paths[first_token + i], token.name, partition);
        if (!numbers)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The deduplication token {} exists, but {} does not", paths[first_token + i], paths[2]);

        item.czxid = read.stat.czxid;
        /// An own commit counts even if a later statement has removed its rows.
        if (token.uid == uid)
            item.state = TokenState::Own;
        else if (std::ranges::any_of(numbers->void_ranges, [&](const auto & range) { return range.first <= token.block && token.block <= range.last; }))
            item.state = TokenState::Void;
        else
            item.state = TokenState::Duplicate;
    }
    return result;
}

std::optional<SharedMergeTreeKeeper::Lease> SharedMergeTreeKeeper::takeLease(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    const auto path = cleanerPath();
    const auto data = serializeRecord(Cleaner{joined.epoch, {}});
    Requests ops{checkEpoch(joined), makeCreateRequest(path, data, zkutil::CreateMode::Ephemeral)};
    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if (code != Error::ZNODEEXISTS)
        zkutil::KeeperMultiException::check(code, ops, responses);

    /// Several replicas of a table can share the session of one server. After
    /// a reconnect, the node of the earlier session can still be there.
    String holder;
    Coordination::Stat stat;
    if (!keeper.tryGet(path, holder, &stat))
        return {};
    return Lease{stat.czxid, stat.ctime, holder == data && stat.ephemeralOwner == keeper.getClientID()};
}

void SharedMergeTreeKeeper::removeLease(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Lease & lease) const
{
    const auto path = cleanerPath();
    Requests ops{checkMarker(joined), checkIdentity(path, lease.czxid), makeRemoveRequest(path, -1)};
    Responses responses;
    auto code = tryWrite(keeper, ops, responses);
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
}

std::optional<SharedMergeTreeKeeper::Lease> SharedMergeTreeKeeper::renewLease(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Lease & lease) const
{
    const auto path = cleanerPath();
    const auto data = serializeRecord(Cleaner{joined.epoch, {}});
    const Requests ops{
        checkEpoch(joined),
        checkIdentity(path, lease.czxid),
        makeRemoveRequest(path, -1),
        makeCreateRequest(path, data, zkutil::CreateMode::Ephemeral)};
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code != Error::ZOK)
    {
        if ((code != Error::ZNONODE && code != Error::ZBADVERSION) || zkutil::getFailedOpIndex(code, responses) != 1)
            zkutil::KeeperMultiException::check(code, ops, responses);
        return {};
    }

    String holder;
    Coordination::Stat stat;
    if (!keeper.tryGet(path, holder, &stat) || holder != data || stat.ephemeralOwner != keeper.getClientID())
        return {};
    return Lease{stat.czxid, stat.ctime, true};
}

bool SharedMergeTreeKeeper::isLeaseHeld(zkutil::ZooKeeper & keeper, const Lease & lease) const
{
    Coordination::Stat stat;
    return keeper.exists(cleanerPath(), &stat) && stat.czxid == lease.czxid;
}

void SharedMergeTreeKeeper::appendEmptyEntry(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const LogEntry & entry, Int64 newest_entry) const
{
    if (entry.type != "empty" || entry.epoch != joined.epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an empty log entry by the joined epoch");

    Requests ops{checkEpoch(joined), makeCheckRequest(logPath(newest_entry + 1), -1, /*not_exists=*/ true)};
    checkNotReplaced(ops);
    appendLog(ops, tablePath(), serializeRecord(entry));
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == 1)
        return;
    zkutil::KeeperMultiException::check(code, ops, responses);
}

SharedMergeTreeKeeper::TokenNodes SharedMergeTreeKeeper::listTokens(
    zkutil::ZooKeeper & keeper, const std::function<bool(const String &)> & is_known) const
{
    TokenHashes hashes;
    for (auto & hash : keeper.getChildren(joinZooKeeperPath(tablePath(), "deduplication_hashes")))
        if (!is_known(hash))
            hashes.push_back(std::move(hash));
    return readTokenNodes(keeper, hashes);
}

SharedMergeTreeKeeper::TokenNodes SharedMergeTreeKeeper::readTokenNodes(zkutil::ZooKeeper & keeper, const TokenHashes & hashes) const
{
    /// A stat is small, in contrast to the name of its node in the request.
    constexpr size_t batch_size = 1000;
    TokenNodes result;
    result.reserve(hashes.size());
    for (size_t start = 0; start < hashes.size(); start += batch_size)
    {
        Strings paths;
        for (size_t i = start; i < std::min(start + batch_size, hashes.size()); ++i)
            paths.push_back(tokenPath(hashes[i]));
        auto reads = keeper.exists(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (reads[i].error == Error::ZNONODE)
                continue;
            if (reads[i].error != Error::ZOK)
                throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
            result.push_back({hashes[start + i], reads[i].stat.czxid, reads[i].stat.ctime});
        }
    }
    return result;
}

bool SharedMergeTreeKeeper::removeTokens(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Lease & lease, const TokenNodes & nodes,
    const std::function<void()> & check_cancelled) const
{
    for (size_t start = 0; start < nodes.size(); start += zkutil::MULTI_BATCH_SIZE)
    {
        TokenNodes batch(nodes.begin() + start, nodes.begin() + std::min(start + zkutil::MULTI_BATCH_SIZE, nodes.size()));
        while (!batch.empty())
        {
            if (check_cancelled)
                check_cancelled();

            /// A retry replaces a void token with a new node. Its version is 0
            /// again, so only the `czxid` tells them apart.
            Requests ops{checkMarker(joined), checkIdentity(cleanerPath(), lease.czxid)};
            const size_t first_token = ops.size();
            for (const auto & node : batch)
            {
                const auto path = tokenPath(node.hash);
                ops.emplace_back(checkIdentity(path, node.czxid));
                ops.emplace_back(makeRemoveRequest(path, -1));
            }
            checkNotReplaced(ops);
            Responses responses;
            auto code = tryWrite(keeper, ops, responses);
            if (code == Error::ZOK)
                break;
            if (code != Error::ZNONODE && code != Error::ZBADVERSION)
                zkutil::KeeperMultiException::check(code, ops, responses);
            const auto failed = zkutil::getFailedOpIndex(code, responses);
            if (failed == 0)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} was dropped while old deduplication tokens were removed", tablePath());
            if (failed < first_token)
                return false;

            /// A `czxid` never comes back, so the batch gets smaller each time.
            TokenHashes hashes;
            for (const auto & node : batch)
                hashes.push_back(node.hash);
            UnorderedMapWithMemoryTracking<String, Int64> current;
            for (const auto & node : readTokenNodes(keeper, hashes))
                current.emplace(node.hash, node.czxid);
            std::erase_if(batch, [&](const auto & node)
            {
                auto it = current.find(node.hash);
                return it == current.end() || it->second != node.czxid;
            });
        }
    }
    return true;
}

void SharedMergeTreeKeeper::createPartition(
    const std::shared_ptr<zkutil::ZooKeeper> & keeper, const JoinedEpoch & joined, const String & partition) const
{
    ZooKeeperWithFaultInjection client(keeper);
    partitionBase(client, *keeper, joined, partition);
}

SharedMergeTreeKeeper::PartitionViews SharedMergeTreeKeeper::readPartitions(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Strings & partitions) const
{
    Strings paths{markerPath(), epochPath(joined.epoch)};
    const size_t first_partition = paths.size();
    for (const auto & partition : partitions)
        paths.push_back(blockNumbersPath(partition));

    /// A Keeper node that lags may not have the partition yet, although an insert into it was acknowledged.
    keeper.sync(tablePath());
    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (reads[i].error != Error::ZOK && reads[i].error != Error::ZNONODE)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);

    if (reads[0].error != Error::ZOK || reads[0].stat.czxid != joined.marker_czxid
        || reads[1].error != Error::ZOK || reads[1].stat.czxid != joined.epoch_czxid)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The table {} was dropped, or the epoch {} was closed, while partitions were read", tablePath(), joined.epoch);

    PartitionViews result;
    for (size_t i = 0; i < partitions.size(); ++i)
    {
        const auto & read = reads[first_partition + i];
        if (read.error == Error::ZNONODE)
            continue;
        result.emplace(partitions[i], PartitionView{parseRecord<BlockNumbers>(read.data), read.stat.version});
    }
    return result;
}

SharedMergeTreeKeeper::PartitionViews SharedMergeTreeKeeper::readAllPartitions(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    keeper.sync(tablePath());
    /// These nodes are never removed, so each one in the list is also there for the second read.
    return readPartitions(keeper, joined, keeper.getChildren(joinZooKeeperPath(tablePath(), "block_numbers")));
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::allocateDrop(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition,
    const PartitionView & view) const
{
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    std::unique_ptr<Commit> drop(new Commit(std::move(client), std::move(session), *this, joined, Commit::Kind::Drop, partition));
    /// Nothing else holds back merges and inserts across this number, so losing its name must end the session.
    drop->fence = createSequentialFence(*drop->session, /* finalize_on_loss */ true, {
        checkEpoch(joined),
        makeCreateRequest(
            blockNumbersPath(partition) + "/block-",
            serializeCommittingBlockOpToString(CommittingBlock::Op::Unknown), zkutil::CreateMode::EphemeralSequential)});
    drop->block = SharedMergeTreeBlockNumbers(partition, view.numbers.base).fromNodeName(zkutil::zooKeeperNodeName(drop->fence));
    if (!drop->block)
        return nullptr;
    return drop;
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::allocateAttach(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition) const
{
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    const SharedMergeTreeBlockNumbers numbers(partition, partitionBase(*client, *session, joined, partition));
    std::unique_ptr<Commit> attach(new Commit(std::move(client), std::move(session), *this, joined, Commit::Kind::Block, partition));
    /// For everybody else it is the block number of an insert: a drop takes it away, and a merge does not go across it.
    attach->fence = createSequentialFence(*attach->session, /* finalize_on_loss */ true, {
        checkEpoch(joined),
        makeCreateRequest(
            blockNumbersPath(partition) + "/block-",
            serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart), zkutil::CreateMode::EphemeralSequential)});
    attach->block = numbers.fromNodeName(zkutil::zooKeeperNodeName(attach->fence));
    return attach;
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::allocateReplace(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const AttemptID & fence, const String & partition,
    const PartitionView * view, size_t count, const String & type) const
{
    return allocateNewParts(std::move(client), joined, fence, partition, view, Strings(count, partition), type);
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::allocateAdditions(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const AttemptID & fence, const Strings & partitions) const
{
    if (partitions.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No parts to add to the table {}", tablePath());
    return allocateNewParts(std::move(client), joined, fence, partitions.front(), /*view=*/ nullptr, partitions, "replace");
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::allocateNewParts(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const AttemptID & fence, const String & partition,
    const PartitionView * view, Strings new_partitions, const String & type) const
{
    const size_t count = new_partitions.size();
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    MapWithMemoryTracking<String, SharedMergeTreeBlockNumbers> numbers;
    if (view)
        numbers.emplace(partition, SharedMergeTreeBlockNumbers(partition, view->numbers.base));
    for (const auto & name : new_partitions)
        if (!numbers.contains(name))
            numbers.emplace(name, SharedMergeTreeBlockNumbers(name, partitionBase(*client, *session, joined, name)));
    std::unique_ptr<Commit> replace(new Commit(std::move(client), std::move(session), *this, joined, Commit::Kind::Replace, partition));
    replace->new_partitions = std::move(new_partitions);
    const auto get_partition = [&](size_t i) -> const String & { return view && !i ? partition : replace->new_partitions[i - (view != nullptr)]; };
    const auto path = joinZooKeeperPath(tablePath(), "attempts", fence.toString());
    {
        const Requests ops{
            checkEpoch(joined),
            makeCreateRequest(path, serializeRecord(SharedMergeTree::Attempt{type, time(nullptr), {}}), zkutil::CreateMode::Ephemeral)};
        Responses responses;
        const auto code = tryWrite(*replace->session, ops, responses);
        zkutil::KeeperMultiException::check(code, ops, responses);
        replace->fence = path;
    }

    /// The first one is the number of a drop. For everybody else the others are the block numbers of inserts: a drop takes them away,
    /// and a merge does not go across them. If one is taken away, nothing of this can be committed.
    const size_t total = count + (view != nullptr);
    replace->block_paths.reserve(total);
    replace->new_blocks.reserve(count);
    if (total)
    {
        /// One request for all of them, although it can be large, so that they follow each other. If another statement had a number in
        /// between, a drop could remove some of the new parts and leave the others. The commit has more requests than this one.
        Requests ops{checkEpoch(joined)};
        ops.reserve(total + 1);
        for (size_t i = 0; i < total; ++i)
            ops.emplace_back(makeCreateRequest(
                blockNumbersPath(get_partition(i)) + "/block-",
                serializeCommittingBlockOpToString(view && !i ? CommittingBlock::Op::Unknown : CommittingBlock::Op::NewPart),
                zkutil::CreateMode::EphemeralSequential));
        Responses responses;
        String last;
        const auto code = tryCreateSequentialFence(*replace->session, /* finalize_on_loss */ true, ops, responses, last);
        zkutil::KeeperMultiException::check(code, ops, responses);
        /// There is room for all of them, so none is lost here.
        for (size_t i = 1; i + 1 < responses.size(); ++i)
            replace->block_paths.push_back(std::move(dynamic_cast<Coordination::CreateResponse &>(*responses[i]).path_created));
        replace->block_paths.push_back(std::move(last));
    }
    for (size_t i = 0; i < total; ++i)
    {
        const auto number = numbers.at(get_partition(i)).fromNodeName(zkutil::zooKeeperNodeName(replace->block_paths[i]));
        if (view && !i)
            replace->block = number;
        else
            replace->new_blocks.push_back(number);
    }
    return replace;
}

Requests SharedMergeTreeKeeper::checkNoRecovery(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & other) const
{
    const Strings paths{tablePath() + "/recovery", other.tablePath() + "/recovery"};
    auto reads = keeper.get(paths);
    Requests ops;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (const auto recovery = parseRecord<SharedMergeTree::Recovery>(reads[i].data); recovery.state != "off")
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot move parts between two tables if one of them can be recovered from the object storage ({} is '{}')", paths[i], recovery.state);
        ops.emplace_back(makeCheckRequest(paths[i], reads[i].stat.version));
    }
    return ops;
}

void SharedMergeTreeKeeper::removeEarlierFences(
    const Commit & drop, const PartitionView & view, const std::function<void()> & check_cancelled) const
{
    if ((drop.kind != Commit::Kind::Drop && drop.kind != Commit::Kind::Replace) || drop.state != Commit::State::Allocated)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected the fence of a drop, not {}", drop.fence);

    /// The session that has created the fence sees all earlier ones. No other one may be used here.
    auto & keeper = *drop.session;
    const SharedMergeTreeBlockNumbers numbers(drop.partition, view.numbers.base);
    const auto parent = blockNumbersPath(drop.partition);
    Strings paths;
    for (const auto & name : keeper.getChildren(parent))
        if (numbers.fromNodeName(name) < drop.block)
            paths.push_back(joinZooKeeperPath(parent, name));
    if (paths.empty())
        return;

    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (check_cancelled)
            check_cancelled();
        if (reads[i].error == Error::ZNONODE)
            continue;
        if (reads[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
        const auto op = numbers.parse(zkutil::zooKeeperNodeName(paths[i]), reads[i].data).op;
        /// Mutations and other drops add no part.
        if (op != CommittingBlock::Op::NewPart && op != CommittingBlock::Op::Update)
            continue;

        /// Another table can reuse the path, and its first blocks have the same names.
        Requests ops{checkMarker(drop.joined), makeRemoveRequest(paths[i], -1)};
        Responses responses;
        auto code = tryWrite(keeper, ops, responses);
        if (code == Error::ZOK)
            continue;
        if (zkutil::getFailedOpIndex(code, responses) == 0)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} was dropped while the partition {} was dropped", tablePath(), drop.partition);
        if (code != Error::ZNONODE)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }
}

std::unique_ptr<SharedMergeTreeKeeper::Commit> SharedMergeTreeKeeper::createAttempt(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const AttemptID & fence, const String & type) const
{
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    const auto path = joinZooKeeperPath(tablePath(), "attempts", fence.toString());
    Requests ops{
        checkEpoch(joined),
        makeCreateRequest(path, serializeRecord(SharedMergeTree::Attempt{type, time(nullptr), {}}), zkutil::CreateMode::Ephemeral)};
    Responses responses;
    auto code = tryWrite(*session, ops, responses);
    zkutil::KeeperMultiException::check(code, ops, responses);
    return adoptFence(std::move(client), std::move(session), joined, path);
}

std::variant<std::unique_ptr<SharedMergeTreeKeeper::Insert>, SharedMergeTreeKeeper::ExistingToken> SharedMergeTreeKeeper::allocateInsert(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition,
    const TokenHashes & absent) const
{
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    SharedMergeTreeBlockNumbers numbers(partition, partitionBase(*client, *session, joined, partition));
    std::unique_ptr<Insert> insert(new Insert(std::move(client), std::move(session), *this, joined, partition));
    Requests ops{checkEpoch(joined)};
    const size_t first_token = ops.size();
    for (const auto & hash : absent)
    {
        checkTokenHash(hash, partition);
        ops.emplace_back(makeCheckRequest(tokenPath(hash), -1, true));
    }
    const size_t block_index = ops.size();
    ops.emplace_back(makeCreateRequest(
        blockNumbersPath(partition) + "/block-",
        serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart), zkutil::CreateMode::EphemeralSequential));
    /// `ZooKeeperWithFaultInjection` remembers ephemeral paths and removes
    /// them on any later fault. By then the same path can belong to another
    /// table. Only the owning session and the guarded release may remove it.
    Responses responses;
    auto code = tryCreateSequentialFence(*insert->session, /* finalize_on_loss */ true, ops, responses, insert->fence);
    if (code == Error::ZNODEEXISTS)
        if (const auto index = zkutil::getFailedOpIndex(code, responses); index >= first_token && index < block_index)
            return ExistingToken{absent[index - first_token]};
    zkutil::KeeperMultiException::check(code, ops, responses);
    insert->block = numbers.fromNodeName(zkutil::zooKeeperNodeName(insert->fence));
    warnIfBlockIsHigh(insert->block, partition);
    return insert;
}

void SharedMergeTreeKeeper::warnIfBlockIsHigh(Int64 block, const String & partition) const
{
    if (block >= (1LL << 30))
        LOG_WARNING(LogFrequencyLimiter(getLogger("SharedMergeTreeKeeper"), 60),
                    "At least half the block numbers for partition {} in {} are used", partition, tablePath());
}

MapWithMemoryTracking<String, Int64> SharedMergeTreeKeeper::readFirstOpenBlocks(zkutil::ZooKeeper & keeper, const Strings & partitions) const
{
    Strings paths;
    for (const auto & partition : partitions)
        paths.push_back(blockNumbersPath(partition));
    MapWithMemoryTracking<String, Int64> result;
    if (paths.empty())
        return result;

    const auto partition_bases = readBases(keeper, partitions);
    auto lists = keeper.getChildren(paths);
    for (size_t i = 0; i < partitions.size(); ++i)
    {
        const SharedMergeTreeBlockNumbers numbers(partitions[i], partition_bases[i]);
        for (const auto & name : lists[i].names)
        {
            const auto number = numbers.fromNodeName(name);
            auto [it, inserted] = result.emplace(partitions[i], number);
            if (!inserted)
                it->second = std::min(it->second, number);
        }
    }
    return result;
}

SharedMergeTreeKeeper::MutationsView SharedMergeTreeKeeper::readMutations(zkutil::ZooKeeper & keeper) const
{
    /// A Keeper node that lags would give a version that is refused again and again.
    keeper.sync(tablePath());
    const auto responses = keeper.multi({
        zkutil::makeGetRequest(mutationsPath()),
        zkutil::makeListRequest(joinZooKeeperPath(tablePath(), "block_numbers"))});
    const auto & node = dynamic_cast<const Coordination::GetResponse &>(*responses.at(0));
    const auto & list = dynamic_cast<const Coordination::ListResponse &>(*responses.at(1));

    MutationsView view{parseRecord<Mutations>(node.data), node.stat.version, {}, list.stat.czxid, list.stat.cversion};
    for (const auto & partition : list.names)
        if (MergeTreePartInfo::getKind(partition) != MergeTreePartInfo::Kind::Patch)
            view.partitions.push_back(partition);
    return view;
}

Int32 SharedMergeTreeKeeper::readMutationsVersion(zkutil::ZooKeeper & keeper) const
{
    Coordination::Stat stat;
    keeper.get(mutationsPath(), &stat);
    return stat.version;
}

std::unique_ptr<SharedMergeTreeKeeper::Mutation> SharedMergeTreeKeeper::allocateMutation(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const MutationsView & view,
    const Strings & partitions, const AttemptID & fence) const
{
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    std::unique_ptr<Mutation> mutation(new Mutation(std::move(client), std::move(session), *this, joined));
    mutation->mutation_id = fmt::format("{:010}", view.mutations.next);
    mutation->next = view.mutations;
    ++mutation->next.next;
    mutation->version = view.version;

    mutation->partitions_check
        = checkIdentity(joinZooKeeperPath(tablePath(), "block_numbers"), view.partitions_czxid, -1, view.partitions_cversion);

    /// The commit checks the version of `mutations` again. Here it saves block numbers that would be useless.
    auto numbers = allocateNumbers(
        *mutation, {checkEpoch(joined), makeCheckRequest(mutationsPath(), view.version), mutation->partitions_check},
        partitions, CommittingBlock::Op::Mutation, fence, "mutation");
    if (!numbers)
        return nullptr;
    mutation->numbers = std::move(*numbers);
    return mutation;
}

std::optional<std::map<String, Int64>> SharedMergeTreeKeeper::allocateNumbers(
    Commit & commit, const Requests & checks, const Strings & partitions, CommittingBlock::Op op, const AttemptID & fence,
    const String & type) const
{
    Requests ops = checks;
    const size_t fence_index = ops.size();
    ops.emplace_back(makeCreateRequest(
        joinZooKeeperPath(tablePath(), "attempts", fence.toString()),
        serializeRecord(SharedMergeTree::Attempt{type, time(nullptr), {}}), zkutil::CreateMode::Ephemeral));
    for (const auto & partition : partitions)
        ops.emplace_back(makeCreateRequest(
            blockNumbersPath(partition) + "/block-", serializeCommittingBlockOpToString(op), zkutil::CreateMode::EphemeralSequential));

    commit.block_paths.reserve(partitions.size());
    Responses responses;
    auto code = tryCreateFences(*commit.session, /* finalize_on_loss */ true, ops, responses, [&]
    {
        commit.fence = takeName(responses[fence_index]);
        for (size_t i = 0; i < partitions.size(); ++i)
            commit.block_paths.push_back(takeName(responses[fence_index + 1 + i]));
    });
    if (code == Error::ZBADVERSION)
        if (const auto index = zkutil::getFailedOpIndex(code, responses); index > 0 && index < fence_index)
            return {};
    zkutil::KeeperMultiException::check(code, ops, responses);

    /// This session has created the numbers for this incarnation, so it also sees the bases of it.
    const auto partition_bases = readBases(*commit.session, partitions);
    std::map<String, Int64> numbers;
    for (size_t i = 0; i < partitions.size(); ++i)
    {
        const SharedMergeTreeBlockNumbers block_numbers(partitions[i], partition_bases[i]);
        const auto number = block_numbers.fromNodeName(zkutil::zooKeeperNodeName(commit.block_paths[i]));
        warnIfBlockIsHigh(number, partitions[i]);
        numbers.emplace(partitions[i], number);
    }
    return numbers;
}

void SharedMergeTreeKeeper::enableLightweightUpdates(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    const auto format_path = tablePath() + "/format";
    const auto epochs_path = tablePath() + "/epochs";
    while (true)
    {
        Coordination::Stat format_stat;
        auto format = parseRecord<Format>(keeper.get(format_path, &format_stat));
        if (format.has(Format::lightweight_updates))
            return;

        /// A join raises the version of this node. So if the multi finds the same version, every epoch that is open then is in the list.
        Coordination::Stat epochs_stat;
        const auto epochs = keeper.getChildren(epochs_path, &epochs_stat);
        Strings paths;
        for (const auto & epoch : epochs)
            paths.push_back(epochPath(epoch));
        auto records = keeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            /// Closed since.
            if (records[i].error == Error::ZNONODE)
                continue;
            if (records[i].error != Error::ZOK)
                throw Coordination::Exception::fromPath(records[i].error, paths[i]);
            const auto record = parseRecord<Epoch>(records[i].data);
            if (!std::ranges::contains(record.supported_features, Format::lightweight_updates))
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "The table at {} cannot have lightweight updates yet, because the replica {} on the host {} has an older version. "
                    "Update that server first. If it is gone for good, use SYSTEM DROP REPLICA", tablePath(), record.replica, record.host);
        }

        format.features.emplace_back(Format::lightweight_updates);
        const auto locks_path = tablePath() + "/lightweight_updates";
        const Requests ops{
            checkEpoch(joined),
            makeCheckRequest(epochs_path, epochs_stat.version),
            makeSetRequest(format_path, serializeRecord(format), format_stat.version),
            makeCreateRequest(locks_path, "", zkutil::CreateMode::Persistent),
            makeCreateRequest(locks_path + "/in_progress", "", zkutil::CreateMode::Persistent)};
        Responses responses;
        const auto code = tryWrite(keeper, ops, responses);
        /// Somebody has joined, or has added the feature.
        if (code == Error::ZBADVERSION)
            continue;
        zkutil::KeeperMultiException::check(code, ops, responses);
        LOG_INFO(getLogger("SharedMergeTreeKeeper"),
            "The table at {} has its first lightweight update. Servers without lightweight updates cannot use this table any more", tablePath());
        return;
    }
}

std::unique_ptr<SharedMergeTreeKeeper::Update> SharedMergeTreeKeeper::allocateUpdate(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const Strings & partitions,
    const AttemptID & fence) const
{
    auto session = client->getKeeper();
    if (!session || session->expired())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED);
    std::unique_ptr<Update> update(new Update(std::move(client), std::move(session), *this, joined));
    update->numbers = allocateNumbers(*update, {checkEpoch(joined)}, partitions, CommittingBlock::Op::Update, fence, "update").value();
    return update;
}

void SharedMergeTreeKeeper::allocatePatches(Update & update, Strings partitions) const
{
    /// Also if an earlier call has failed after it had created the numbers.
    if (update.state != Commit::State::Allocated || update.block_paths.size() != update.numbers.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected an update without patches, not {}", update.fence);
    if (partitions.size() > max_parts_of_update)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "The lightweight UPDATE needs {} patch parts, the limit is {}. Use ALTER TABLE ... UPDATE", partitions.size(), max_parts_of_update);

    Requests ops{checkEpoch(update.joined)};
    /// As in `partitionBase`, but for all partitions at once.
    SetWithMemoryTracking<String> distinct(partitions.begin(), partitions.end());
    for (const auto & partition : distinct)
    {
        ops.emplace_back(makeCreateRequest(
            blockNumbersPath(partition), serializeRecord(BlockNumbers{}), zkutil::CreateMode::Persistent, true));
        ops.emplace_back(makeCreateRequest(jobsPath(partition), "", zkutil::CreateMode::Persistent, true));
    }
    const size_t first_number = ops.size();
    for (const auto & partition : partitions)
        ops.emplace_back(makeCreateRequest(
            blockNumbersPath(partition) + "/block-",
            serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart), zkutil::CreateMode::EphemeralSequential));

    const size_t first_path = update.block_paths.size();
    update.block_paths.reserve(first_path + partitions.size());
    update.new_blocks.reserve(partitions.size());
    Responses responses;
    auto code = tryCreateFences(*update.session, /* finalize_on_loss */ true, ops, responses, [&]
    {
        for (size_t i = 0; i < partitions.size(); ++i)
            update.block_paths.push_back(takeName(responses[first_number + i]));
    });
    zkutil::KeeperMultiException::check(code, ops, responses);

    const auto partition_bases = readBases(*update.session, partitions);
    for (size_t i = 0; i < partitions.size(); ++i)
    {
        const SharedMergeTreeBlockNumbers block_numbers(partitions[i], partition_bases[i]);
        const auto number = block_numbers.fromNodeName(zkutil::zooKeeperNodeName(update.block_paths[first_path + i]));
        warnIfBlockIsHigh(number, partitions[i]);
        update.new_blocks.push_back(number);
    }
    update.new_partitions = std::move(partitions);
}

SharedMergeTreeKeeper::CommitResult SharedMergeTreeKeeper::Mutation::send(const LogEntry & entry, Floor floor_, Int32 metadata_version)
{
    if (!entry.mutation || entry.mutation->id != mutation_id)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an entry with the mutation {} for {}", mutation_id, fence);
    const bool is_alter = entry.type == "alter";
    if (is_alter && entry.metadata_version != metadata_version + 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The ALTER with the mutation {} does not follow the metadata version {}", mutation_id, metadata_version);
    if (is_alter)
        next.altered = entry.metadata_version;

    const auto table = zkutil::parentZooKeeperPath(marker);
    const auto path = table + "/mutations";
    Requests extra{makeSetRequest(path, serializeRecord(next), version)};
    persistent(extra, joinZooKeeperPath(path, mutation_id), entry.mutation->text);
    const size_t metadata_index = extra.size();
    if (is_alter)
    {
        extra.emplace_back(makeSetRequest(table + "/metadata", *entry.metadata, metadata_version));
        extra.emplace_back(makeSetRequest(table + "/columns", *entry.columns, -1));
    }
    const size_t partitions_index = extra.size();
    if (is_alter)
        extra.emplace_back(partitions_check);

    /// The `set` checks the version already, and after it the version is another one.
    auto result = Commit::send(entry, std::move(floor_), extra, /*tokens=*/ nullptr, /*partitions=*/ nullptr,
        is_alter ? std::nullopt : std::optional(metadata_version));
    if (auto * refused = std::get_if<Refused>(&result); refused && refused->extra_index)
    {
        if (*refused->extra_index == 0 || *refused->extra_index == partitions_index)
            refused->reason = Refused::Reason::Mutations;
        else if (*refused->extra_index >= metadata_index)
            refused->reason = Refused::Reason::Metadata;
    }
    return result;
}

SharedMergeTreeKeeper::CommitResult SharedMergeTreeKeeper::Update::send(
    const LogEntry & entry, Floor floor_, const PartitionViews & view, Int32 metadata_version)
{
    for (const auto & added : entry.added)
    {
        const auto & part = added.part;
        const auto info = MergeTreePartInfo::fromPartName(part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        const auto original = numbers.find(info.isPatch() ? info.getOriginalPartitionId() : "");
        if (original == numbers.end() || info.mutation != original->second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} is no patch of the update {}", part.name, fence);
        if (part.metadata_version > metadata_version)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The part {} was written with the metadata version {}, which is newer than {}",
                part.name, part.metadata_version, metadata_version);
    }
    return Commit::send(entry, std::move(floor_), /*extra=*/ {}, /*tokens=*/ nullptr, &view, metadata_version);
}

SharedMergeTreeKeeper::Commit::~Commit() noexcept
{
    /// Besides the fence that decides, a commit can have more block numbers. If the commit is absent, they can still be there.
    if (state == State::Committed || (block_paths.empty() && (state == State::Absent || fence.empty())))
        return;
    LockMemoryExceptionInThread lock(VariableContext::Global);
    if (state == State::Unknown)
    {
        try
        {
            LOG_WARNING(getLogger("SharedMergeTreeKeeper"), "Unresolved SharedMergeTree commit {} at {}", id, marker);
        }
        catch (...)
        {
            tryLogCurrentException("SharedMergeTreeKeeper");
        }
    }
    if (!session || session->expired())
        return;
    /// The table of an unresolved commit can also be destroyed by a background thread that has nothing to do with Keeper.
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeKeeper::Commit");
    try
    {
        /// Removing even an unresolved fence prevents a late commit. It
        /// proves nothing here about a previous send and releases no blobs.
        /// A block path can recur in the next incarnation.
        Strings paths;
        if (state != State::Absent && !fence.empty())
            paths.push_back(fence);
        paths.insert(paths.end(), block_paths.begin(), block_paths.end());
        while (!paths.empty())
        {
            Requests ops{checkIdentity(marker, joined.marker_czxid)};
            for (const auto & path : paths)
                ops.emplace_back(makeRemoveRequest(path, -1));
            Responses responses;
            auto code = session->tryMulti(ops, responses);
            if (code == Error::ZOK)
                return;
            if (code != Error::ZNONODE && code != Error::ZBADVERSION)
                zkutil::KeeperMultiException::check(code, ops, responses);
            const auto index = zkutil::getFailedOpIndex(code, responses);
            /// The table is gone. Or an unresolved commit has happened, and has removed all of them.
            if (index == 0 || (state == State::Unknown && index == 1))
                return;
            paths.erase(paths.begin() + index - 1);
        }
        return;
    }
    catch (...)
    {
        /// An attempt fence holds up no other operation.
        if (kind == Kind::Attempt)
        {
            tryLogCurrentException("SharedMergeTreeKeeper", "Cannot release a SharedMergeTree attempt fence");
            return;
        }
        tryLogCurrentException("SharedMergeTreeKeeper", "Cannot release a commit fence, ending its Keeper session");
    }

    try
    {
        if (!session->expired())
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeSessionsEndedByFence);
            LOG_ERROR(getLogger("SharedMergeTreeKeeper"), "Ending the Keeper session, because the fence {} could not be released", fence);
            session->finalize("Cannot release a SharedMergeTree commit fence");
        }
    }
    catch (...)
    {
        tryLogCurrentException("SharedMergeTreeKeeper", "Cannot end the session of a commit fence");
    }
}

void SharedMergeTreeKeeper::Commit::check(const LogEntry & entry, const Floor & floor_) const
{
    const bool can_send_again = kind == Kind::Drop || kind == Kind::Replace || kind == Kind::Update;
    if ((state != State::Allocated && !(can_send_again && state == State::Rejected)) || floor_.position < -1 || !floor_.pin)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid SharedMergeTree commit state or floor");
    if (entry.epoch != joined.epoch || entry.type == "create" || entry.type == "recovered" || entry.type == "close epoch")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong SharedMergeTree entry for {}", epoch_path);
    if (!entry.tokens.empty() && kind != Kind::Block)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only an insert can have deduplication tokens, not {}", fence);

    if (kind == Kind::Block)
    {
        const bool is_attach = entry.type == "attach";
        if ((entry.type != "insert" && !is_attach) || entry.added.size() != 1 || (is_attach && !entry.tokens.empty()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an insert or an attach for {}", fence);
        const auto & part = entry.added.front().part;
        /// With `optimize_on_insert`, `MergeTreeDataWriter` can merge the block
        /// into a level-one part before it receives its block number. An attached part keeps its level.
        auto info = MergeTreePartInfo::fromPartName(part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        if (info.getPartitionId() != partition || info.min_block != block || info.max_block != block
            || (info.level > 1 && !is_attach) || info.mutation)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} does not match the block number {}", part.name, fence);
        for (const auto & hash : entry.tokens)
            checkTokenHash(hash, partition);
    }
    else if (kind == Kind::Replace)
    {
        if ((entry.type != "replace" && entry.type != "move in") || entry.id != zkutil::zooKeeperNodeName(fence)
            || entry.added.size() != new_blocks.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected {} new parts for {}", new_blocks.size(), fence);
        for (size_t i = 0; i < new_blocks.size(); ++i)
        {
            const auto & part = entry.added[i].part;
            const auto info = MergeTreePartInfo::fromPartName(part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
            if (info.getPartitionId() != new_partitions[i] || info.min_block != new_blocks[i] || info.max_block != new_blocks[i] || info.mutation
                || part.metadata_version != entry.added.front().part.metadata_version)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} does not match the block number {} of {}", part.name, new_blocks[i], fence);
        }
        if (!block && (!entry.removed.empty() || !entry.void_ranges.empty()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Nothing can be removed for {}", fence);
    }
    else if (kind == Kind::Update)
    {
        if (entry.type != "update" || entry.id != zkutil::zooKeeperNodeName(fence) || entry.added.size() != new_blocks.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an update with {} patch parts for {}", new_blocks.size(), fence);
        for (size_t i = 0; i < new_blocks.size(); ++i)
        {
            const auto & name = entry.added[i].part.name;
            const auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
            if (info.getPartitionId() != new_partitions[i] || info.min_block != new_blocks[i] || info.max_block != new_blocks[i])
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} does not match the block number {} of {}", name, new_blocks[i], fence);
        }
    }
    if (kind == Kind::Drop || (kind == Kind::Replace && block))
    {
        if ((kind == Kind::Drop && entry.type != "drop" && entry.type != "detach" && entry.type != "move out")
            || entry.type == "move in" || entry.void_ranges.size() != 1
            || entry.void_ranges.front().partition != partition
            || entry.void_ranges.front().first != 0 || entry.void_ranges.front().last != block - 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a drop of all blocks below {} for {}", block, fence);
        for (const auto & part : entry.removed)
        {
            auto info = MergeTreePartInfo::fromPartName(part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
            /// The blocks of a patch part are numbers of its own partition. Its version is the block number of the update.
            if (info.getOriginalPartitionId() != partition || (info.isPatch() ? info.getDataVersion() : info.max_block) >= block)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} is not below the drop fence {}", part.name, fence);
        }
    }
    if (kind == Kind::Job)
    {
        /// A merge that leaves no rows adds nothing. `serializeRecord` checks that all sources are in one partition.
        const bool adds_nothing = entry.type == "merge" && entry.added.empty() && !entry.removed.empty();
        if ((entry.type != "merge" && entry.type != "mutate") || (entry.added.size() != 1 && !adds_nothing)
            || !(adds_nothing ? entry.removed.front().name : entry.added.front().part.name).starts_with(partition + "_"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong SharedMergeTree job for {}", fence);
    }
    else if ((kind == Kind::Attempt || kind == Kind::Mutation) && (entry.type == "merge" || entry.type == "mutate" || entry.type == "insert"
        || entry.type == "attach" || entry.type == "replace" || entry.type == "move in" || entry.type == "move out"
        || entry.type == "update"
        || entry.mutation.has_value() != (kind == Kind::Mutation)
        || (AttemptID::parse(entry.id).isFence() && entry.id != zkutil::zooKeeperNodeName(fence))))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong SharedMergeTree attempt for {}", fence);
}

SharedMergeTreeKeeper::Commit::Layout SharedMergeTreeKeeper::Commit::append(
    Requests & ops, const LogEntry & entry, const Requests & extra, const TokenView * tokens, const PartitionViews * partitions,
    std::optional<Int32> metadata_version) const
{
    Layout layout;
    layout.epoch = ops.size();
    const auto data = serializeRecord(entry);
    if (kind == Kind::Update && data.size() > max_bytes_of_update)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "The records of the {} patch parts of {} have {} bytes, the limit is {}. Use ALTER TABLE ... UPDATE",
            entry.added.size(), fence, data.size(), max_bytes_of_update);
    const auto table = zkutil::parentZooKeeperPath(marker);
    ops.emplace_back(checkIdentity(epoch_path, joined.epoch_czxid));
    ops.insert(ops.end(), extra.begin(), extra.end());
    layout.fence = ops.size();
    ops.emplace_back(makeRemoveRequest(fence, -1));
    for (const auto & path : block_paths)
        ops.emplace_back(makeRemoveRequest(path, -1));
    layout.metadata = ops.size();
    if (kind == Kind::Block || (kind == Kind::Replace && !entry.added.empty()))
    {
        const auto written_version = entry.added.front().part.metadata_version;
        if (metadata_version && *metadata_version < written_version)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The part {} was written with the metadata version {}, which is newer than {}",
                entry.added.front().part.name, written_version, *metadata_version);
        metadata_version = metadata_version.value_or(written_version);
    }
    if (metadata_version)
        ops.emplace_back(makeCheckRequest(table + "/metadata", *metadata_version));

    layout.first_input = ops.size();
    for (const auto & part : entry.removed)
    {
        auto path = entry.isDetachedRemoval(part) ? joinZooKeeperPath(table, "detached", part.uid) : joinZooKeeperPath(table, "parts", part.name);
        ops.emplace_back(makeRemoveRequest(path, -1));
    }
    /// The owners whose objects cannot be deleted before this commit. As long as a record that uses them is in the table, the cleaner
    /// does not look at them, and the reference is there as soon as it is gone. The codec compares the numbers of their objects.
    UnorderedSetWithMemoryTracking<std::string_view> protected_owners;
    for (const auto & part : entry.removed)
    {
        protected_owners.insert(part.uid);
        for (const auto & dep : part.deps)
            protected_owners.insert(dep.uid);
    }
    layout.first_output = ops.size();
    auto add = [&](const PartRecord & part, const String & path)
    {
        part.checkOwnKeys(incarnation, shards);
        persistent(ops, path, serializeRecord(part));
        for (const auto & dep : part.deps)
        {
            if (dep.incarnation != incarnation)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The part {} uses objects of another SharedMergeTree table", part.name);
            if (!protected_owners.contains(dep.uid))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The part {} uses objects of {}, but this commit removes no part that has them", part.name, dep.uid);
            const auto references = joinZooKeeperPath(root, "refs", dep.uid);
            ops.emplace_back(makeCreateRequest(references, "", zkutil::CreateMode::Persistent, /*ignore_if_exists=*/ true));
            persistent(ops, joinZooKeeperPath(references, part.uid),
                serializeRecord(Reference{incarnation, table, dep.own_blobs, dep.own_bytes, {}}));
        }
    };
    for (const auto & added : entry.added)
    {
        if (added.small_files && added.part.storage == "full")
        {
            auto manifest = parseRecord<Manifest>(*added.small_files);
            added.part.checkOwnKeys(incarnation, shards, &manifest);
        }
        add(added.part, joinZooKeeperPath(table, "parts", added.part.name));
    }
    for (const auto & part : entry.detached)
        add(part, joinZooKeeperPath(table, "detached", part.uid));

    layout.first_partition = ops.size();
    MapWithMemoryTracking<String, VectorWithMemoryTracking<BlockRange>> void_ranges;
    for (const auto & range : entry.void_ranges)
        void_ranges[range.partition].push_back(range);
    /// An `UPDATE` adds no range, so the content stays the same. But the new version tells a statement that moves the rows of the
    /// partition away that it has missed these patches.
    if (kind == Kind::Update)
        for (const auto & added : entry.added)
        {
            const auto info = MergeTreePartInfo::fromPartName(added.part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
            void_ranges[info.getOriginalPartitionId()];
        }
    for (auto & [name, ranges] : void_ranges)
    {
        if (!partitions || !partitions->contains(name))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The void ranges of the partition {} were not read for {}", name, fence);
        const auto & view = partitions->at(name);
        auto numbers = view.numbers;
        ranges.insert(ranges.end(), numbers.void_ranges.begin(), numbers.void_ranges.end());
        numbers.void_ranges = joinRanges(std::move(ranges));
        ops.emplace_back(makeSetRequest(joinZooKeeperPath(table, "block_numbers", name), serializeRecord(numbers), view.version));
    }

    layout.first_token = ops.size();
    if (!entry.tokens.empty())
    {
        UnorderedMapWithMemoryTracking<std::string_view, Int64> replaced;
        if (tokens)
            for (const auto & item : tokens->tokens)
                if (item.state == TokenState::Void)
                    replaced.emplace(item.hash, item.czxid);

        const auto & part = entry.added.front().part;
        const auto token = serializeRecord(SharedMergeTree::Token{part.name, part.uid, block, {}});
        bool checks_void_ranges = false;
        for (const auto & hash : entry.tokens)
        {
            const auto path = joinZooKeeperPath(table, "deduplication_hashes", hash);
            if (auto it = replaced.find(hash); it != replaced.end())
            {
                /// The rows of the old token must still be gone.
                if (!std::exchange(checks_void_ranges, true))
                    ops.emplace_back(makeCheckRequest(zkutil::parentZooKeeperPath(fence), tokens->void_version));
                /// Never `set` a token. Another retry that has read the old
                /// content recognizes the new owner only by the `czxid`.
                ops.emplace_back(checkIdentity(path, it->second));
                ops.emplace_back(makeRemoveRequest(path, -1));
            }
            persistent(ops, path, token);
        }
    }
    layout.replaced = ops.size();
    if (has_recovery)
        ops.emplace_back(makeCheckRequest(table + "/replaced", -1, /*not_exists=*/ true));
    layout.log = ops.size();
    appendLog(ops, table, data);
    return layout;
}

SharedMergeTreeKeeper::Refused SharedMergeTreeKeeper::Commit::getRefusal(const Layout & layout, size_t index, Error code, const String & path)
{
    using Reason = Refused::Reason;
    Refused result{Reason::Other, code, path, {}};
    if (index == layout.epoch)
        result.reason = Reason::Epoch;
    else if (index < layout.fence)
        result.extra_index = index - layout.epoch - 1;
    else if (index < layout.metadata)
        result.reason = Reason::Fence;
    else if (index < layout.first_input)
        result.reason = Reason::Metadata;
    else if (index < layout.first_output && code == Error::ZNONODE)
        result.reason = Reason::MissingInput;
    else if (index >= layout.first_output && index < layout.first_partition && code == Error::ZNODEEXISTS)
        result.reason = Reason::ExistingOutput;
    else if (index >= layout.first_partition && index < layout.first_token)
        result.reason = Reason::Partition;
    else if (index >= layout.first_token && index < layout.replaced)
        result.reason = Reason::Token;
    else if (index >= layout.replaced && index < layout.log)
        result.reason = Reason::Replaced;
    return result;
}

SharedMergeTreeKeeper::CommitResult SharedMergeTreeKeeper::Commit::send(
    const LogEntry & entry, Floor floor_, const Requests & extra, const TokenView * tokens, const PartitionViews * partitions,
    std::optional<Int32> metadata_version, MoveSource * move_source)
{
    check(entry, floor_);
    if (entry.type == "move out" || (entry.type == "move in") != (move_source != nullptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Both sides of a move have to be committed together, not only '{}'", entry.type);

    Requests ops;
    Layout source_layout;
    if (move_source)
    {
        const auto & other = *move_source->commit;
        const auto & out = move_source->entry;
        other.check(out, move_source->floor);
        if (out.type != "move out" || other.session != session || other.incarnation == incarnation || out.removed.size() != entry.added.size()
            || (has_recovery && other.has_recovery) || out.cross->fence != entry.id || out.cross->incarnation != incarnation
            || entry.cross->fence != out.id || entry.cross->incarnation != other.incarnation)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The two sides of the move with the fence {} do not belong together", fence);
        source_layout = other.append(ops, out, /*extra=*/ {}, /*tokens=*/ nullptr, &move_source->partitions, move_source->metadata_version);
    }
    const auto layout = append(ops, entry, extra, tokens, partitions, metadata_version);

    using Reason = Refused::Reason;
    if (client->expired() || client->getKeeper() != session)
    {
        state = State::Rejected;
        return Refused{Reason::Fence, Error::ZSESSIONEXPIRED, fence, {}};
    }
    id = entry.id;
    floor = std::move(floor_);
    if (move_source)
    {
        source = std::move(move_source->commit);
        source->id = move_source->entry.id;
        source->floor = std::move(move_source->floor);
        source->state = State::Unknown;
    }
    Responses responses;
    state = State::Unknown;
    try
    {
        if (kind == Kind::Block || kind == Kind::Update)
            fiu_do_on(FailPoints::smt_commit_write_zk_fail_before_op, { throw Coordination::Exception(Error::ZCONNECTIONLOSS); });
        else if (kind == Kind::Job)
            fiu_do_on(FailPoints::smt_commit_merge_mutate_zk_fail_before_op, { throw Coordination::Exception(Error::ZCONNECTIONLOSS); });
        else if (kind == Kind::Drop || kind == Kind::Replace)
            fiu_do_on(FailPoints::smt_commit_partition_zk_fail_before_op, { throw Coordination::Exception(Error::ZCONNECTIONLOSS); });

        auto code = tryWrite(*session, ops, responses, client.get());

        if (kind == Kind::Block || kind == Kind::Update)
            fiu_do_on(FailPoints::smt_commit_write_zk_fail_after_op, { throw Coordination::Exception(Error::ZCONNECTIONLOSS); });
        else if (kind == Kind::Job)
            fiu_do_on(FailPoints::smt_commit_merge_mutate_zk_fail_after_op, { throw Coordination::Exception(Error::ZCONNECTIONLOSS); });
        else if (kind == Kind::Drop || kind == Kind::Replace)
            fiu_do_on(FailPoints::smt_commit_partition_zk_fail_after_op, { throw Coordination::Exception(Error::ZCONNECTIONLOSS); });

        if (code != Error::ZOK)
        {
            /// `tryMulti` returns only definite user errors. The multi rolled back.
            state = State::Rejected;
            floor.pin.reset();
            const auto index = zkutil::getFailedOpIndex(code, responses);
            const bool is_in_source = index < layout.epoch;
            auto result = getRefusal(is_in_source ? source_layout : layout, index, code, ops.at(index)->getPath());
            result.is_in_source = is_in_source;
            if (source)
            {
                source->state = State::Rejected;
                source->floor.pin.reset();
                /// It can be sent again, together with another commit.
                move_source->commit = std::move(source);
            }
            return result;
        }
        auto get_sequence = [&](size_t index)
        {
            return parseLogName(zkutil::zooKeeperNodeName(dynamic_cast<const Coordination::CreateResponse &>(*responses.at(index)).path_created));
        };
        const Committed result{get_sequence(layout.log), source ? std::optional(get_sequence(source_layout.log)) : std::nullopt};
        state = State::Committed;
        floor.pin.reset();
        if (source)
        {
            source->state = State::Committed;
            source->floor.pin.reset();
        }
        return result;
    }
    catch (...)
    {
        if (state != State::Unknown)
            throw;
        return Unknown{std::current_exception()};
    }
}

std::optional<Int64> SharedMergeTreeKeeper::Commit::resolve(zkutil::ZooKeeper & live_session)
{
    const bool is_source_unknown = source && source->state == State::Unknown;
    if (state == State::Unknown)
        resolved_sequence = resolveOwn(live_session);
    else if (!is_source_unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "An unresolved SharedMergeTree commit is required");
    if (!is_source_unknown)
        return resolved_sequence;

    if (!resolved_sequence)
    {
        /// The multi needed the fence of this commit, which is gone for good.
        source->state = State::Rejected;
        source->floor.pin.reset();
        return {};
    }
    try
    {
        source_sequence = source->resolveOwn(live_session);
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION)
            throw;
        /// The other table was dropped, or its epoch was closed and the entry is not in its log any more. Whoever has joined it since
        /// then has read the parts without those of the move.
        LOG_INFO(getLogger("SharedMergeTreeKeeper"), "The move {} was committed, but its entry in the other table is gone: {}", id, e.message());
        source->state = State::Committed;
        source->floor.pin.reset();
        return resolved_sequence;
    }
    if (!source_sequence)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The move {} was committed only in one of its tables", id);
    return resolved_sequence;
}

std::optional<Int64> SharedMergeTreeKeeper::Commit::resolveOwn(zkutil::ZooKeeper & live_session)
{
    if (state != State::Unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "An unresolved SharedMergeTree commit is required");

    const int unknown = kind == Kind::Block ? ErrorCodes::UNKNOWN_STATUS_OF_INSERT : ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION;
    Requests ops{checkIdentity(marker, joined.marker_czxid), makeRemoveRequest(fence, -1)};
    Responses responses;
    auto code = live_session.tryMulti(ops, responses);
    if (code == Error::ZOK)
    {
        state = State::Absent;
        floor.pin.reset();
        return {};
    }
    if (code == Error::ZBADVERSION)
        throw Exception(unknown, "Reused table path while resolving commit {}", id);
    if (code != Error::ZNONODE)
        zkutil::KeeperMultiException::check(code, ops, responses);
    if (zkutil::getFailedOpIndex(code, responses) != 1)
        throw Exception(unknown, "Lost table incarnation while resolving commit {}", id);

    /// The fence cannot reappear. Take a finite head after sync, and look for the
    /// immutable id even if the part has since been merged or removed.
    const auto log = zkutil::parentZooKeeperPath(marker) + "/log";
    live_session.sync(log);
    Strings children;
    if (live_session.tryGetChildren(log, children) == Error::ZNONODE)
        throw Exception(unknown, "Lost log while resolving commit {}", id);
    VectorWithMemoryTracking<Int64> sequences;
    for (const auto & name : children)
        sequences.push_back(parseLogName(name));
    std::ranges::sort(sequences);
    bool gap = sequences.empty() || sequences.back() < floor.position;
    Int64 previous = floor.position;
    /// Keep a batch small even when each entry includes its small files.
    constexpr size_t batch_size = 16;
    auto first = std::ranges::upper_bound(sequences, floor.position);
    while (first != sequences.end())
    {
        const auto count = std::min<size_t>(batch_size, sequences.end() - first);
        VectorWithMemoryTracking<String> paths;
        paths.reserve(count);
        for (size_t i = 0; i < count; ++i)
            paths.push_back(fmt::format("{}/log-{:010}", log, first[i]));
        auto reads = live_session.tryGet(paths.begin(), paths.end());
        for (size_t i = 0; i < count; ++i)
        {
            const auto sequence = first[i];
            gap |= sequence != previous + 1;
            previous = sequence;
            if (reads[i].error == Error::ZNONODE)
            {
                gap = true;
                continue;
            }
            if (reads[i].error != Error::ZOK)
                throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
            if (parseRecord<LogEntry>(reads[i].data).id == id)
            {
                state = State::Committed;
                floor.pin.reset();
                return sequence;
            }
        }
        first += count;
    }

    if (gap || live_session.tryMulti(
            {checkIdentity(marker, joined.marker_czxid), checkIdentity(epoch_path, joined.epoch_czxid)}, responses) != Error::ZOK)
        throw Exception(unknown, "Incomplete log or closed epoch while resolving commit {}", id);

    state = State::Absent;
    floor.pin.reset();
    return {};
}

}
