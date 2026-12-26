#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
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


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_ESCAPE_SEQUENCE;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace FailPoints
{
    extern const char smt_join_throw_before_confirmation[];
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

Coordination::RequestPtr checkIdentity(const String & path, Int64 czxid, Int32 version = -1, Int32 cversion = -1)
{
    if (czxid == -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing creation zxid for {}", path);
    return makeCheckRequest(path, -1, false, Coordination::Stat{
        .czxid = czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = version, .cversion = cversion,
        .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1});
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

void closeEpoch(Requests & ops, const String & table, const String & epoch, Int64 czxid, const LogEntry & close, bool remove_active)
{
    if (close.type != "close epoch" || close.closed != epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a log entry closing epoch {}", epoch);

    const auto path = joinZooKeeperPath(table, "epochs", epoch);
    ops.emplace_back(checkIdentity(path, czxid));
    /// Leave another process's liveness node alone. If it reconnects, removing its
    /// epoch will fail with `ZNOTEMPTY` and abort this entire multi.
    if (remove_active)
        ops.emplace_back(makeRemoveRequest(path + "/active", -1));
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
    Int32 cversion = -1;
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
        result.cversion = reads[1].stat.cversion;
        auto epoch = parseRecord<Epoch>(reads[1].data);
        if (epoch.replica != replica || epoch.server != previous->server)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Epoch {} does not belong to replica {} in {}", previous->epoch, replica, table);
        if (reads[4].error != Error::ZOK)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing position for epoch {} in {}", previous->epoch, table);
        parseRecord<Position>(reads[4].data);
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
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No block numbers left in partition {}", partition);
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

SharedMergeTreeKeeper::SharedMergeTreeKeeper(TableMarker marker_, RegistryEntry registry_)
    : marker(std::move(marker_)), registry(std::move(registry_))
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

String SharedMergeTreeKeeper::newEpoch(const UUID & random) const
{
    /// Two machines cloned with the same random state must not create the same
    /// owner of a global reference in two different tables.
    SipHash hash;
    auto incarnation = parseUUID({reinterpret_cast<const UInt8 *>(marker.incarnation.data()), marker.incarnation.size()});
    hash.update(incarnation.toUnderType());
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

String SharedMergeTreeKeeper::positionPath(const String & epoch) const
{
    return epochPath(epoch) + "/position";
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
    auto code = keeper.tryMulti(ops, responses);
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

    auto responses = keeper.multi({
        checkIdentity(id_path, stat.czxid, stat.version),
        makeCreateRequest(root + "/creating/create-", "", zkutil::CreateMode::EphemeralSequential)});
    auto fence = std::move(dynamic_cast<Coordination::CreateResponse &>(*responses.back()).path_created);
    const auto number = suffix(zkutil::zooKeeperNodeName(fence), "create-");
    /// The sequential number distinguishes cloned random generators. The
    /// random value distinguishes equal numbers after a Keeper restore.
    SipHash hash;
    hash.update(parseUUID({reinterpret_cast<const UInt8 *>(root_id.data()), root_id.size()}).toUnderType());
    hash.update(number);
    hash.update(random.toUnderType());
    return Creation(getSipHash128AsHexString(hash), std::move(fence), root_id);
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
    auto code = keeper.tryMulti(ops, responses);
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
    persistent(ops, tablePath() + "/format", serializeRecord(Format{}));
    persistent(ops, metadataPath(), *create.metadata);
    persistent(ops, columnsPath(), *create.columns);
    for (const auto * dir : {"parts", "log", "block_numbers", "jobs", "attempts", "deduplication_hashes", "members", "epochs", "detached", "retired"})
        persistent(ops, joinZooKeeperPath(tablePath(), dir));
    persistent(ops, mutationsPath(), serializeRecord(Mutations{}));
    persistent(ops, tablePath() + "/cleaning", serializeRecord(Cleaning{}));
    persistent(ops, tablePath() + "/closed_epochs", serializeRecord(ClosedEpochs{}));
    closeFreshAuthor(ops, tablePath(), create);
    persistent(ops, tablePath() + "/recovery", serializeRecord(Recovery{}));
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
        joinZooKeeperPath(root, dropping ? "dropped_tables" : "tables", incarnation), root + "/id", path + "/format"};
    /// These nodes may already be gone during a drop. The marker, registry
    /// and format are preserved until the final transaction.
    if (!dropping)
    {
        paths.emplace_back(path + "/recovery");
        if (result)
        {
            paths.emplace_back(path + "/metadata");
            paths.emplace_back(path + "/columns");
            if (!replica.empty())
                paths.emplace_back(joinZooKeeperPath(path, "members", replica));
        }
    }

    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (reads[i].error == Error::ZNONODE)
        {
            /// A disappearing marker invalidates the earlier directory listing.
            /// With the marker still there, all but the member are mandatory.
            if (i == 0)
                throw Coordination::Exception::fromPath(Error::ZNONODE, paths.front());
            if (i == 7)
                continue;
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", paths[i]);
        }
        if (reads[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
    }
    auto stored = parseRecord<TableMarker>(reads[0].data);
    auto location = parseRecord<RegistryEntry>(reads[1].data);
    auto root_id = parseRecord<RootID>(reads[2].data);
    parseRecord<Format>(reads[3].data);
    if (stored.incarnation != incarnation || stored.root != root || stored.root_id != root_id.root_id
        || location.incarnation != incarnation || location.table_path != path || location.root_id != stored.root_id
        || location.shards != stored.shards)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Inconsistent SharedMergeTree identities at {}", path);

    if (!dropping)
    {
        parseRecord<Recovery>(reads[4].data);
        if (result)
        {
            result->metadata = std::move(reads[5].data);
            result->metadata_version = reads[5].stat.version;
            result->columns = std::move(reads[6].data);
            if (!replica.empty() && reads[7].error == Error::ZOK)
                result->member = parseRecord<Replica>(reads[7].data);
        }
    }

    /// Carry original bytes, including optional fields, across the last replica's drop.
    return {std::move(stored), std::move(location), std::move(reads[0].data), std::move(reads[1].data),
            reads[0].stat.czxid, reads[3].stat.version};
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
    zkutil::ZooKeeper & keeper, const String & table_path, const String & configured_root, const String & replica)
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
        result.table = std::make_unique<SharedMergeTreeKeeper>(std::move(table.identity), std::move(table.location));
        if (result.member)
        {
            auto state = readEpoch(keeper, *result.table, replica, &*result.member);
            result.member_open = state.open;
            result.member_active = state.active;
            result.member_cversion = state.cversion;
        }
        return result;
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CORRUPTED_DATA && e.code() != ErrorCodes::METADATA_MISMATCH
            && e.code() != ErrorCodes::UNKNOWN_FORMAT_VERSION && e.code() != ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE)
            throw;
        OpenResult damaged;
        damaged.state = OpenState::Damaged;
        damaged.error = std::current_exception();
        return damaged;
    }
}

SharedMergeTreeKeeper::JoinedEpoch SharedMergeTreeKeeper::join(
    zkutil::ZooKeeper & keeper, const Replica & owner, const Epoch & record, JoinMode mode, const LogEntry * close_previous,
    std::optional<Int32> inactive_cversion) const
{
    auto ops = prepareJoin(keeper, owner, record, mode, close_previous, inactive_cversion);
    Responses responses;
    auto code = keeper.tryMulti(ops, responses);
    if ((code == Error::ZNOTEMPTY || code == Error::ZBADVERSION) && mode == JoinMode::TakeOverInactive)
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} reconnected during takeover", record.replica);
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

Coordination::RequestPtr SharedMergeTreeKeeper::checkEpoch(const JoinedEpoch & joined) const
{
    return checkIdentity(epochPath(joined.epoch), joined.epoch_czxid);
}

Requests SharedMergeTreeKeeper::prepareJoin(
    zkutil::ZooKeeper & keeper, const Replica & owner, const Epoch & record, JoinMode mode, const LogEntry * close_previous,
    std::optional<Int32> inactive_cversion) const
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
    if (mode == JoinMode::Attach && !own_name)
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "This table no longer owns replica {}", record.replica);
    if (mode == JoinMode::Create && previous && !own_name)
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} belongs to another table or server", record.replica);
    if (mode == JoinMode::TakeOverInactive && inactive_cversion && previous
        && (!close_previous || close_previous->closed != previous->epoch))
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
            if (state.active && mode == JoinMode::TakeOverInactive)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} is active on another table or server", record.replica);
            if (mode == JoinMode::TakeOverInactive)
            {
                if (!inactive_cversion || *inactive_cversion == -1)
                    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "No confirmed inactivity for replica {}", record.replica);
                ops.emplace_back(checkIdentity(epochPath(previous->epoch), state.czxid, -1, *inactive_cversion));
            }
            if (!close_previous)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Open epoch {} must be closed when taking over {}", previous->epoch, name);
            if (close_previous->epoch != owner.epoch)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a close entry by the joining epoch {}", owner.epoch);
            closeEpoch(ops, tablePath(), previous->epoch, state.czxid, *close_previous, state.active);
        }

        auto updated = owner;
        updated.extensions = std::move(previous->extensions);
        ops.emplace_back(makeSetRequest(name, serializeRecord(updated), stat.version));
    }
    else
        persistent(ops, name, serializeRecord(owner));

    persistent(ops, path, serializeRecord(record));
    ops.emplace_back(makeCreateRequest(path + "/active", serializeRecord(Active{record.server, {}}), zkutil::CreateMode::Ephemeral));
    persistent(ops, path + "/position", serializeRecord(Position{}));
    return ops;
}

SharedMergeTreeKeeper::DropResult SharedMergeTreeKeeper::dropReplica(
    zkutil::ZooKeeper & keeper, const String & replica, const Replica & owner, const LogEntry & close, DropAuthor author,
    std::optional<Int32> inactive_cversion) const
{
    if (owner.epoch.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing epoch of the leaving replica {}", replica);
    auto result = leave(keeper, replica, owner.epoch, close, &owner, nullptr, author, inactive_cversion);
    switch (result.status)
    {
        case RemoveResult::NotFound: return DropResult::NotOwner;
        case RemoveResult::Retry: return DropResult::Retry;
        case RemoveResult::Removed: return result.dropping ? DropResult::Dropping : DropResult::Left;
        case RemoveResult::Active: return DropResult::Active;
    }
}

SharedMergeTreeKeeper::RemoveResult SharedMergeTreeKeeper::removeMember(
    zkutil::ZooKeeper & keeper, const String & replica, const String & expected_epoch, const LogEntry & close, const JoinedEpoch * author) const
{
    if (expected_epoch.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing expected epoch of replica {}", replica);
    return leave(keeper, replica, expected_epoch, close, nullptr, author).status;
}

SharedMergeTreeKeeper::LeaveResult SharedMergeTreeKeeper::leave(
    zkutil::ZooKeeper & keeper, const String & replica, const String & expected_epoch, const LogEntry & close,
    const Replica * owner, const JoinedEpoch * author, DropAuthor drop_author, std::optional<Int32> inactive_cversion) const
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
    /// If the owner connects after this read, its node makes the removal of the epoch fail.
    if (!is_own_epoch && state.active)
        return {RemoveResult::Active};

    Requests ops;
    if (author)
        ops.emplace_back(checkEpoch(*author));
    ops.emplace_back(table.checkMarker(markerPath()));
    ops.emplace_back(makeCheckRequest(tablePath() + "/format", table.format_version));
    ops.emplace_back(checkIdentity(name, stat.czxid, stat.version));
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
        if (owner && !is_own_epoch)
        {
            if (!inactive_cversion || *inactive_cversion == -1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "No confirmed inactivity for replica {}", replica);
            ops.emplace_back(checkIdentity(epochPath(current.epoch), state.czxid, -1, *inactive_cversion));
        }
        closeEpoch(ops, tablePath(), current.epoch, state.czxid, close, is_own_epoch && state.active);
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
    auto code = keeper.tryMulti(ops, responses);
    if (last && code == Error::ZNOTEMPTY)
    {
        /// Names and epochs are created and removed together. So if there is still only this name, an epoch without a name is
        /// damage, and another attempt would fail in the same way.
        auto lists = keeper.getChildren(Strings{members, tablePath() + "/epochs"});
        if (lists[0].stat.czxid == membership.czxid && lists[0].stat.cversion == membership.cversion)
            for (const auto & epoch : lists[1].names)
                if (epoch != current.epoch)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Cannot drop the SharedMergeTree table at {}, because the epoch {} belongs to no replica", tablePath(), epoch);
    }
    if ((code == Error::ZNOTEMPTY || code == Error::ZBADVERSION || code == Error::ZNONODE)
        && (!author || zkutil::getFailedOpIndex(code, responses) != 0))
        return {RemoveResult::Retry};
    zkutil::KeeperMultiException::check(code, ops, responses);
    return {RemoveResult::Removed, last};
}

Int64 SharedMergeTreeKeeper::partitionBase(ZooKeeperWithFaultInjection & client, const JoinedEpoch & joined, const String & partition) const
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
    client.multi({
        checkEpoch(joined),
        makeCreateRequest(path, serializeRecord(BlockNumbers{}), zkutil::CreateMode::Persistent, true),
        makeCreateRequest(jobsPath(partition), "", zkutil::CreateMode::Persistent, true)});
    auto base = parseRecord<BlockNumbers>(client.get(path)).base;
    std::lock_guard lock(bases_mutex);
    return bases.emplace(partition, base).first->second;
}

SharedMergeTreeKeeper::Insert::Insert(
    std::shared_ptr<ZooKeeperWithFaultInjection> client_, const SharedMergeTreeKeeper & table, const JoinedEpoch & joined_, String partition_)
    : client(std::move(client_))
    , joined(joined_)
    , marker(table.markerPath())
    , incarnation(table.marker.incarnation)
    , shards(table.marker.shards)
    , epoch_path(table.epochPath(joined.epoch))
    , partition(std::move(partition_))
{
}

std::unique_ptr<SharedMergeTreeKeeper::Insert> SharedMergeTreeKeeper::allocateInsert(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition) const
{
    SharedMergeTreeBlockNumbers numbers(partition, partitionBase(*client, joined, partition));
    std::unique_ptr<Insert> insert(new Insert(client, *this, joined, partition));
    Requests ops{
        checkEpoch(joined),
        makeCreateRequest(blockNumbersPath(partition) + "/block-",
                          serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart), zkutil::CreateMode::EphemeralSequential)};
    Responses responses;
    responses.reserve(ops.size());
    auto code = client->tryMulti(ops, responses);
    zkutil::KeeperMultiException::check(code, ops, responses);
    /// Adopt the fence before parsing the suffix or doing anything else that can throw.
    insert->fence.swap(dynamic_cast<Coordination::CreateResponse &>(*responses.back()).path_created);
    insert->block = numbers.fromNodeName(zkutil::zooKeeperNodeName(insert->fence));
    if (insert->block == (1LL << 30))
        LOG_WARNING(getLogger("SharedMergeTreeKeeper"), "Half the block numbers for partition {} in {} are used", partition, tablePath());
    return insert;
}

SharedMergeTreeKeeper::Insert::~Insert() noexcept
{
    if ((state != State::Allocated && state != State::Rejected) || fence.empty() || client->expired())
        return;
    try
    {
        /// A block path can recur in the next incarnation.
        Requests ops{checkIdentity(marker, joined.marker_czxid), makeRemoveRequest(fence, -1)};
        Responses responses;
        auto code = client->tryMulti(ops, responses);
        if (code != Error::ZNONODE && code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }
    catch (...)
    {
        tryLogCurrentException("SharedMergeTreeKeeper", "Cannot release an unused block fence");
    }
}

Int64 SharedMergeTreeKeeper::Insert::commit(const LogEntry & entry, Int64 applied)
{
    if (state != State::Allocated || applied < -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid SharedMergeTree insert state or floor");
    if (entry.type != "insert" || entry.epoch != joined.epoch || entry.added.size() != 1 || !entry.tokens.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an insert without deduplication for {}", epoch_path);
    const auto & part = entry.added.front().part;
    /// With `optimize_on_insert`, `MergeTreeDataWriter` can merge the block
    /// into a level-one part before it receives its block number.
    auto info = MergeTreePartInfo::fromPartName(part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    if (info.getPartitionId() != partition || info.min_block != block || info.max_block != block || info.level > 1 || info.mutation
        || !part.deps.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} does not match the insert fence {}", part.name, fence);
    auto data = serializeRecord(entry);
    part.checkOwnKeys(incarnation, shards);

    auto table = zkutil::parentZooKeeperPath(marker);
    Requests ops{
        checkIdentity(epoch_path, joined.epoch_czxid),
        makeRemoveRequest(fence, -1),
        makeCheckRequest(table + "/metadata", part.metadata_version)};
    persistent(ops, joinZooKeeperPath(table, "parts", part.name), serializeRecord(part));
    appendLog(ops, table, data);
    id = entry.id;
    floor = applied;
    Responses responses;
    state = State::Unknown;
    try
    {
        auto code = client->tryMulti(ops, responses);
        if (code != Error::ZOK)
        {
            /// `tryMulti` returns only definite user errors. The multi rolled back,
            /// so the unused fence still belongs to this handle until destruction.
            state = State::Rejected;
            zkutil::KeeperMultiException::check(code, ops, responses);
        }
        const auto & created = dynamic_cast<const Coordination::CreateResponse &>(*responses.back());
        auto sequence = parseLogName(zkutil::zooKeeperNodeName(created.path_created));
        state = State::Committed;
        return sequence;
    }
    catch (...)
    {
        if (state != State::Unknown)
            throw;
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Unknown status of SharedMergeTree insert {}: {}", id, getCurrentExceptionMessage(false));
    }
}

std::optional<Int64> SharedMergeTreeKeeper::Insert::resolve(zkutil::ZooKeeper & live_session)
{
    if (state != State::Unknown)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "An unresolved SharedMergeTree insert is required");

    Requests ops{checkIdentity(marker, joined.marker_czxid), makeRemoveRequest(fence, -1)};
    Responses responses;
    auto code = live_session.tryMulti(ops, responses);
    if (code == Error::ZOK)
    {
        state = State::Absent;
        return {};
    }
    if (code == Error::ZBADVERSION)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Reused table path while resolving insert {}", id);
    if (code != Error::ZNONODE)
        zkutil::KeeperMultiException::check(code, ops, responses);
    if (zkutil::getFailedOpIndex(code, responses) != 1)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Lost table incarnation while resolving insert {}", id);

    /// The fence cannot reappear. Take a finite head after sync, and look for the
    /// immutable id even if the part has since been merged or removed.
    const auto log = zkutil::parentZooKeeperPath(marker) + "/log";
    live_session.sync(log);
    Strings children;
    if (live_session.tryGetChildren(log, children) == Error::ZNONODE)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Lost log while resolving insert {}", id);
    VectorWithMemoryTracking<Int64> sequences;
    for (const auto & name : children)
        sequences.push_back(parseLogName(name));
    std::ranges::sort(sequences);
    bool gap = sequences.empty() || sequences.back() < floor;
    Int64 previous = floor;
    for (Int64 sequence : sequences)
    {
        if (sequence <= floor)
            continue;
        gap |= sequence != previous + 1;
        previous = sequence;
        String bytes;
        if (!live_session.tryGet(fmt::format("{}/log-{:010}", log, sequence), bytes))
        {
            gap = true;
            continue;
        }
        if (parseRecord<LogEntry>(bytes).id == id)
        {
            state = State::Committed;
            return sequence;
        }
    }

    if (gap || live_session.tryMulti(
            {checkIdentity(marker, joined.marker_czxid), checkIdentity(epoch_path, joined.epoch_czxid)}, responses) != Error::ZOK)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Incomplete log or closed epoch while resolving insert {}", id);

    state = State::Absent;
    return {};
}

}
