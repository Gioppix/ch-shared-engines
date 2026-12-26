#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Common/Exception.h>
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
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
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
    if (name.empty() || name == "." || name == ".." || name.find_first_of("/\0", 0, 2) != std::string_view::npos)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid SharedMergeTree node name");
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

void appendLog(Requests & ops, const String & table, const String & data)
{
    ops.emplace_back(makeCreateRequest(joinZooKeeperPath(table, "log/log-"), data, zkutil::CreateMode::PersistentSequential));
}

Coordination::RequestPtr checkIdentity(const String & path, const Coordination::Stat & stat)
{
    return makeCheckRequest(path, -1, false, Coordination::Stat{
        .czxid = stat.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = stat.version, .cversion = -1,
        .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1});
}

void closeEpoch(Requests & ops, const String & table, const String & epoch, const LogEntry & close, bool remove_active)
{
    if (close.type != "close epoch" || close.closed != epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a log entry closing epoch {}", epoch);

    const auto path = joinZooKeeperPath(table, "epochs", epoch);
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
    if (marker.incarnation != registry.incarnation || marker.root_id != registry.root_id || marker.shards != registry.shards)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "SharedMergeTree marker and registry disagree for {}", registry.table_path);
}

String SharedMergeTreeKeeper::markerPath() const { return joinZooKeeperPath(tablePath(), "table-" + marker.incarnation); }
String SharedMergeTreeKeeper::partsPath() const { return joinZooKeeperPath(tablePath(), "parts"); }
String SharedMergeTreeKeeper::mutationsPath() const { return joinZooKeeperPath(tablePath(), "mutations"); }

String SharedMergeTreeKeeper::replicaPath(const String & name) const
{
    checkComponent(name);
    return joinZooKeeperPath(tablePath(), "replicas", name);
}

String SharedMergeTreeKeeper::epochPath(const String & epoch) const
{
    checkComponent(epoch);
    return joinZooKeeperPath(tablePath(), "epochs", epoch);
}

String SharedMergeTreeKeeper::positionPath(const String & epoch) const
{
    return epochPath(epoch) + "/position";
}

String SharedMergeTreeKeeper::logPath(Int64 sequence) const
{
    if (sequence < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Negative log sequence {}", sequence);
    return fmt::format("{}/log/log-{:010}", tablePath(), sequence);
}

Int64 SharedMergeTreeKeeper::parseLogName(std::string_view name)
{
    return suffix(name, "log-");
}

RootID SharedMergeTreeKeeper::initializeRoot(zkutil::ZooKeeper & keeper, const String & root, const String & candidate_id)
{
    checkFeatures(keeper);
    RootID candidate{candidate_id, {}};
    const auto path = joinZooKeeperPath(root, "id");
    Requests ops;
    persistent(ops, root);
    persistent(ops, path, serializeRecord(candidate));
    for (const auto * dir : {"tables", "dropped", "refs"})
        persistent(ops, joinZooKeeperPath(root, dir));

    keeper.createAncestors(root);
    Responses responses;
    auto code = keeper.tryMulti(ops, responses);
    if (code == Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == 0)
        return parseRecord<RootID>(keeper.get(path));
    zkutil::KeeperMultiException::check(code, ops, responses);
    return candidate;
}

void SharedMergeTreeKeeper::createTable(zkutil::ZooKeeper & keeper, const LogEntry & create) const
{
    checkFeatures(keeper);
    if (parseRecord<RootID>(keeper.get(marker.root + "/id")).root_id != marker.root_id)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "Wrong SharedMergeTree root id for {}", tablePath());
    if (create.type != "create" || create.metadata_version != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a create entry at metadata version zero");
    auto data = serializeRecord(create);
    Requests ops;
    persistent(ops, tablePath());
    persistent(ops, markerPath(), serializeRecord(marker));
    persistent(ops, tablePath() + "/format", serializeRecord(Format{}));
    persistent(ops, tablePath() + "/metadata", *create.metadata);
    persistent(ops, tablePath() + "/columns", *create.columns);
    for (const auto * dir : {"parts", "log", "block_numbers", "jobs", "attempts", "deduplication_hashes", "replicas", "epochs", "detached", "retired"})
        persistent(ops, joinZooKeeperPath(tablePath(), dir));
    persistent(ops, mutationsPath(), serializeRecord(Mutations{}));
    persistent(ops, tablePath() + "/cleaning", serializeRecord(Cleaning{}));
    persistent(ops, tablePath() + "/closed_epochs", serializeRecord(ClosedEpochs{}));
    persistent(ops, tablePath() + "/recovery", serializeRecord(Recovery{}));
    persistent(ops, joinZooKeeperPath(marker.root, "tables", marker.incarnation), serializeRecord(registry));
    appendLog(ops, tablePath(), data);
    keeper.createAncestors(tablePath());
    keeper.multi(ops);
}

void SharedMergeTreeKeeper::join(zkutil::ZooKeeper & keeper, const Replica & owner, const Epoch & record, const LogEntry * close_previous) const
{
    checkFeatures(keeper);
    if (owner.server != record.server)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The replica and epoch name different servers");

    Coordination::Stat format_stat;
    parseRecord<Format>(keeper.get(tablePath() + "/format", &format_stat));
    parseRecord<Recovery>(keeper.get(tablePath() + "/recovery"));
    const auto path = epochPath(owner.epoch);
    const auto name = replicaPath(record.replica);
    auto value = serializeRecord(owner);
    Requests ops;
    ops.emplace_back(makeCheckRequest(markerPath(), -1));
    ops.emplace_back(makeCheckRequest(tablePath() + "/format", format_stat.version));
    ops.emplace_back(makeSetRequest(tablePath() + "/epochs", "", -1));

    String data;
    Coordination::Stat stat;
    if (keeper.tryGet(name, data, &stat))
    {
        auto previous = parseRecord<Replica>(data);
        ops.emplace_back(checkIdentity(name, stat));
        if (previous.epoch == owner.epoch)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot reuse epoch {}", owner.epoch);

        auto old_path = epochPath(previous.epoch);
        if (keeper.exists(old_path))
        {
            bool active = keeper.exists(old_path + "/active");
            if (active && !sameOwner(previous, owner))
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Replica {} is active on another table or server", record.replica);
            if (!close_previous)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "Open epoch {} must be closed when taking over {}", previous.epoch, name);
            closeEpoch(ops, tablePath(), previous.epoch, *close_previous, active);
        }
        else
            ops.emplace_back(makeCheckRequest(old_path, -1, true));

        ops.emplace_back(makeSetRequest(name, value, stat.version));
    }
    else
        persistent(ops, name, value);

    persistent(ops, path, serializeRecord(record));
    ops.emplace_back(makeCreateRequest(path + "/active", serializeRecord(Active{record.server, {}}), zkutil::CreateMode::Ephemeral));
    persistent(ops, path + "/position", serializeRecord(Position{}));
    keeper.multi(ops);
}

SharedMergeTreeKeeper::DropResult SharedMergeTreeKeeper::dropReplica(
    zkutil::ZooKeeper & keeper, const String & replica, const Replica & owner, const LogEntry & close) const
{
    const auto name = replicaPath(replica);
    const auto replicas = tablePath() + "/replicas";
    keeper.sync(tablePath());
    if (!keeper.exists(markerPath()))
        return DropResult::NotOwner;

    Coordination::Stat membership;
    auto names = keeper.getChildren(replicas, &membership);
    if (!std::ranges::contains(names, replica))
        return DropResult::NotOwner;

    Coordination::Stat stat;
    String data;
    if (!keeper.tryGet(name, data, &stat))
        return DropResult::NotOwner;
    const auto current = parseRecord<Replica>(data);
    if (owner.epoch.empty() ? !sameOwner(current, owner) : current.epoch != owner.epoch)
        return DropResult::NotOwner;

    Requests ops;
    ops.emplace_back(makeCheckRequest(markerPath(), -1));
    const bool last = names.size() == 1;
    if (!last)
    {
        /// If two replicas leave concurrently, one has to reread the children and
        /// discover that it is now last. The last replica removes the parent itself.
        ops.emplace_back(makeCheckRequest(replicas, -1, false, Coordination::Stat{
            .czxid = -1, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = membership.cversion,
            .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1}));
    }

    auto path = epochPath(current.epoch);
    if (keeper.exists(path))
        closeEpoch(ops, tablePath(), current.epoch, close, keeper.exists(path + "/active"));
    else
    {
        ops.emplace_back(makeCheckRequest(path, -1, true));
        ops.emplace_back(checkIdentity(name, stat));
    }
    ops.emplace_back(makeRemoveRequest(name, -1));
    if (last)
    {
        ops.emplace_back(makeRemoveRequest(replicas, -1));
        ops.emplace_back(makeRemoveRequest(tablePath() + "/epochs", -1));
        ops.emplace_back(makeRemoveRequest(markerPath(), -1));
        persistent(ops, tablePath() + "/dropping-" + marker.incarnation, serializeRecord(marker));
        ops.emplace_back(makeRemoveRequest(joinZooKeeperPath(marker.root, "tables", marker.incarnation), -1));
        persistent(ops, joinZooKeeperPath(marker.root, "dropped", marker.incarnation), serializeRecord(registry));
    }

    Responses responses;
    auto code = keeper.tryMulti(ops, responses);
    if (code == Error::ZNOTEMPTY || code == Error::ZBADVERSION || code == Error::ZNONODE)
        return DropResult::Retry;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return last ? DropResult::Dropping : DropResult::Left;
}

Int64 SharedMergeTreeKeeper::partitionBase(ZooKeeperWithFaultInjection & client, const String & epoch_path, const String & partition) const
{
    {
        std::lock_guard lock(bases_mutex);
        if (auto it = bases.find(partition); it != bases.end())
            return it->second;
    }

    /// The base is immutable for this incarnation. Read it in a session that has
    /// already seen the epoch, so a stale read cannot seed the cache after a drop.
    auto path = joinZooKeeperPath(tablePath(), "block_numbers", partition);
    client.multi({
        makeCheckRequest(epoch_path, -1),
        makeCreateRequest(path, serializeRecord(BlockNumbers{}), zkutil::CreateMode::Persistent, true)});
    auto base = parseRecord<BlockNumbers>(client.get(path)).base;
    std::lock_guard lock(bases_mutex);
    return bases.emplace(partition, base).first->second;
}

SharedMergeTreeKeeper::Insert::Insert(
    std::shared_ptr<ZooKeeperWithFaultInjection> client_, String marker_, String epoch_path_, String partition_)
    : client(std::move(client_)), marker(std::move(marker_)), epoch_path(std::move(epoch_path_)), partition(std::move(partition_))
{
}

std::unique_ptr<SharedMergeTreeKeeper::Insert> SharedMergeTreeKeeper::allocateInsert(
    std::shared_ptr<ZooKeeperWithFaultInjection> client, const String & epoch, const String & partition) const
{
    checkComponent(partition);
    const auto path = epochPath(epoch);
    SharedMergeTreeBlockNumbers numbers(partition, partitionBase(*client, path, partition));
    std::unique_ptr<Insert> insert(new Insert(client, markerPath(), path, partition));
    Requests ops{
        makeCheckRequest(path, -1),
        makeCreateRequest(joinZooKeeperPath(tablePath(), "block_numbers", partition, "block-"),
                          serializeCommittingBlockOpToString(CommittingBlock::Op::NewPart), zkutil::CreateMode::EphemeralSequential)};
    Responses responses;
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
        Requests ops{makeCheckRequest(marker, -1), makeRemoveRequest(fence, -1)};
        Responses responses;
        auto code = client->tryMulti(ops, responses);
        if (code != Error::ZNONODE)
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
    auto data = serializeRecord(entry);
    if (entry.type != "insert" || entry.epoch != zkutil::zooKeeperNodeName(epoch_path) || !entry.tokens.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an insert without deduplication for {}", epoch_path);
    const auto & part = entry.added.front().part;
    if (part.name != MergeTreePartInfo(partition, block, block, 0).getPartNameV1() || !part.deps.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Part {} does not match the insert fence {}", part.name, fence);

    auto table = zkutil::parentZooKeeperPath(marker);
    Requests ops{
        makeCheckRequest(epoch_path, -1),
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

    Requests ops{makeCheckRequest(marker, -1), makeRemoveRequest(fence, -1)};
    Responses responses;
    auto code = live_session.tryMulti(ops, responses);
    if (code == Error::ZOK)
    {
        state = State::Absent;
        return {};
    }
    if (code != Error::ZNONODE)
        zkutil::KeeperMultiException::check(code, ops, responses);
    if (zkutil::getFailedOpIndex(code, responses) != 1)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Lost table incarnation while resolving insert {}", id);

    /// The fence cannot reappear. Take a finite head after sync, and look for the
    /// immutable id even if the part has since been merged or removed.
    const auto log = zkutil::parentZooKeeperPath(marker) + "/log";
    live_session.sync(log);
    VectorWithMemoryTracking<Int64> sequences;
    for (const auto & name : live_session.getChildren(log))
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

    if (gap || live_session.tryMulti({makeCheckRequest(marker, -1), makeCheckRequest(epoch_path, -1)}, responses) != Error::ZOK)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT, "Incomplete log or closed epoch while resolving insert {}", id);

    state = State::Absent;
    return {};
}

}
