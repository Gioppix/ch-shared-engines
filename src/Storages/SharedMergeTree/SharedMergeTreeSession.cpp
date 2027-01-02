#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/UUID.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/StorageID.h>
#include <Storages/DropPostponedException.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/RecoveryIndex.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/CurrentMetrics.h>
#include <Common/DateLUT.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/LocalDateTime.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/thread_local_rng.h>
#include <base/sleep.h>

#include <algorithm>
#include <random>

#include <sys/stat.h>
#include <unistd.h>


namespace CurrentMetrics
{
    extern const Metric ReadonlyReplica;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_STAT;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int KEEPER_EXCEPTION;
    extern const int LOGICAL_ERROR;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_WAS_NOT_DROPPED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_create_table_leaves_recovery_starting[];
    extern const char smt_create_table_pause_before_request[];
    extern const char smt_create_table_throw_after_join[];
    extern const char smt_create_table_throw_before_recovery_is_on[];
    extern const char smt_create_table_throw_before_recovery_starts[];
    extern const char smt_create_table_pause_before_recovery_check[];
    extern const char smt_create_table_pause_before_recovery_starts[];
    extern const char smt_drop_replica_pause_before_removal[];
    extern const char smt_disconnect_like_crash[];
    extern const char smt_epoch_status_fail[];
    extern const char smt_explain_missing_object_fail[];
    extern const char smt_join_lose_reply[];
    extern const char smt_join_out_of_memory[];
    extern const char smt_join_throw_before_request[];
    extern const char smt_session_pause[];
    extern const char smt_session_pause_before_joined[];
    extern const char smt_drop_table_throw_before_cleanup[];
}

using namespace SharedMergeTree;
using Coordination::Error;

namespace
{

/// How often the task looks at the session, in case a watch was lost. A closed epoch, the end of the session and `T/replaced` wake it up at
/// once. With many tables, most of the requests of an idle server come from this.
constexpr size_t check_period_ms = 300'000;
/// How often it looks whether another process still uses the epoch of this replica.
constexpr size_t check_owner_period_ms = 60'000;
constexpr size_t min_retry_ms = 100;
/// How often a statement that waits for the task looks whether it was cancelled.
constexpr size_t check_cancelled_period_ms = 100;
constexpr size_t max_retry_ms = 10'000;
/// Closing the epoch only saves time for the next process, so it must not hold up the shutdown of a server.
constexpr size_t max_close_ms = 3'000;
/// Much longer than the object storage needs for the last entries of the log.
constexpr UInt64 max_wait_of_drop_ms = 30'000;
/// After a join that was in vain. Each one costs a read of all parts and holds back the log again.
constexpr UInt64 min_pause_before_join_ms = 10'000;
constexpr UInt64 max_pause_before_join_ms = 600'000;
/// After an exception that is not known to go away by itself. If the attempt has failed after its epoch was created, it leaves a closed
/// epoch and an entry in the log. So the pause has the same end after any exception then, but begins with `min_retry_ms`.
constexpr UInt64 min_pause_after_error_ms = 5'000;
constexpr UInt64 max_pause_after_error_ms = 900'000;

constexpr auto no_uuid_message
    = "A SharedMergeTree table needs a UUID, which a table has only in a database with the engine Atomic or Replicated";

String randomID()
{
    return getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType());
}

/// The state after the entry that creates the table, and before anybody has joined it.
TableState makeFirstState(
    const String & incarnation, const SharedMergeTreeSession::Definition & definition, VectorWithMemoryTracking<String> features,
    const Recovery & recovery, const LogEntry & create)
{
    TableState nothing;
    nothing.incarnation = incarnation;
    nothing.features = std::move(features);
    nothing.generation = recovery.generation;
    nothing.definition = definition.create_query;
    StateFold fold(std::move(nothing), definition.token_window);
    fold.apply(recovery.position, create);
    return std::move(fold).finish().state;
}

String makeFirstStateName(const Recovery & recovery)
{
    return StateName{.is_first = true, .generation = recovery.generation, .position = recovery.position, .id = randomID()}.toString();
}

/// The nodes at a path that has no table. A table there would be dropped together with everything below the path.
String describeForeignPath(zkutil::ZooKeeper & keeper, const String & path)
{
    constexpr size_t max_names = 10;

    auto message = fmt::format("The path {} in Keeper is used by something that is not a SharedMergeTree table", path);
    Strings children;
    if (keeper.tryGetChildren(path, children) != Error::ZOK)
        return message;
    if (children.empty())
        return message + ": the node is ephemeral or contains data";

    std::ranges::sort(children);
    const size_t count = children.size();
    children.resize(std::min(count, max_names));

    Strings leftovers;
    for (const auto & name : children)
    {
        Coordination::Stat stat;
        if (keeper.exists(path + "/" + name, &stat) && !stat.ephemeralOwner && !stat.dataLength && !stat.numChildren)
            leftovers.push_back(name);
    }

    message += fmt::format(". It has {} children: '{}'{}", count, fmt::join(children, "', '"), count > max_names ? " and others" : "");
    if (!leftovers.empty())
        message += fmt::format(
            ". Of these, '{}' are empty and can be left over from the path of a dropped table. If nobody uses them, "
            "remove them one by one, not recursively", fmt::join(leftovers, "', '"));
    return message;
}

bool belongsTo(const Replica & member, const SharedMergeTreeSession::Identity & identity)
{
    return member.server == identity.server && member.table_uuid == identity.table_uuid;
}

String describeOtherMember(const SharedMergeTreeSession::Identity & identity, const Replica & member)
{
    return fmt::format(
        "The name {} in the table at {} belongs to another table (server {}, table UUID {}). If that one is gone, remove the name with "
        "SYSTEM DROP REPLICA on another server that has this table, or with FROM ZKPATH on a server that does not have it, and then use "
        "SYSTEM RESTORE REPLICA here. If it is not, all rows are there, and a new table with the same path and "
        "another replica name has them, too",
        identity.replica, identity.table_path, member.server, member.table_uuid);
}

LogEntry makeCloseEntry(const String & replica, const String & author, UInt64 fence, const String & closed)
{
    LogEntry entry;
    entry.type = "close epoch";
    entry.epoch = author;
    entry.id = AttemptID{author, 'f', fence}.toString();
    entry.replica = replica;
    entry.created = time(nullptr);
    entry.closed = closed;
    return entry;
}

/// Somebody else has changed the table at the same time. The pause keeps several of them from disturbing each other for long.
void pauseBeforeRetry(size_t retries, const LoggerPtr & log, const String & what)
{
    if (retries && retries % 10 == 0)
        LOG_WARNING(log, "Cannot remove {} after {} attempts, because the table changes at the same time. Will try again", what, retries);

    const UInt64 max_pause_ms = std::min<UInt64>(1000, 10ULL << std::min<size_t>(retries, 7));
    sleepForMilliseconds(std::uniform_int_distribution<UInt64>(1, max_pause_ms)(thread_local_rng));
}

/// For statements, which look again at least once in a second to notice that they were cancelled.
void waitForChange(zkutil::ZooKeeper & keeper, const String & path, UInt64 max_wait_ms)
{
    auto event = std::make_shared<Poco::Event>();
    keeper.exists(path, nullptr, event);
    event->tryWait(std::min<UInt64>(1000, max_wait_ms));
}

}

std::optional<String> SharedMergeTreeSession::getDataDirectoryID(const String & path)
{
    constexpr auto boot_id_path = "/proc/sys/kernel/random/boot_id";
    if (0 != ::access(boot_id_path, R_OK))
        return {};

    String boot_id;
    ReadBufferFromFile in(boot_id_path);
    readString(boot_id, in);
    if (boot_id.empty())
        return {};

    struct stat directory;
    if (0 != ::stat(path.c_str(), &directory))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_STAT, path, "Cannot stat the data directory {}", path);

    SipHash hash;
    hash.update(boot_id);
    hash.update(static_cast<UInt64>(directory.st_dev));
    hash.update(static_cast<UInt64>(directory.st_ino));
    return getSipHash128AsHexString(hash);
}

SharedMergeTreeSession::SharedMergeTreeSession(
    ContextPtr context_, const StorageID & table_id, Identity identity_, Callbacks callbacks_)
    : context(std::move(context_))
    , identity(std::move(identity_))
    , callbacks(std::move(callbacks_))
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreeSession)"))
    , has_uuid(table_id.hasUUID())
    , readonly_reason(has_uuid ? "The replica has not joined yet" : no_uuid_message)
    , readonly_ends_by_itself(has_uuid)
    , readonly_start_time(time(nullptr))
    , readonly_metric(CurrentMetrics::ReadonlyReplica)
{
    task = context->getSharedMergeTreeSchedulePool()->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreeSession)", [this] { run(); });
    task->deactivate();
}

SharedMergeTreeSession::~SharedMergeTreeSession()
{
    stop();
    /// Only if the table was never shut down, because its `CREATE` has failed. Then no query has seen it.
    disconnect(/*close_epoch=*/ true);
}

zkutil::ZooKeeperPtr SharedMergeTreeSession::getKeeper() const
{
    return context->getDefaultOrAuxiliaryZooKeeper(identity.zookeeper_name);
}

SharedMergeTreeSession::OpenResult SharedMergeTreeSession::open(zkutil::ZooKeeper & keeper) const
{
    return SharedMergeTreeKeeper::tryOpen(keeper, identity.table_path, identity.root, identity.replica);
}

std::exception_ptr SharedMergeTreeSession::explainMissingObject(const String & part_name, const std::optional<Protector> & protector)
{
    using EpochStatus = SharedMergeTreeKeeper::EpochStatus;

    fiu_do_on(FailPoints::smt_explain_missing_object_fail,
        { throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while a missing object is explained"); });
    const auto error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
    auto describe_closed = [&](const String & reason)
    {
        /// The watch can be late.
        schedule();
        return std::make_exception_ptr(Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Cannot read the part {}, because {}. So other replicas do not keep its objects any more. "
            "The query can be repeated: {}", part_name, reason, error));
    };
    if (!protector)
        return describe_closed("the replica has joined the table again since the query began");

    const auto & epoch = protector->epoch.epoch;
    auto status = EpochStatus::Open;
    try
    {
        auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::explainMissingObject");
        fiu_do_on(FailPoints::smt_epoch_status_fail,
            { throw zkutil::KeeperException::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Injected failure"); });
        status = protector->table->getEpochStatus(*getKeeper(), protector->epoch);
    }
    catch (const Exception & e)
    {
        return std::make_exception_ptr(Exception(ErrorCodes::KEEPER_EXCEPTION,
            "Cannot read the part {}. It is not known whether an object was deleted because the epoch {} of this replica was closed, "
            "or whether data is lost, because Keeper cannot be asked ({}): {}", part_name, epoch, e.message(), error));
    }

    switch (status)
    {
        case EpochStatus::Open:
        {
            std::optional<String> reason;
            try
            {
                reason = callbacks.find_foreign_deletion(Joined{getKeeper(), protector->table, protector->epoch, /*attempts=*/ {}});
            }
            catch (...) // Ok: the message has the reason
            {
                return std::make_exception_ptr(Exception(ErrorCodes::ABORTED,
                    "An object of the part {} is missing. It is not known whether data is lost, or whether the table was recovered in another "
                    "Keeper and the object was deleted there ({}): {}", part_name, getCurrentExceptionMessage(/*with_stacktrace=*/ false), error));
            }
            if (reason)
                return std::make_exception_ptr(Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "An object of the part {} is missing, and somebody outside of this Keeper was allowed to delete it. {}: {}",
                    part_name, *reason, error));
            return std::make_exception_ptr(Exception(ErrorCodes::CORRUPTED_DATA,
                "An object of the part {} is missing, although the epoch {} of this replica is open, so nobody was allowed to delete it. "
                "Data is lost: {}", part_name, epoch, error));
        }
        case EpochStatus::Closed:
            return describe_closed(fmt::format("the epoch {} of the replica was closed", epoch));
        case EpochStatus::Lost:
            return describe_closed(fmt::format("Keeper has lost the epoch {} of the replica", epoch));
        case EpochStatus::OtherTable:
            return describe_closed("the table was dropped");
    }
}

AttemptID SharedMergeTreeSession::makeFence(const Joined & current)
{
    AttemptID id;
    id.epoch = current.epoch.epoch;
    id.kind = 'f';
    id.counter = next_fence.fetch_add(1);
    return id;
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeSession::tryGetJoined() const
{
    std::lock_guard lock(mutex);
    return joined;
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeSession::getJoined() const
{
    std::lock_guard lock(mutex);
    if (!joined)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode (path in Keeper: {}, replica: {}): {}",
            identity.table_path, identity.replica, readonly_reason);
    return joined;
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeSession::tryGetJoinedForInsert() const
{
    {
        std::lock_guard lock(mutex);
        if (joined)
            return joined;
        if (readonly_ends_by_itself && !stopped)
            return {};
    }
    return getJoined();
}

String SharedMergeTreeSession::getReadonlyReason() const
{
    std::lock_guard lock(mutex);
    return joined ? String{} : readonly_reason;
}

time_t SharedMergeTreeSession::getReadonlyStartTime() const
{
    std::lock_guard lock(mutex);
    return joined ? 0 : readonly_start_time;
}

void SharedMergeTreeSession::setJoined(JoinedPtr joined_)
{
    FailPointInjection::pauseFailPoint(FailPoints::smt_session_pause_before_joined);
    {
        std::lock_guard lock(mutex);
        readonly_metric.reset();
        joined = std::move(joined_);
        readonly_reason.clear();
    }
    callbacks.wake();
}

void SharedMergeTreeSession::setReadonly(const String & reason, bool can_read, bool ends_by_itself)
{
    {
        std::lock_guard lock(mutex);
        if (joined)
        {
            readonly_metric.emplace(CurrentMetrics::ReadonlyReplica);
            readonly_start_time = time(nullptr);
            joined.reset();
        }
        readonly_reason = reason;
        readonly_ends_by_itself = ends_by_itself;
    }
    callbacks.deactivate(can_read);
}

LogEntry SharedMergeTreeSession::closeEntry(const String & author, UInt64 fence, const String & closed) const
{
    return makeCloseEntry(identity.replica, author, fence, closed);
}

void SharedMergeTreeSession::create(const Definition & definition, const ZooKeeperRetriesInfo & retries_info)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::create");
    auto check_cancelled = [&]
    {
        if (retries_info.query_status)
            retries_info.query_status->checkTimeLimit();
    };

    if (!has_uuid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, no_uuid_message);

    /// Each attempt starts with a look at the path, so it does not matter whether the last one had an effect.
    CreationProgress progress{
        .unfinished = {}, .created = {}, .confirmed = {},
        .removals{getIOThreadPool().get(), ThreadName::REMOTE_FS_WRITE_THREAD_POOL}};
    /// Otherwise the ones that have not begun would be cancelled.
    SCOPE_EXIT({ progress.removals.waitForAllToFinish(); });
    ZooKeeperRetriesControl retries("SharedMergeTreeSession::create", log, retries_info);
    try
    {
        retries.retryLoop([&] { createOrJoin(definition, progress, check_cancelled, /*can_be_stopped=*/ retries_info.query_status != nullptr); });
    }
    catch (...)
    {
        try
        {
            if (progress.unfinished)
                resolve(*getKeeper(), definition, progress);
        }
        catch (...)
        {
            /// The reservation is ephemeral, so the creation is also prevented by the end of the session.
            tryLogCurrentException(log, "Cannot withdraw the creation of the table");
        }
        throw;
    }
}

void SharedMergeTreeSession::resolve(zkutil::ZooKeeper & keeper, const Definition & definition, CreationProgress & progress) const
{
    auto & unfinished = progress.unfinished;
    bool created = false;
    if (unfinished->table)
        created = unfinished->table->resolveCreate(keeper, unfinished->creation);
    else
        unfinished->creation.cancel(keeper);
    LOG_INFO(log, "The interrupted creation of the table {} at {} {}",
        unfinished->creation.incarnation(), identity.table_path, created ? "had succeeded" : "had no effect");
    if (created)
        progress.created = unfinished->creation.incarnation();

    /// Only a refusal, or a request that was never sent, allows to delete the objects. Otherwise the table can have existed,
    /// even if Keeper does not show it: a Keeper that was restored from an older snapshot has lost it, and its recovery
    /// needs the objects.
    if (!unfinished->objects.empty() && unfinished->creation.wasRefused())
        progress.removals.enqueueAndKeepTrack(
            [remove = definition.remove_objects, incarnation = unfinished->creation.incarnation(), names = unfinished->objects]
            {
                remove(incarnation, names);
            });
    unfinished.reset();
}

void SharedMergeTreeSession::createOrJoin(
    const Definition & definition, CreationProgress & progress, const std::function<void()> & check_cancelled, bool can_be_stopped)
{
    auto keeper = getKeeper();

    while (true)
    {
        check_cancelled();
        if (progress.unfinished)
            resolve(*keeper, definition, progress);

        auto opened = open(*keeper);
        switch (opened.state)
        {
            case SharedMergeTreeKeeper::OpenState::Missing:
            case SharedMergeTreeKeeper::OpenState::Empty:
            {
                /// An empty node can have been created after the loss of Keeper. See "CREATE TABLE over lost data" in RECOVERY.md.
                const std::function look = [&]
                {
                    return readRecoveryIndex(
                        identity.table_path, callbacks.get_recovery_index(identity.table_path), callbacks.get_recovery_objects, check_cancelled);
                };
                if (const auto first = createTable(keeper, definition, progress, look).current; !first.empty())
                {
                    /// A concurrent CREATE can have finished and written its index entry since our first look. Join that table as usual.
                    const auto state = open(*keeper).state;
                    if (state != SharedMergeTreeKeeper::OpenState::Missing && state != SharedMergeTreeKeeper::OpenState::Empty)
                        continue;
                    /// Of the tables that this Keeper knew at the first look, all have an `end` now. A table that only the second look
                    /// finds can have been created after the path was free, so start again.
                    const auto second = look().current;
                    const auto lost = std::ranges::find_if(first, [&](const auto & table) { return second.contains(table.first); });
                    if (lost == first.end())
                        continue;
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "Cannot create a table at {}, because the object storage still has the data of the table {} with this path, and "
                        "Keeper does not know it. Check the Keeper configuration. If Keeper was lost, use `SYSTEM RESTORE REPLICA`, after "
                        "`ATTACH TABLE` with the statement in `system.shared_merge_tree_recoverable` if no server has the definition any more. "
                        "A new table needs another path",
                        identity.table_path, lost->first);
                }
                continue;
            }
            case SharedMergeTreeKeeper::OpenState::Dropping:
                LOG_INFO(log, "Finishing the drop of the table {} at {} first", opened.table->getMarker().incarnation, identity.table_path);
                try
                {
                    if (const auto reason = callbacks.finish_recovery(keeper, opened, check_cancelled))
                        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                            "The previous table {} {}, so its nodes stay here", opened.table->getMarker().incarnation, *reason);
                    opened.table->finishDrop(*keeper, check_cancelled);
                }
                catch (Exception & e)
                {
                    e.addMessage("while finishing the drop of the previous table {} at {}", opened.table->getMarker().incarnation, identity.table_path);
                    throw;
                }
                continue;
            case SharedMergeTreeKeeper::OpenState::Table:
                break;
            case SharedMergeTreeKeeper::OpenState::Recovery:
            {
                /// The rest of an attempt that has lost belongs to nobody, and nobody else may know about it.
                const auto reservation = SharedMergeTreeKeeper::readReservation(*keeper, identity.table_path, identity.root);
                if (reservation && !reservation->is_abandoned)
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The table {} is being recovered at {}. If that was interrupted, SYSTEM RESTORE REPLICA goes on with it, on any server that "
                        "has the table. `system.shared_merge_tree_recoverable` has the query that attaches it",
                        reservation->record.source, identity.table_path);
                if (reservation)
                    SharedMergeTreeKeeper::finishAbandoning(*keeper, identity.table_path, *reservation, check_cancelled);
                continue;
            }
            case SharedMergeTreeKeeper::OpenState::Foreign:
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", describeForeignPath(*keeper, identity.table_path));
            case SharedMergeTreeKeeper::OpenState::Damaged:
                std::rethrow_exception(opened.error);
        }

        const bool is_foreign = opened.member && !belongsTo(*opened.member, identity);
        if (is_foreign && opened.member->server == identity.server)
        {
            const UUID uuid_of_member{unhexUInt<UInt128>(opened.member->table_uuid.data())};
            /// This server still has the other table: its `DROP` waits, or it is detached. The new one would get all its rows, and the other one
            /// would be without a name after `UNDROP TABLE` or `ATTACH TABLE`. The catalog keeps the UUID until the data of a table is removed.
            /// This comes before the comparison of the structure, which would not say that the old table is still there.
            if (DatabaseCatalog::instance().hasUUIDMapping(uuid_of_member))
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                    "Replica {} of the table at {} already exists. It belongs to the table with the UUID {}, which this server still has. If that one "
                    "was dropped, wait until it is gone from `system.dropped_tables`, or use UNDROP TABLE and then DROP TABLE ... SYNC. If it is "
                    "detached, use ATTACH TABLE first. Or create the new table with another path",
                    identity.replica, identity.table_path, uuid_of_member);
        }

        /// The rows of another statement and those of this one would be in one table, and if this one repeats the other, they would be there
        /// twice. The other one can still be at work, so this does not depend on whether the table is empty. The error is not
        /// `TABLE_ALREADY_EXISTS`, because with `IF NOT EXISTS` the statement would end without an error and without a table.
        if (definition.must_be_new && opened.table->getMarker().incarnation != progress.created)
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                "The table at {} already exists, so this statement cannot fill it: its rows would be added to those of the statement that has "
                "created the table. To add them, create the replica with a plain CREATE TABLE and then use INSERT INTO ... SELECT. If the table "
                "is left from a statement that has failed, wait until the server of that statement has removed it. If that server was killed, "
                "use DROP TABLE ... SYNC there for the table whose name begins with `_tmp_replace_`. An inner table of a TimeSeries "
                "table can be left, too. No server removes it, so drop it in the same way, but only after its statement has ended, and only if no "
                "table, also no detached one, has the UUID in its name: otherwise its rows are still needed. Only if no server has the table any more, "
                "remove it with a plain CREATE TABLE and DROP TABLE ... SYNC. Or create the new table with another path",
                identity.table_path);

        /// In this session, Keeper cannot start with an older copy of its data. And nobody has known the table before the request was sent, so nobody
        /// can have begun to recover it before that. If somebody has moved the position since, it is compared like any other table.
        /// Only once: if the join is refused, for example because the table was replaced in another Keeper, the comparison has to find out why.
        const auto incarnation = opened.table->getMarker().incarnation;
        const auto confirmed = std::exchange(progress.confirmed, std::nullopt);
        const bool is_new = confirmed && confirmed->keeper == keeper && progress.created == incarnation
            && opened.recovery_version == 0 && opened.recovery.state != "starting";
        std::optional<ComparisonStart> start;
        if (is_new)
            start.emplace(ComparisonStart{
                .recovery = opened.recovery, .recovery_version = opened.recovery_version, .look_ns = confirmed->begin_ns, .objects = {}});
        else if (opened.recovery.state == "on")
        {
            const UInt64 now_ns = clock_gettime_ns();
            start.emplace(ComparisonStart{
                .recovery = opened.recovery, .recovery_version = opened.recovery_version, .look_ns = now_ns,
                .objects = callbacks.get_recovery_objects(incarnation).readAhead({
                    {.name = "table", .is_expected = true},
                    {.name = getGenerationEndName(opened.recovery.generation), .is_expected = false},
                    {.name = getGenerationStartName(opened.recovery.generation), .is_expected = true}})});
        }
        callbacks.check_table(opened, StructureCheck::Equal, start ? &*start : nullptr);
        if (opened.recovery.state == "starting")
        {
            /// Also if somebody else has created the table, whose server can be gone. What counts is what the next look finds.
            startRecovery(*keeper, definition, opened, /*is_own=*/ opened.table->getMarker().incarnation == progress.created);
            continue;
        }
        FailPointInjection::pauseFailPoint(FailPoints::smt_create_table_pause_before_recovery_check);
        /// A new replica of a table that goes on in another Keeper would only be a mistake.
        if (const auto problem = callbacks.check_recovery(*keeper, *opened.table, opened.marker_czxid, start ? &*start : nullptr))
        {
            /// Another server can have dropped the table since it was opened.
            if (const auto now = open(*keeper); now.state != opened.state || now.marker_czxid != opened.marker_czxid)
                continue;
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Cannot create a replica of the table at {}. {}", identity.table_path, problem->reason);
        }
        rememberFirstLook(opened);

        auto mode = JoinMode::Create;
        std::optional<SharedMergeTreeKeeper::Observation> observation;
        if (opened.member)
        {
            if (is_foreign && opened.member_active)
                throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                    "Replica {} of the table at {} already exists and is active. It belongs to the server {}. "
                    "If that server is gone, repeat the query after its session in Keeper has expired",
                    identity.replica, identity.table_path, opened.member->server);

            const auto ownership = findOwner(*keeper, opened);
            switch (ownership.owner)
            {
                case Owner::This:
                    if (opened.member_open)
                        mode = JoinMode::ReplaceOwn;
                    break;
                case Owner::Nobody:
                    if (is_foreign)
                        mode = JoinMode::TakeOverInactive;
                    observation = ownership.observation;
                    break;
                case Owner::Other:
                    if (is_foreign)
                        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                            "Replica {} of the table at {} already exists, and its owner has shown up again", identity.replica, identity.table_path);
                    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "{}",
                        describeOtherOwner(*keeper, *opened.table, opened.member->epoch));
                case Owner::Unknown:
                    waitForChange(*keeper, opened.table->activePath(opened.member->epoch), ownership.wait_ms);
                    continue;
            }
        }

        /// Together with the join, and for a further replica also with its delta. Nothing is committed before this function returns.
        ThreadPoolCallbackRunnerLocal<void> index_writer(getIOThreadPool().get(), ThreadName::REMOTE_FS_WRITE_THREAD_POOL);
        if (opened.table->hasRecovery())
            index_writer.enqueueAndKeepTrack([write = callbacks.write_index_entry, incarnation] { write(incarnation); });
        try
        {
            const auto pause_ms = join(keeper, std::move(opened), mode, observation);
            if (!pause_ms)
            {
                /// If Keeper starts with a copy from before this join, only the object storage can show that. So the statement does not succeed
                /// before it can, and before Keeper has answered once more in the session of the join. In another session, the table is
                /// compared again.
                /// Without a query, as in a new replica of a `Replicated` database, no client gets an answer, and nobody could end the wait, not
                /// even the server when it stops. Then the server writes the join by itself as soon as the table is in use.
                if (can_be_stopped)
                    callbacks.wait_for_recovery([&]
                    {
                        check_cancelled();
                        if (keeper->expired())
                            throw Coordination::Exception(Error::ZSESSIONEXPIRED);
                        /// The table does not become readonly because of it before it is in use. Not with the code of such a table: for the statement,
                        /// that would mean that it can begin again.
                        if (callbacks.has_recovery_problem())
                            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                                "The table at {} was recovered in another Keeper, or this one has lost a part of it", identity.table_path);
                    });
                index_writer.waitForAllToFinishAndRethrowFirstError();
                return;
            }
            sleepForMilliseconds(std::min<UInt64>(1000, *pause_ms));
        }
        catch (const Coordination::Exception & e)
        {
            /// Something has changed since the path was read. Look again.
            if (Coordination::isHardwareError(e.code))
                throw;
            LOG_DEBUG(log, "Cannot join, will look at the table again: {}", e.displayText());
        }
    }
}

RecoveryIndex SharedMergeTreeSession::createTable(
    const zkutil::ZooKeeperPtr & keeper, const Definition & definition, CreationProgress & progress,
    const std::function<RecoveryIndex()> & read_index) const
{
    auto & unfinished = progress.unfinished;
    progress.confirmed.reset();
    const auto root_id = SharedMergeTreeKeeper::initializeRoot(*keeper, identity.root, randomID()).root_id;
    /// The session belongs to the whole server, so the reservation would stay as long as the server runs. From now on an
    /// exception leaves it to `resolve`.
    unfinished.emplace(SharedMergeTreeKeeper::reserveIncarnation(*keeper, identity.root, root_id));

    TableMarker marker;
    marker.incarnation = unfinished->creation.incarnation();
    marker.root = identity.root;
    marker.root_id = root_id;
    marker.shards = definition.shards;
    marker.database_entry = definition.database_entry;

    auto registry = definition.location;
    registry.table_path = identity.table_path;
    registry.incarnation = marker.incarnation;
    registry.root_id = marker.root_id;
    registry.shards = marker.shards;

    /// Throws if the path is not allowed.
    unfinished->table = std::make_unique<SharedMergeTreeKeeper>(marker, registry, definition.has_recovery);
    const auto & table = *unfinished->table;

    /// The author of this entry never joins. The multi records its epoch as closed.
    LogEntry entry;
    entry.type = "create";
    entry.epoch = table.newEpoch(*keeper);
    entry.id = AttemptID{entry.epoch, 'f', 0}.toString();
    entry.replica = identity.replica;
    entry.created = time(nullptr);
    entry.metadata = definition.metadata;
    entry.columns = definition.columns;
    entry.metadata_version = 0;

    TableObject object;
    object.incarnation = marker.incarnation;
    object.table_path = identity.table_path;
    object.root = marker.root;
    object.root_id = marker.root_id;
    object.shards = marker.shards;
    object.created = entry.created;

    bool has_first_state = definition.has_recovery;
    /// As an older version, which writes the first state only after the table exists.
    fiu_do_on(FailPoints::smt_create_table_leaves_recovery_starting, { has_first_state = false; });
    const auto recovery = SharedMergeTreeKeeper::makeFirstRecovery(entry, has_first_state);
    const auto first_name = makeFirstStateName(recovery);
    const auto start_name = getGenerationStartName(recovery.generation);

    if (definition.has_recovery)
        definition.check_recovery_is_possible(marker.incarnation);
    /// In this order they are deleted if the storage does not delete them at once. `start-1` must not be left alone: a table that was cleaned
    /// without a decision about its end leaves the same.
    if (has_first_state)
        unfinished->objects = {start_name, first_name};
    unfinished->objects.emplace_back("table");

    /// Nobody else knows the incarnation yet, so the order of these requests does not matter. But all of them have to be confirmed before the table
    /// exists: whoever finds it relies on the objects. `start-1` of a table that has existed is never deleted. Whoever cleans up dropped tables relies
    /// on that: `T/format` is gone by then, and only a table that has nothing but the object `table` is one without recovery.
    const auto start = std::make_shared<GenerationStart>();
    RecoveryIndex index;
    {
        ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::REMOTE_FS_WRITE_THREAD_POOL);
        runner.enqueueAndKeepTrack([write = definition.write_table_object, object] { write(object); });
        if (has_first_state)
        {
            const auto objects = callbacks.get_recovery_objects(marker.incarnation);
            const auto first_state = makeFirstState(
                marker.incarnation, definition, SharedMergeTreeKeeper::makeFirstFormat(/*has_recovery=*/ true).features, recovery, entry);
            runner.enqueueAndKeepTrack([objects, first_name, first_state] { objects.write(first_name, first_state); });
            runner.enqueueAndKeepTrack([objects, first_name, start_name, start]
            {
                *start = objects.writeOnce(start_name, GenerationStart{first_name, {}});
            });
        }
        /// In this thread, because it waits for other requests in the same pool.
        index = read_index();
        runner.waitForAllToFinishAndRethrowFirstError();
    }
    if (has_first_state && start->first != first_name)
    {
        unfinished->objects.clear();
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {} of the new table {} at {} names {}, but this statement has written {}",
            start_name, marker.incarnation, identity.table_path, start->first, first_name);
    }
    if (!index.current.empty())
        return index;
    FailPointInjection::pauseFailPoint(FailPoints::smt_create_table_pause_before_request);

    /// An incarnation is sent to Keeper only once. The next attempt takes a new one.
    LOG_DEBUG(log, "Creating the table {} at {}", marker.incarnation, identity.table_path);
    const UInt64 begin_ns = clock_gettime_ns();
    try
    {
        table.createTable(*keeper, entry, unfinished->creation, has_first_state);
    }
    catch (const Coordination::Exception & e)
    {
        if (!Coordination::isUserError(e.code))
            throw;
        LOG_DEBUG(log, "The path {} has changed while the table was created, will look again: {}", identity.table_path, e.displayText());
        return index;
    }
    progress.created = marker.incarnation;
    progress.confirmed = ConfirmedCreation{.keeper = keeper, .begin_ns = begin_ns};
    unfinished.reset();
    return index;
}

void SharedMergeTreeSession::startRecovery(
    zkutil::ZooKeeper & keeper, const Definition & definition, const OpenResult & opened, bool is_own) const
{
    const auto & table = *opened.table;
    const auto & recovery = opened.recovery;
    const auto objects = callbacks.get_recovery_objects(table.getMarker().incarnation);
    const auto start_name = getGenerationStartName(recovery.generation);

    /// If this statement has created the table, somebody else can only have been faster a moment ago, and then `writeOnce` returns that state.
    auto start = is_own ? std::nullopt : objects.tryRead<GenerationStart>(start_name, /*is_expected=*/ true);
    if (!start)
    {
        const auto path = table.logPath(recovery.position);
        String data;
        String format;
        /// Entries are removed only after recovery was turned on, so somebody else was faster.
        if (!keeper.tryGet(path, data) || !keeper.tryGet(table.tablePath() + "/format", format))
            return;
        const auto entry = parseRecord<LogEntry>(data);
        if (entry.id != *recovery.id)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} has the id {}, but the recovery of the table starts with {}",
                path, entry.id, *recovery.id);

        const auto beginning = makeFirstStateName(recovery);
        /// Only a replica can add a feature, and nobody joins before recovery is on.
        objects.write(beginning, makeFirstState(
            table.getMarker().incarnation, definition, parseRecord<SharedMergeTree::Format>(format).features, recovery, entry));

        fiu_do_on(FailPoints::smt_create_table_throw_before_recovery_starts,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before the first state of the table counts");
        });
        FailPointInjection::pauseFailPoint(FailPoints::smt_create_table_pause_before_recovery_starts);
        /// It can return the state of somebody else. Before the table is joined, `check_recovery` reads the state that counts.
        start = objects.writeOnce(start_name, GenerationStart{beginning, {}});
    }
    if (const auto first = StateName::parse(start->first); first.generation != recovery.generation || first.position != recovery.position)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {} of the table at {} names {}, but the recovery of the table starts at the position {}",
            start_name, identity.table_path, start->first, recovery.position);

    fiu_do_on(FailPoints::smt_create_table_throw_before_recovery_is_on,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before recovery is turned on");
    });
    /// The object storage can have more than this state, if Keeper has started with an older copy of its data. The position in Keeper stays where it
    /// is, so `check_recovery` finds the entries that this Keeper does not have, and nobody joins.
    table.setRecoveryOn(keeper, opened);
    LOG_DEBUG(log, "The recovery of the table {} at {} starts with {}", table.getMarker().incarnation, identity.table_path, start->first);
}

void SharedMergeTreeSession::rememberFirstLook(const OpenResult & opened)
{
    if (!std::exchange(has_looked, true) && opened.member && belongsTo(*opened.member, identity))
        found_epoch = opened.member->epoch;
}

SharedMergeTreeSession::Ownership SharedMergeTreeSession::findOwner(const zkutil::ZooKeeper & keeper, const OpenResult & opened)
{
    const auto & epoch = opened.member->epoch;
    if (belongsTo(*opened.member, identity))
    {
        if (own_epochs.contains(epoch))
            return {Owner::This};
        /// Not only for the epoch of the first look: a request of the process that was killed can still arrive after it.
        if (opened.member_open && identity.data_directory && identity.data_directory == opened.member_data_directory)
            return {Owner::Nobody};
        if (epoch != found_epoch)
            return {Owner::Other};
    }
    if (observed && observed->epoch != epoch)
    {
        observed.reset();
        return {Owner::Other};
    }
    if (!opened.member_open)
        return {Owner::Nobody};

    const auto session_id = keeper.getClientID();
    const auto own_timeout_ms = keeper.getNegotiatedSessionTimeoutMS();
    const auto owner_timeout_ms = opened.member_session_timeout_ms;
    if (!observed || observed->session_id != session_id)
    {
        LOG_INFO(log, "Will see whether anybody uses the epoch {} of the replica {}. It is {}connected",
            epoch, identity.replica, opened.member_active ? "" : "not ");
        observed.emplace(epoch, session_id);
    }

    if (opened.member_active)
    {
        /// It can also be the last session of a process that has ended. That one expires and never comes back.
        const auto timeout_ms = std::max(own_timeout_ms, owner_timeout_ms);
        const auto elapsed_ms = observed->watch.elapsedMilliseconds();
        if (!observed->versions && !observed->is_alive && elapsed_ms < timeout_ms)
            return {Owner::Unknown, timeout_ms - elapsed_ms};
        observed->versions.reset();
        observed->is_alive = true;
        return {Owner::Other};
    }

    if (!observed->versions)
    {
        observed->versions = opened.observation;
        observed->watch.restart();
    }
    else if (observed->versions != opened.observation)
    {
        observed->versions.reset();
        observed->is_alive = true;
        return {Owner::Other};
    }

    const auto timeout_ms = SharedMergeTreeKeeper::observationTimeoutMs(own_timeout_ms, owner_timeout_ms);
    const auto elapsed_ms = observed->watch.elapsedMilliseconds();
    if (elapsed_ms < timeout_ms)
        return {Owner::Unknown, timeout_ms - elapsed_ms};
    return {Owner::Nobody, 0, observed->versions};
}

std::optional<UInt64> SharedMergeTreeSession::join(
    const zkutil::ZooKeeperPtr & keeper, OpenResult opened, JoinMode mode,
    const std::optional<SharedMergeTreeKeeper::Observation> & observation, bool can_write)
{
    /// Without an epoch nothing can be committed, so nothing is acknowledged that a recovery could not find. This is enough because
    /// `on` never changes. If recovery can be turned on or off for a table that exists, replicas have joined already when the state is
    /// `starting`, and then each commit has to check the state too.
    if (opened.recovery.state == "starting")
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The table at {} has the replica {}, although its recovery was never turned on", identity.table_path, identity.replica);

    const auto backoff = SharedMergeTreeKeeperBackoff::get(*keeper);
    auto request = backoff->tryStart();
    if (const auto pause_ms = request.remainingPauseMs())
        return pause_ms;

    std::shared_ptr<const SharedMergeTreeKeeper> table = std::move(opened.table);

    const auto epoch = table->newEpoch(*keeper);

    const Replica owner{epoch, identity.server, identity.table_uuid, callbacks.get_database_replica(), {}};
    Epoch record;
    record.replica = identity.replica;
    record.server = identity.server;
    record.host = identity.host;
    for (const auto feature : SharedMergeTree::Format::known_features)
        record.supported_features.emplace_back(feature);
    record.created = time(nullptr);
    record.session_timeout_ms = keeper->getNegotiatedSessionTimeoutMS();
    record.data_directory = identity.data_directory;

    std::optional<LogEntry> close;
    if (opened.member && opened.member_open)
        close = closeEntry(epoch, 0, opened.member->epoch);

    /// Before the request is sent, because its reply can be lost.
    own_epochs.insert(epoch);

    fiu_do_on(FailPoints::smt_join_throw_before_request,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before the request to join is sent");
    });

    /// Otherwise the name would look connected as long as the session of this server lives, and nobody could take it.
    /// The request can have succeeded although `table->join` throws, so this begins before the call. It ends only when this
    /// object has the epoch.
    bool success = false;
    std::optional<SharedMergeTreeKeeper::JoinedEpoch> confirmed;
    SCOPE_EXIT_MEMORY_SAFE({
        if (!success && confirmed)
            removeLivenessNode(*keeper, *table, *confirmed);
        else if (!success)
            removeUnconfirmedLivenessNode(*keeper, *table, epoch, record);
    });

    auto result = std::make_shared<Joined>();
    result->keeper = keeper;
    result->attempts = std::make_shared<SharedMergeTreeAttempts>();
    request.run([&]
    {
        fiu_do_on(FailPoints::smt_join_out_of_memory,
        {
            throw Coordination::Exception(Error::ZOUTOFMEMORY);
        });
        const auto created = table->join(*keeper, owner, record, mode, close ? &*close : nullptr, observation);
        fiu_do_on(FailPoints::smt_join_lose_reply,
        {
            throw Coordination::Exception(Error::ZCONNECTIONLOSS);
        });
        confirmed = created;
        return true;
    });
    result->epoch = *confirmed;
    result->table = table;

    /// From now on this process has to show that it is alive, also if loading the parts fails.
    held = result;
    is_held_checked = true;
    is_held_loaded = false;
    sign_period_ms = SharedMergeTreeKeeper::signPeriodMs(record.session_timeout_ms);
    since_last_sign.emplace();

    /// The node lives as long as the epoch. A new session does not find the watch, but it always joins again.
    if (!keeper->existsWatch(table->epochPath(epoch), nullptr, task->getWatchCallback()))
        throw Coordination::Exception::fromPath(Error::ZNONODE, table->epochPath(epoch));
    /// Here and not in the task, because `CREATE` joins without it.
    if (can_write && watchReplaced(*result))
        task->schedule();

    /// The position exists from now on, so a replica of an idle table does not hold back the cleaning of the log.
    Position position;
    position.writes = 1;
    position.applied = callbacks.load(*result);
    try
    {
        keeper->multi({
            table->checkEpoch(result->epoch),
            zkutil::makeSetRequest(table->positionPath(epoch), serializeRecord(position), 0)});
    }
    catch (const Coordination::Exception & e)
    {
        backoff->reportIfRefused(e.code);
        throw;
    }

    fiu_do_on(FailPoints::smt_create_table_throw_after_join,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the epoch of the replica was created");
    });

    callbacks.activate(result);
    is_held_loaded = true;
    last_joined_epoch = result->epoch;
    last_recoverable_incarnation.reset();
    if (result->table->hasRecovery())
        last_recoverable_incarnation = result->table->getMarker().incarnation;
    /// The name never goes back to an earlier epoch.
    UnorderedSetWithMemoryTracking<String> only_this_epoch{epoch};
    own_epochs.swap(only_this_epoch);
    found_epoch.clear();
    observed.reset();
    if (can_write)
        setJoined(std::move(result));
    success = true;
    LOG_INFO(log, "Replica {} has joined the table at {} with the epoch {}", identity.replica, identity.table_path, epoch);
    return {};
}

String SharedMergeTreeSession::describeOtherOwner(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch) const
{
    String data;
    String host = "unknown";
    if (keeper.tryGet(table.epochPath(epoch), data))
        host = parseRecord<Epoch>(data).host;

    if (epoch == found_epoch)
        return fmt::format(
            "The replica {} of the table at {} is in use by another process with the same server UUID and table UUID, on the host {}. "
            "A copy of a server needs its own server UUID. This replica takes the name only after that process has ended",
            identity.replica, identity.table_path, host);
    return fmt::format(
        "The name {} in the table at {} was taken by another process with the same server UUID and table UUID, on the host {}. "
        "A copy of a server needs its own server UUID. This replica does not take the name back, "
        "because the two would close each other's epoch forever. To take it, restart this server or attach the table again",
        identity.replica, identity.table_path, host);
}

SharedMergeTreeSession::Obstacle SharedMergeTreeSession::describePause(UInt64 pause_ms)
{
    return {
        .reason = "Keeper has refused a request for lack of memory, so all tables wait for a while before they send the next one",
        .retry_ms = pause_ms,
        .can_read = true,
        .ends_by_itself = true};
}

String SharedMergeTreeSession::describeLostWrites(const String & evidence)
{
    return fmt::format(
        "Keeper has lost writes that it had confirmed, for example because it was restored from an older snapshot. {}. "
        "Inserts that were acknowledged can be missing. Their objects still exist. The replica goes on by itself if Keeper gets its data "
        "back. To detach and attach the table, or to drop it, accepts the loss, and then these objects can be deleted, so save the data first", evidence);
}

std::optional<String> SharedMergeTreeSession::findLostWrites(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table) const
{
    using EpochStatus = SharedMergeTreeKeeper::EpochStatus;

    if (!last_joined_epoch)
        return {};
    const auto status = table.getEpochStatus(keeper, *last_joined_epoch);
    if (status == EpochStatus::OtherTable)
        return {};
    /// Nobody looks for lost writes here before it is known that this epoch is gone, and an epoch is never created again.
    if (status == EpochStatus::Open)
        return describeLostWrites(fmt::format("The last epoch {} of this replica was closed, and now it is open again", last_joined_epoch->epoch));
    /// The epoch can have been closed after Keeper was restored, so the proof alone does not say that nothing is missing.
    if (const auto entries = callbacks.find_lost_entries(keeper, table))
        return describeLostWrites(*entries);
    if (status == EpochStatus::Lost)
        return describeLostWrites(fmt::format("It does not know the last epoch {} of this replica any more", last_joined_epoch->epoch));
    return {};
}

bool SharedMergeTreeSession::isActiveInSession(zkutil::ZooKeeper & keeper) const
{
    Coordination::Stat stat;
    return keeper.exists(held->table->activePath(held->epoch.epoch), &stat) && stat.ephemeralOwner == keeper.getClientID();
}

std::optional<SharedMergeTreeSession::Obstacle> SharedMergeTreeSession::reconnect(const zkutil::ZooKeeperPtr & keeper, bool is_active)
{
    using ReconnectResult = SharedMergeTreeKeeper::ReconnectResult;

    auto result = ReconnectResult::Active;
    if (!is_active)
    {
        auto request = SharedMergeTreeKeeperBackoff::get(*keeper)->tryStart();
        if (const auto pause_ms = request.remainingPauseMs())
            return describePause(pause_ms);

        request.run([&]
        {
            fiu_do_on(FailPoints::smt_join_out_of_memory,
            {
                throw Coordination::Exception(Error::ZOUTOFMEMORY);
            });
            result = held->table->reconnect(*keeper, held->epoch);
            return result == ReconnectResult::Active;
        });
    }

    switch (result)
    {
        case ReconnectResult::Closed:
            setReadonly("The epoch of the replica was closed", /*can_read=*/ false, /*ends_by_itself=*/ true);
            forgetHeld();
            return {};
        case ReconnectResult::Retry:
            return Obstacle{
                .reason = fmt::format("The epoch {} has changed while the replica was connecting to Keeper again", held->epoch.epoch),
                .retry_ms = min_retry_ms,
                .can_read = true,
                .ends_by_itself = true};
        case ReconnectResult::Active:
            break;
    }

    /// `active` belongs to this session now, so `disconnect` has to use it too.
    const auto current = std::make_shared<const Joined>(keeper, held->table, held->epoch, held->attempts);
    held = current;
    is_held_checked = false;
    const auto epoch_path = current->table->epochPath(current->epoch.epoch);
    if (!keeper->existsWatch(epoch_path, nullptr, task->getWatchCallback()))
        throw Coordination::Exception::fromPath(Error::ZNONODE, epoch_path);
    /// If it is there already, the check below finds it.
    watchReplaced(*current);

    /// Before the updater goes on: it asks Keeper about the commits whose outcome is unknown, and deletes the objects of those that
    /// Keeper does not have. If Keeper has lost entries, the state in the object storage can contain such a commit.
    if (auto obstacle = findRecoveryProblem(*keeper, *current->table, current->epoch.marker_czxid))
        return obstacle;
    if (const auto problem = callbacks.resume(current))
        return Obstacle{.reason = describeLostWrites(*problem), .can_read = true};
    is_held_checked = true;
    setJoined(current);
    LOG_INFO(log, "Replica {} goes on with the epoch {} in a new session", identity.replica, current->epoch.epoch);
    return {};
}

bool SharedMergeTreeSession::isOtherTable(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table) const
{
    return last_joined_epoch && table.getEpochStatus(keeper, *last_joined_epoch) == SharedMergeTreeKeeper::EpochStatus::OtherTable;
}

String SharedMergeTreeSession::describeOtherTable() const
{
    if (last_recoverable_incarnation)
    {
        const auto end = callbacks.get_recovery_objects(*last_recoverable_incarnation).tryRead<IncarnationEnd>(incarnation_end_name);
        if (end && end->successor)
            return fmt::format(
                "The table {} at {} was lost and recovered as {}, but this server still has the state of the lost one. Restart the server, or use "
                "DETACH TABLE and ATTACH TABLE. Then SYSTEM RESTORE REPLICA joins the recovered table",
                *last_recoverable_incarnation, identity.table_path, *end->successor);
    }
    return fmt::format(
        "The table at {} was dropped, and another one was created at the same path. It does not have the rows of this one, so this replica does not join",
        identity.table_path);
}

SharedMergeTreeSession::RestoreMethod SharedMergeTreeSession::chooseRestoreMethod(zkutil::ZooKeeper & keeper, const OpenResult & opened) const
{
    switch (opened.state)
    {
        case SharedMergeTreeKeeper::OpenState::Table:
            break;
        case SharedMergeTreeKeeper::OpenState::Missing:
        case SharedMergeTreeKeeper::OpenState::Empty:
        case SharedMergeTreeKeeper::OpenState::Recovery:
            /// Otherwise it would recover the table and then not join it.
            if (last_recoverable_incarnation)
            {
                const auto end = callbacks.get_recovery_objects(*last_recoverable_incarnation).tryRead<IncarnationEnd>(incarnation_end_name);
                if (end && !end->successor)
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The table {} at {} was dropped, so there is nothing to restore. Use DROP TABLE here, too",
                        *last_recoverable_incarnation, identity.table_path);
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "Keeper has lost the table {} at {}, but this server still has the state from before. Nothing was recovered. Restart the server, "
                    "or use DETACH TABLE and ATTACH TABLE. Then repeat SYSTEM RESTORE REPLICA", *last_recoverable_incarnation, identity.table_path);
            }
            return RestoreMethod::Recover;
        case SharedMergeTreeKeeper::OpenState::Dropping:
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table at {} is being dropped, so no replica can join it", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Foreign:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", describeForeignPath(keeper, identity.table_path));
        case SharedMergeTreeKeeper::OpenState::Damaged:
            std::rethrow_exception(opened.error);
    }

    if (isOtherTable(keeper, *opened.table))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "{}", describeOtherTable());
    if (!opened.member)
        return RestoreMethod::JoinAgain;
    if (!belongsTo(*opened.member, identity))
        throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "{}", describeOtherMember(identity, *opened.member));
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "The table at {} still has the name {} of this replica, so there is nothing to restore. The replica is readonly for another reason: {}",
        identity.table_path, identity.replica, getReadonlyReason());
}

bool SharedMergeTreeSession::canJoinAgain(zkutil::ZooKeeper & keeper, const RestoreRequestPtr & request)
{
    if (!request)
        return false;
    try
    {
        const auto opened = open(keeper);
        /// The name was missing when this statement tried to join, and is there again with an epoch of this process. So the join has
        /// succeeded, only its reply was lost. The statement goes on with it.
        if (request->result.table && opened.state == SharedMergeTreeKeeper::OpenState::Table && opened.member
            && opened.table->getMarker().incarnation == request->result.table->incarnation && belongsTo(*opened.member, identity)
            && own_epochs.contains(opened.member->epoch))
            return true;
        const auto method = chooseRestoreMethod(keeper, opened);
        /// Also before a recovery, otherwise the statement recovers the table and then fails.
        callbacks.check_database_replica();
        switch (method)
        {
            case RestoreMethod::JoinAgain:
                return true;
            case RestoreMethod::Recover:
                request->result.needs_recovery = true;
                answerRestore(request, nullptr);
                return false;
        }
    }
    catch (const Coordination::Exception &)
    {
        /// The task looks again.
        throw;
    }
    catch (...)
    {
        answerRestore(request, std::current_exception());
    }
    return false;
}

void SharedMergeTreeSession::answerRestore(const RestoreRequestPtr & request, std::exception_ptr error)
{
    if (!request)
        return;
    std::lock_guard lock(mutex);
    if (request->is_answered)
        return;
    request->is_answered = true;
    request->error = std::move(error);
    if (restore_request == request)
        restore_request.reset();
    restore_answered.notify_all();
}

SharedMergeTreeSession::RestoreResult SharedMergeTreeSession::restore(const std::function<void()> & check_cancelled)
{
    const auto request = std::make_shared<RestoreRequest>();
    {
        std::lock_guard lock(mutex);
        if (stopped || !has_uuid)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table cannot join: {}", readonly_reason);
        if (joined)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The replica {} of the table at {} is not readonly, so there is nothing to restore", identity.replica, identity.table_path);
        if (restore_request)
            throw Exception(ErrorCodes::ABORTED, "Another SYSTEM RESTORE REPLICA for this table is running");
        restore_request = request;
    }

    std::unique_lock lock(mutex, std::defer_lock);
    SCOPE_EXIT({
        if (!lock.owns_lock())
            lock.lock();
        if (restore_request == request)
            restore_request.reset();
    });
    /// Only the task joins, because it uses the state of the session without a lock.
    schedule();
    lock.lock();
    while (!request->is_answered)
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The table is shut down");
        restore_answered.wait_for(lock, std::chrono::milliseconds(check_cancelled_period_ms));
        lock.unlock();
        check_cancelled();
        lock.lock();
    }
    if (request->error)
        std::rethrow_exception(request->error);
    return request->result;
}

std::optional<SharedMergeTreeSession::Obstacle> SharedMergeTreeSession::attach(const zkutil::ZooKeeperPtr & keeper, const RestoreRequestPtr & restore_for)
{
    auto opened = open(*keeper);
    switch (opened.state)
    {
        case SharedMergeTreeKeeper::OpenState::Table:
            break;
        case SharedMergeTreeKeeper::OpenState::Missing:
        case SharedMergeTreeKeeper::OpenState::Empty:
            return Obstacle{fmt::format(
                "There is no table at {} in Keeper. Nothing is created there, because Keeper can have lost its data. Then SYSTEM RESTORE REPLICA "
                "recovers the table, if it was created with recovery", identity.table_path)};
        case SharedMergeTreeKeeper::OpenState::Dropping:
            return Obstacle{fmt::format("The table at {} is being dropped. DROP TABLE finishes this", identity.table_path)};
        case SharedMergeTreeKeeper::OpenState::Recovery:
            return Obstacle{fmt::format(
                "The table at {} is being recovered from the object storage. If that was interrupted, SYSTEM RESTORE REPLICA goes on with it", identity.table_path)};
        case SharedMergeTreeKeeper::OpenState::Foreign:
            return Obstacle{describeForeignPath(*keeper, identity.table_path)};
        case SharedMergeTreeKeeper::OpenState::Damaged:
            return Obstacle{getExceptionMessage(opened.error, /*with_stacktrace=*/ false)};
    }

    /// First of all: if Keeper has gone back to a time before this replica was created, its name is missing too, but nobody has
    /// removed it.
    if (auto problem = findLostWrites(*keeper, *opened.table))
        return Obstacle{.reason = std::move(*problem), .retry_ms = max_retry_ms};

    rememberFirstLook(opened);
    if (!opened.member)
    {
        if (isOtherTable(*keeper, *opened.table))
            return Obstacle{describeOtherTable()};
        if (!restore_for)
            return Obstacle{fmt::format(
                "The name {} was removed from the table at {}. To join again with this name, use SYSTEM RESTORE REPLICA. No data is copied",
                identity.replica, identity.table_path)};
        /// The same as `CREATE` does when it finds the table without this name: after a restart nobody knows which table it was, but the
        /// definition has to fit. If the table was altered since it was created, the replica can have missed that.
        callbacks.check_table(
            opened, opened.metadata_version == 0 ? StructureCheck::EqualUnlessRecovered : StructureCheck::Immutable, /*start=*/ nullptr);
        if (auto problem = findRecoveryProblem(*keeper, *opened.table, opened.marker_czxid))
            return problem;
        Coordination::Stat marker;
        keeper->get(opened.table->markerPath(), &marker);
        restore_for->result.table = RestoredTable{opened.table->getMarker().incarnation, marker.ctime};
        if (const auto pause_ms = join(keeper, std::move(opened), JoinMode::Create, {}))
            return describePause(*pause_ms);
        return {};
    }
    if (!belongsTo(*opened.member, identity))
        return Obstacle{describeOtherMember(identity, *opened.member)};

    const auto epoch = opened.member->epoch;
    const auto ownership = findOwner(*keeper, opened);
    auto mode = JoinMode::Attach;
    switch (ownership.owner)
    {
        case Owner::This:
            if (opened.member_open)
            {
                mode = JoinMode::ReplaceOwn;
                holdFoundEpoch(keeper, opened);
            }
            break;
        case Owner::Nobody:
            break;
        case Owner::Other:
        {
            Obstacle obstacle{describeOtherOwner(*keeper, *opened.table, epoch)};
            /// It can be this server, before its volume has moved to another machine, so look again when it is not connected any more.
            if (epoch == found_epoch)
            {
                keeper->existsWatch(opened.table->activePath(epoch), nullptr, task->getWatchCallback());
                obstacle.retry_ms = check_owner_period_ms;
            }
            return obstacle;
        }
        case Owner::Unknown:
            keeper->existsWatch(opened.table->activePath(epoch), nullptr, task->getWatchCallback());
            return Obstacle{
                .reason = fmt::format(
                    "The epoch {} of the replica {} of the table at {} was not closed, and this server cannot tell whether its process has "
                    "ended. The replica joins if nobody has used the epoch for more than a session timeout",
                    epoch, identity.replica, identity.table_path),
                .retry_ms = ownership.wait_ms,
                .ends_by_itself = true};
    }

    callbacks.check_table(opened, StructureCheck::Immutable, /*start=*/ nullptr);
    /// Before this server creates an epoch: if Keeper has lost entries, the table has to stay as it was found. Only an epoch that an earlier
    /// process of this server has left can be closed already.
    bool is_replaced = false;
    auto problem = findRecoveryProblem(*keeper, *opened.table, opened.marker_czxid, &is_replaced);
    if (problem && !is_replaced)
        return problem;
    if (const auto pause_ms = join(keeper, std::move(opened), mode, ownership.observation, /*can_write=*/ !problem))
        return describePause(*pause_ms);
    return problem;
}

std::optional<SharedMergeTreeSession::Obstacle> SharedMergeTreeSession::findRecoveryProblem(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid, bool * is_replaced) const
{
    auto problem = callbacks.check_recovery(keeper, table, marker_czxid, /*start=*/ nullptr);
    if (!problem)
        return {};
    if (is_replaced)
        *is_replaced = problem->is_replaced;
    return Obstacle{
        .reason = std::move(problem->reason), .retry_ms = max_retry_ms, .can_read = true, .ends_by_itself = problem->ends_by_itself};
}

bool SharedMergeTreeSession::watchReplaced(const Joined & current)
{
    return current.table->hasRecovery()
        && current.keeper->existsWatch(current.table->replacedPath(), nullptr, task->getWatchCallback());
}

SharedMergeTreeSession::Look SharedMergeTreeSession::look(const Joined & current) const
{
    Strings paths{current.table->epochPath(current.epoch.epoch)};
    if (current.table->hasRecovery())
        paths.push_back(current.table->replacedPath());
    auto found = current.keeper->exists(paths);
    /// Only an absent node proves something. After any other error the epoch can still be open.
    for (size_t i = 0; i < paths.size(); ++i)
        if (found[i].error != Error::ZOK && found[i].error != Error::ZNONODE)
            throw Coordination::Exception::fromPath(found[i].error, paths[i]);
    if (found[0].error == Error::ZNONODE)
        return Look::Closed;
    const bool is_replaced = paths.size() > 1 && found[1].error == Error::ZOK;
    return is_replaced || (current.table->hasRecovery() && callbacks.has_recovery_problem()) ? Look::HasRecoveryProblem : Look::Good;
}

void SharedMergeTreeSession::holdFoundEpoch(const zkutil::ZooKeeperPtr & keeper, const OpenResult & opened)
{
    const auto & epoch = opened.member->epoch;
    if (held && held->epoch.epoch == epoch)
        return;

    auto found = std::make_shared<Joined>();
    found->keeper = keeper;
    found->table = std::make_shared<const SharedMergeTreeKeeper>(
        opened.table->getMarker(), opened.table->getRegistry(), opened.table->hasRecovery());
    found->epoch = {.epoch = epoch, .marker_czxid = 0, .epoch_czxid = opened.member_epoch_czxid};
    held = std::move(found);
    is_held_loaded = false;
    is_held_checked = true;
    sign_period_ms = SharedMergeTreeKeeper::signPeriodMs(opened.member_session_timeout_ms);
    since_last_sign.reset();
    if (!signLife(*keeper))
        throw Coordination::Exception(Error::ZBADVERSION, "The epoch {} was closed", epoch);
}

void SharedMergeTreeSession::forgetHeld()
{
    held.reset();
    is_held_loaded = false;
}

bool SharedMergeTreeSession::closeLateEpoch(const Joined & current, bool was_in_vain)
{
    if (!closeEpoch(current))
        return false;
    std::lock_guard lock(mutex);
    joins_in_vain = was_in_vain ? joins_in_vain + 1 : 0;
    since_join_in_vain.restart();
    return true;
}

void SharedMergeTreeSession::onLogApplied()
{
    std::lock_guard lock(mutex);
    joins_in_vain = 0;
}

void SharedMergeTreeSession::closeUnloadedEpoch(const zkutil::ZooKeeperPtr & keeper)
{
    const UInt64 max_log_entries = callbacks.get_max_log_entries();
    Coordination::Stat stat;
    if (!keeper->exists(held->table->logPath(), &stat) || static_cast<UInt64>(stat.numChildren) <= max_log_entries)
        return;

    const Joined current{keeper, held->table, held->epoch, held->attempts};
    if (!closeLateEpoch(current, /*was_in_vain=*/ true))
        return;
    LOG_WARNING(log, "The parts of the table could not be loaded in the epoch {}, and the log of the table has {} entries, more than {} "
        "(`shared_merge_tree_max_log_entries`). The epoch would hold back all of them, so it was closed",
        held->epoch.epoch, stat.numChildren, max_log_entries);
    forgetHeld();
}

std::optional<SharedMergeTreeSession::Obstacle> SharedMergeTreeSession::findPauseBeforeJoin(bool is_restored) const
{
    if (const auto elapsed_ms = failed_joins.since_last.elapsedMilliseconds();
        elapsed_ms < failed_joins.pause_ms && (failed_joins.ends_by_itself || !is_restored))
        return Obstacle{
            .reason = failed_joins.reason, .retry_ms = failed_joins.pause_ms - elapsed_ms, .ends_by_itself = failed_joins.ends_by_itself};

    /// The operator has decided that it joins now.
    if (!is_restored)
    {
        std::lock_guard lock(mutex);
        const auto pause_ms = joins_in_vain
            ? std::min(max_pause_before_join_ms, min_pause_before_join_ms << std::min<size_t>(joins_in_vain - 1, 10)) : 0;
        const auto elapsed_ms = since_join_in_vain.elapsedMilliseconds();
        if (elapsed_ms < pause_ms)
            return Obstacle{
                .reason = fmt::format(
                    "The replica was too far behind the log of the table (see the setting `shared_merge_tree_max_log_entries`), and to join "
                    "again has not helped {} times in a row, so it waits before the next time. The reason is in the log of this server",
                    joins_in_vain),
                .retry_ms = pause_ms - elapsed_ms};
    }
    return {};
}

UInt64 SharedMergeTreeSession::pauseAfterFailedJoin(const String & error, bool ends_by_itself)
{
    auto & failed = failed_joins;
    /// From the last pause, not from the count: many short pauses must not make the first long one longer.
    const UInt64 min_pause_ms = ends_by_itself ? min_retry_ms : min_pause_after_error_ms;
    failed.pause_ms = std::clamp(2 * failed.pause_ms, min_pause_ms, max_pause_after_error_ms);
    ++failed.count;
    /// No statement waits for a long pause.
    failed.ends_by_itself = ends_by_itself && failed.pause_ms <= max_retry_ms;
    failed.since_last.restart();
    const LocalDateTime next(time(nullptr) + static_cast<time_t>(failed.pause_ms / 1000), DateLUT::serverTimezoneInstance());
    failed.reason = fmt::format("{}. Attempts to join that have failed in a row: {}, the next one is at {}", error, failed.count, toString(next));
    if (failed.last_error != error && ends_by_itself)
        LOG_WARNING(log, "Cannot join: {}", failed.reason);
    else if (failed.last_error != error)
        LOG_ERROR(log, "Cannot join: {}", failed.reason);
    else
        LOG_DEBUG(log, "Cannot join for the same reason as before, will try again in {} ms", failed.pause_ms);
    failed.last_error = error;
    return failed.pause_ms;
}

std::optional<UInt64> SharedMergeTreeSession::signLife(zkutil::ZooKeeper & keeper)
{
    const auto elapsed_ms = since_last_sign ? since_last_sign->elapsedMilliseconds() : sign_period_ms;
    if (elapsed_ms < sign_period_ms)
        return sign_period_ms - elapsed_ms;

    auto request = SharedMergeTreeKeeperBackoff::get(keeper)->tryStartSign();
    if (const auto pause_ms = request.remainingPauseMs())
        return pause_ms;

    Stopwatch sent;
    if (!request.run([&] { return held->table->signalLife(keeper, held->epoch); }))
        return {};
    since_last_sign = sent;
    return sign_period_ms;
}

void SharedMergeTreeSession::schedule()
{
    task->schedule();
}

void SharedMergeTreeSession::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::run");
    SCOPE_EXIT({
        std::lock_guard lock(mutex);
        attempted = true;
        first_attempt.notify_all();
    });

    /// A statement that comes later is answered by the next run, because this one can have looked at the table already.
    RestoreRequestPtr request;
    {
        std::lock_guard lock(mutex);
        request = restore_request;
    }

    /// Otherwise `stop`, and with it a `DROP TABLE`, would wait for as long as the object storage does not answer.
    const auto check = [this]
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The table is shut down");
    };

    std::optional<size_t> next_run_ms;
    const auto held_before = held;
    try
    {
        const ThreadGroupSwitcher switcher(
            SharedMergeTreeRecovery::makeStoppableGroup(context, check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
        auto current = tryGetJoined();
        const auto found = current && !current->keeper->expired() ? look(*current) : Look::Closed;
        if (found == Look::Good)
        {
            failures = 0;
            answerRestore(request, {});
            task->scheduleAfter(check_period_ms);
            return;
        }

        /// It stops the tables of all tests on the server, and only a few of these tasks run at the same time. So not a table that
        /// has nothing to do.
        FailPointInjection::pauseFailPoint(FailPoints::smt_session_pause);
        if (current && current->keeper->expired())
        {
            /// As long as the epoch is open, the parts that it can see are not deleted. An expired session does not close it.
            setReadonly("The session in Keeper has expired", /*can_read=*/ true, /*ends_by_itself=*/ true);
            since_last_sign.emplace();
        }
        else if (found == Look::HasRecoveryProblem)
        {
            setReadonly("The recovery of the table has to be checked", /*can_read=*/ true, /*ends_by_itself=*/ true);
            since_last_sign.emplace();
        }
        else if (current)
        {
            setReadonly("The epoch of the replica was closed", /*can_read=*/ false, /*ends_by_itself=*/ true);
            forgetHeld();
        }

        const auto keeper = getKeeper();
        /// An obstacle can stay for as long as the table exists, for example if it was recovered in another Keeper. So the retries must
        /// not write anything.
        const bool is_active = held && isActiveInSession(*keeper);
        /// Before anything that Keeper can refuse for lack of memory, because that ends the session.
        if (held && !is_active && !signLife(*keeper))
        {
            setReadonly("The epoch of the replica was closed", /*can_read=*/ false, /*ends_by_itself=*/ true);
            forgetHeld();
        }

        std::optional<Obstacle> obstacle;
        /// In each new session, because it depends on the Keeper node, and the nodes can have different versions during an update. Not as an error of
        /// the join, which would wait for up to 15 minutes after Keeper was updated.
        if (auto missing = findMissingFeature(*keeper))
            obstacle = Obstacle{.reason = std::move(*missing), .retry_ms = max_retry_ms};
        else if (held && is_held_loaded)
            obstacle = reconnect(keeper, is_active);
        else if (held)
            closeUnloadedEpoch(keeper);
        const bool has_to_join = !obstacle && !tryGetJoined();
        const bool is_restored = has_to_join && canJoinAgain(*keeper, request);
        if (has_to_join)
            obstacle = findPauseBeforeJoin(is_restored);
        if (has_to_join && !obstacle)
        {
            obstacle = attach(keeper, is_restored ? request : nullptr);
            /// Also if it has joined only to read.
            if (held && is_held_loaded)
                failed_joins = FailedJoins{};
        }

        /// A statement waits longer only for what ends by itself.
        if (!obstacle)
            answerRestore(request, {});
        else if (!obstacle->ends_by_itself)
            answerRestore(request, std::make_exception_ptr(Exception(ErrorCodes::TABLE_IS_READ_ONLY, "{}", obstacle->reason)));

        if (obstacle)
        {
            if (getReadonlyReason() != obstacle->reason)
                LOG_ERROR(log, "The table stays in readonly mode: {}", obstacle->reason);
            setReadonly(obstacle->reason, obstacle->can_read && is_held_loaded, obstacle->ends_by_itself);
            next_run_ms = obstacle->retry_ms;
        }
        else
        {
            failures = 0;
            next_run_ms = check_period_ms;
        }
    }
    catch (...)
    {
        auto exception = std::current_exception();
        auto reason = getExceptionMessage(exception, /*with_stacktrace=*/ false);

        /// A race with another process ends with a user error of Keeper, and the next look at the path decides.
        bool retry = isRetryableException(exception);
        try
        {
            throw;
        }
        catch (const Coordination::Exception &)
        {
            retry = true;
        }
        catch (const Exception & e)
        {
            /// The owner of the epoch has shown up between the last look and the request.
            retry |= e.code() == ErrorCodes::REPLICA_ALREADY_EXISTS;
        }
        catch (...) /// Ok: only the type matters here.
        {
        }

        /// The next attempt closes this epoch, and the watch on it would begin yet another one at once.
        const bool has_left_epoch = held && !is_held_loaded && held != held_before;
        if (retry && !has_left_epoch)
        {
            setReadonly(reason, /*can_read=*/ is_held_loaded, /*ends_by_itself=*/ true);
            next_run_ms = std::min<size_t>(max_retry_ms, min_retry_ms << std::min<size_t>(failures, 10));
            ++failures;
            LOG_WARNING(log, "Cannot join, will try again in {} ms: {}", *next_run_ms, reason);
        }
        else if (held && is_held_loaded)
        {
            /// Not a join. To take the epoch over in the next session leaves nothing behind, so each sign of life tries it again.
            answerRestore(request, exception);
            if (getReadonlyReason() != reason)
                LOG_ERROR(log, "The table stays in readonly mode: {}", reason);
            setReadonly(reason, /*can_read=*/ false, /*ends_by_itself=*/ false);
        }
        else
        {
            /// Final is only what `attach` has found out from the state in Keeper. Any other error can go away too, for example that the
            /// object storage refuses everything while its credentials are renewed. But no statement waits for that.
            next_run_ms = pauseAfterFailedJoin(reason, /*ends_by_itself=*/ retry);
            if (!failed_joins.ends_by_itself)
                answerRestore(request, exception);
            setReadonly(failed_joins.reason, /*can_read=*/ false, failed_joins.ends_by_itself);
        }
    }

    if (held && !tryGetJoined())
    {
        const auto elapsed_ms = since_last_sign ? since_last_sign->elapsedMilliseconds() : sign_period_ms;
        const auto next_sign_ms = elapsed_ms < sign_period_ms ? sign_period_ms - elapsed_ms : max_retry_ms;
        next_run_ms = std::min<size_t>(next_run_ms.value_or(next_sign_ms), next_sign_ms);
    }
    if (next_run_ms)
        task->scheduleAfter(*next_run_ms);
}

void SharedMergeTreeSession::start()
{
    std::unique_lock lock(mutex);
    if (stopped || !has_uuid)
        return;
    task->activateAndSchedule();
    first_attempt.wait(lock, [&] { return attempted || stopped; });
}

void SharedMergeTreeSession::stop()
{
    {
        std::lock_guard lock(mutex);
        stopped = true;
        first_attempt.notify_all();
        restore_answered.notify_all();
    }

    /// Waits for a running attempt, so nothing can join after this.
    task->deactivate();

    if (tryGetJoined())
        setReadonly("The table is shut down", /*can_read=*/ true, /*ends_by_itself=*/ false);
}

void SharedMergeTreeSession::disconnect(bool close_epoch)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::disconnect");
    const auto current = std::exchange(held, nullptr);
    /// Does not wait for a new session, because Keeper can be gone for long. Then `active` disappears by itself.
    if (!current || current->keeper->expired())
        return;
    fiu_do_on(FailPoints::smt_disconnect_like_crash,
    {
        return;
    });
    /// If Keeper has lost writes, a closed epoch would make this final: nobody would keep the objects of the lost inserts any more.
    if (!close_epoch || !is_held_checked || !closeEpoch(*current))
        removeLivenessNode(*current->keeper, *current->table, current->epoch);
}

bool SharedMergeTreeSession::closeEpoch(const Joined & current)
{
    using CloseResult = SharedMergeTreeKeeper::CloseResult;

    const auto & epoch = current.epoch.epoch;
    try
    {
        const auto backoff = SharedMergeTreeKeeperBackoff::get(*current.keeper);
        const Stopwatch watch;
        for (size_t retries = 0; watch.elapsedMilliseconds() < max_close_ms; ++retries)
        {
            auto request = backoff->tryStart();
            if (request.remainingPauseMs())
                return false;

            auto result = CloseResult::Retry;
            request.run([&]
            {
                result = current.table->closeOwnEpoch(*current.keeper, current.epoch, closeEntry(epoch, next_fence.fetch_add(1), epoch));
                return result == CloseResult::Closed;
            });
            if (result != CloseResult::Retry)
            {
                LOG_DEBUG(log, "The epoch {} of the replica {} is closed", epoch, identity.replica);
                return true;
            }
            pauseBeforeRetry(retries, log, fmt::format("the epoch {} of the replica {}", epoch, identity.replica));
        }
    }
    catch (...)
    {
        /// The next process can find out by itself that this one has ended. It only takes longer.
        tryLogCurrentException(log, fmt::format("Cannot close the epoch {}", epoch));
    }
    return false;
}

void SharedMergeTreeSession::removeLivenessNode(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const SharedMergeTreeKeeper::JoinedEpoch & epoch) const
{
    /// The session belongs to the whole server and goes on, so the node does not disappear by itself.
    const auto path = table.activePath(epoch.epoch);
    try
    {
        keeper.multi({table.checkEpoch(epoch), zkutil::makeRemoveRequest(path, -1)});
    }
    catch (const Coordination::Exception & e)
    {
        /// The session has ended, and the node with it, or the epoch was closed.
        LOG_DEBUG(log, "Cannot remove the liveness node {}: {}", path, e.displayText());
    }
}

void SharedMergeTreeSession::removeUnconfirmedLivenessNode(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, const Epoch & record) const
{
    try
    {
        /// A live session answers in order, so this shows whether the join had an effect. The node must belong to this session:
        /// the process of a copied server can have written an equal record.
        auto nodes = keeper.tryGet(Strings{table.epochPath(epoch), table.activePath(epoch)});
        if (nodes[0].error != Error::ZOK || nodes[1].error != Error::ZOK || nodes[0].data != serializeRecord(record)
            || nodes[1].stat.ephemeralOwner != keeper.getClientID())
            return;
        removeLivenessNode(keeper, table, {.epoch = epoch, .marker_czxid = 0, .epoch_czxid = nodes[0].stat.czxid});
    }
    catch (const Coordination::Exception & e)
    {
        LOG_DEBUG(log, "Cannot look at the epoch {}: {}", epoch, e.displayText());
    }
}

std::optional<UInt64> SharedMergeTreeSession::observeMember(const String & replica, MemberObservation & member) const
{
    if (!member.joined)
    {
        member.joined = getJoined();
        member.keeper = member.joined->keeper;
        member.table = member.joined->table;
    }
    return observeMember({identity.table_path, identity.root}, replica, member, log);
}

std::optional<SharedMergeTreeKeeper::OpenResult> SharedMergeTreeSession::openForStatement(
    const Location & location, const String & replica, MemberObservation & member)
{
    using OpenState = SharedMergeTreeKeeper::OpenState;
    auto opened = SharedMergeTreeKeeper::tryOpen(*member.keeper, location.table_path, location.root, replica);
    if (opened.state == OpenState::Damaged)
        std::rethrow_exception(opened.error);
    if (!member.joined && (opened.state == OpenState::Missing || opened.state == OpenState::Empty || opened.state == OpenState::Dropping))
        return {};
    if (opened.state != OpenState::Table)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The path {} has no table of SharedMergeTree with the root {}, or the table is being recovered", location.table_path, location.root);
    if (!member.table)
        member.table = std::make_shared<const SharedMergeTreeKeeper>(
            opened.table->getMarker(), opened.table->getRegistry(), opened.table->hasRecovery());
    else if (opened.table->getMarker().incarnation != member.table->getMarker().incarnation)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table at {} was dropped and created again in the meantime", location.table_path);
    return opened;
}

Strings SharedMergeTreeSession::findMembers(const Location & location, MemberObservation & member)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::findMembers");
    if (!openForStatement(location, /*replica=*/ {}, member))
        return {};
    return member.table->findMembers(*member.keeper, *member.database_replica);
}

std::optional<UInt64> SharedMergeTreeSession::observeMember(
    const Location & location, const String & replica, MemberObservation & member, const LoggerPtr & log)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::observeMember");
    auto & keeper = *member.keeper;

    auto throw_active = [&]
    {
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Cannot drop the replica {} of the table at {}, because it is active", replica, location.table_path);
    };

    const auto found = openForStatement(location, replica, member);
    if (!found || !found->member)
        return {};
    const auto & opened = *found;

    /// The epoch is a part of the request, so if somebody takes the name now, nothing happens to the new owner. The
    /// statement was not about that one, so it does not go on with it either.
    if (!member.epoch)
    {
        if (member.database_replica && opened.member->database_replica != member.database_replica)
            return {};
        member.epoch = opened.member->epoch;
        member.table_uuid = opened.member->table_uuid;
    }
    else if (*member.epoch != opened.member->epoch)
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED,
            "Did not drop the replica {} of the table at {}, because its name was taken again in the meantime", replica, location.table_path);

    if (opened.member_active)
        throw_active();
    if (!opened.member_open)
        return 0;

    const auto timeout_ms = SharedMergeTreeKeeper::observationTimeoutMs(
        keeper.getNegotiatedSessionTimeoutMS(), opened.member_session_timeout_ms);
    /// Its process can be connected without `active`, and then only gives signs of life.
    if (!member.observation)
    {
        LOG_INFO(log, "Will see for {} ms whether anybody uses the epoch {} of the replica {}", timeout_ms, *member.epoch, replica);
        member.observation = opened.observation;
        member.since_observation.restart();
    }
    else if (member.observation != opened.observation)
        throw_active();

    const auto elapsed_ms = member.since_observation.elapsedMilliseconds();
    return elapsed_ms < timeout_ms ? timeout_ms - elapsed_ms : 0;
}

bool SharedMergeTreeSession::removeMember(
    const String & replica, MemberObservation & member, const std::function<void()> & check_cancelled)
{
    return removeMember({identity.table_path, identity.root}, replica, member, check_cancelled, log, [&]
    {
        return closeEntry(member.joined->epoch.epoch, next_fence.fetch_add(1), *member.epoch);
    });
}

bool SharedMergeTreeSession::removeMember(
    const Location & location, const String & replica, MemberObservation & member, const std::function<void()> & check_cancelled,
    const LoggerPtr & log)
{
    /// Each entry has a fresh epoch, because the author of an entry has to be an epoch that is open or proven closed.
    return removeMember(location, replica, member, check_cancelled, log, [&]
    {
        return makeCloseEntry(replica, member.table->newEpoch(*member.keeper), 0, *member.epoch);
    });
}

bool SharedMergeTreeSession::removeMember(
    const Location & location, const String & replica, MemberObservation & member, const std::function<void()> & check_cancelled,
    const LoggerPtr & log, const std::function<LogEntry()> & make_entry)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::removeMember");
    using RemoveResult = SharedMergeTreeKeeper::RemoveResult;

    size_t retries = 0;
    while (true)
    {
        check_cancelled();
        const auto wait_ms = observeMember(location, replica, member, log);
        if (!wait_ms)
            return false;

        auto & keeper = *member.keeper;
        if (*wait_ms)
        {
            waitForChange(keeper, member.table->activePath(*member.epoch), *wait_ms);
            continue;
        }

        FailPointInjection::pauseFailPoint(FailPoints::smt_drop_replica_pause_before_removal);

        const auto * author = member.joined ? &member.joined->epoch : nullptr;
        switch (member.table->removeMember(keeper, replica, *member.epoch, make_entry(), author, member.observation, member.must_not_exist))
        {
            case RemoveResult::Retry:
            case RemoveResult::NotFound:
                /// Look again: either the name is gone, or it has another epoch.
                pauseBeforeRetry(retries++, log, fmt::format("the replica {} of the table at {}", replica, location.table_path));
                continue;
            case RemoveResult::Active:
                throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED,
                    "Cannot drop the replica {} of the table at {}, because it is active", replica, location.table_path);
            case RemoveResult::Removed:
                return true;
        }
    }
}

bool SharedMergeTreeSession::isOnlyLocal(bool on_all_replicas) const
{
    using OpenState = SharedMergeTreeKeeper::OpenState;
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::isOnlyLocal");
    if (!has_uuid)
        return true;
    const auto opened = open(*getKeeper());
    switch (opened.state)
    {
        case OpenState::Missing:
        case OpenState::Empty:
        case OpenState::Foreign:
        /// Another statement has dropped it.
        case OpenState::Dropping:
            return true;
        /// Nobody has joined the table yet that a recovery makes, and `leave` changes nothing. But by the time when another server of a `Replicated`
        /// database drops it too, the recovery can be finished.
        /// Not covered, as for a missing table: a `SYSTEM RESTORE REPLICA` of the same table on this server that ends between this check and the
        /// shutdown. Then this can be the only replica, and the table is dropped without a check of its size. The same holds for `TRUNCATE`, which
        /// waits until the replica has joined.
        case OpenState::Recovery:
            return !on_all_replicas;
        case OpenState::Damaged:
            return false;
        /// The name can also belong to a copy of this server, but only an observation would tell.
        case OpenState::Table:
            return !on_all_replicas && (!opened.member || !belongsTo(*opened.member, identity));
    }
}

void SharedMergeTreeSession::leave(const std::function<void()> & check_cancelled, bool wait_for_owner)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::leave");
    using DropAuthor = SharedMergeTreeKeeper::DropAuthor;
    using DropResult = SharedMergeTreeKeeper::DropResult;

    {
        std::lock_guard lock(mutex);
        if (!stopped)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A replica has to be stopped before it leaves the table");
    }
    if (!has_uuid)
        return;

    /// The server drops many tables at once and waits for all of them, also when it stops. So one whose object storage does not answer must not hold
    /// up the others. The drop is repeated later, and then nothing has to be done twice.
    auto ask_object_storage = [&](auto && ask)
    {
        auto check = [check_cancelled, watch = Stopwatch()]
        {
            check_cancelled();
            if (watch.elapsedMilliseconds() >= max_wait_of_drop_ms)
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The object storage has not answered for {} ms, so the drop will be repeated later",
                    max_wait_of_drop_ms);
        };
        const ThreadGroupSwitcher switcher(
            SharedMergeTreeRecovery::makeStoppableGroup(context, std::move(check)), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
        return ask();
    };

    auto keeper = getKeeper();
    size_t retries = 0;
    /// The comparison counts for this session, because a Keeper that starts with other data does not know it any more.
    bool is_compared = false;
    while (true)
    {
        check_cancelled();
        auto opened = open(*keeper);

        if (opened.state == SharedMergeTreeKeeper::OpenState::Dropping)
        {
            fiu_do_on(FailPoints::smt_drop_table_throw_before_cleanup,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before the nodes of a dropped table are removed");
            });
            if (ask_object_storage([&] { return callbacks.finish_recovery(keeper, opened, check_cancelled); }))
                return;
            LOG_INFO(log, "Removing the nodes of the dropped table {} at {}", opened.table->getMarker().incarnation, identity.table_path);
            opened.table->finishDrop(*keeper, check_cancelled);
            return;
        }

        if (opened.state != SharedMergeTreeKeeper::OpenState::Table || !opened.member || !belongsTo(*opened.member, identity))
        {
            LOG_INFO(log, "The name {} at {} does not belong to this table, so nothing in Keeper is changed", identity.replica, identity.table_path);
            return;
        }

        /// After a restart, this process does not know its epoch, and the identity shows whose name it is. But a copy of this
        /// server has the same identity, and dropping the table here must not drop it there.
        rememberFirstLook(opened);
        const auto ownership = findOwner(*keeper, opened);

        const auto & epoch = opened.member->epoch;
        const Replica owner{epoch, identity.server, identity.table_uuid, {}, {}};
        DropResult result;
        switch (ownership.owner)
        {
            case Owner::This:
                result = opened.table->dropReplica(
                    *keeper, identity.replica, owner, closeEntry(epoch, next_fence.fetch_add(1), epoch), DropAuthor::OwnEpoch,
                    {}, {}, is_compared);
                break;
            case Owner::Nobody:
                result = opened.table->dropReplica(
                    *keeper, identity.replica, owner, closeEntry(opened.table->newEpoch(*keeper), 0, epoch), DropAuthor::FreshEpoch,
                    ownership.observation, identity.data_directory, is_compared);
                break;
            case Owner::Other:
                LOG_INFO(log, "Another process with the same UUIDs has the name {} at {}, with the epoch {}, so nothing in Keeper is changed",
                    identity.replica, identity.table_path, epoch);
                return;
            case Owner::Unknown:
            {
                if (wait_for_owner)
                {
                    waitForChange(*keeper, opened.table->activePath(epoch), ownership.wait_ms);
                    continue;
                }

                /// The observation goes on until the next call. Nothing has failed, so `system.errors` does not count it.
                Exception::SuppressErrorCodesScope not_an_error;
                throw DropPostponedException(ownership.wait_ms,
                    "It is not known yet whether another process uses the epoch {} of the replica {} at {}",
                    epoch, identity.replica, identity.table_path);
            }
        }

        switch (result)
        {
            case DropResult::NotOwner:
            case DropResult::Active:
            case DropResult::Retry:
                pauseBeforeRetry(retries++, log, fmt::format("the replica {} of the table at {}", identity.replica, identity.table_path));
                continue;
            case DropResult::NotCompared:
            {
                const auto problem = ask_object_storage([&]
                {
                    auto found = callbacks.check_recovery(*keeper, *opened.table, opened.marker_czxid, /*start=*/ nullptr);
                    /// First, because the objects of a table that was dropped and cleaned before are gone, and only `end` is left.
                    if (found && (found->is_replaced || found->is_keeper_behind))
                        return found;
                    /// With another disk, the comparison would say nothing about Keeper.
                    if (opened.table->hasRecovery())
                        callbacks.check_object_storage(*opened.table);
                    return found ? found : callbacks.prove_keeper(keeper, *opened.table, check_cancelled);
                });
                if (!problem)
                {
                    is_compared = true;
                    continue;
                }
                if (!problem->is_replaced && !problem->is_keeper_behind)
                    throw Exception(problem->ends_by_itself ? ErrorCodes::TABLE_IS_READ_ONLY : ErrorCodes::CORRUPTED_DATA,
                        "Replica {} is the last one of the table at {} that Keeper knows, and it is not known whether there are others. {}",
                        identity.replica, identity.table_path, problem->reason);
                LOG_WARNING(log, "Replica {} is the last one of the table {} at {} that this Keeper knows, but others can have the table. So only "
                    "the local table is removed, and its nodes in Keeper and all of its objects stay. {}",
                    identity.replica, opened.table->getMarker().incarnation, identity.table_path, problem->reason);
                return;
            }
            case DropResult::Left:
                LOG_INFO(log, "Replica {} has left the table at {}", identity.replica, identity.table_path);
                return;
            case DropResult::Dropping:
                LOG_INFO(log, "Replica {} was the last one of the table {} at {}. The table is dropped. This version does not delete its objects",
                    identity.replica, opened.table->getMarker().incarnation, identity.table_path);
                continue;
        }
    }
}

}
