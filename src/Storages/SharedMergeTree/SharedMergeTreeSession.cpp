#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/StorageID.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#include <algorithm>


namespace CurrentMetrics
{
    extern const Metric ReadonlyReplica;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_WAS_NOT_DROPPED;
}

namespace FailPoints
{
    extern const char smt_create_table_throw_after_join[];
    extern const char smt_drop_table_throw_before_cleanup[];
}

using namespace SharedMergeTree;
using Coordination::Error;

namespace
{

/// How often the task looks at the session. A closed epoch and the end of the session wake it up at once.
constexpr size_t check_period_ms = 60'000;
constexpr size_t max_retry_ms = 10'000;

constexpr auto no_uuid_message
    = "A SharedMergeTree table needs a UUID, which a table has only in a database with the engine Atomic or Replicated";

String randomID()
{
    return getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType());
}

/// ZOK if the current exception does not come from Keeper.
Error getCurrentKeeperError()
{
    try
    {
        throw;
    }
    catch (const Coordination::Exception & e)
    {
        return e.code;
    }
    catch (...) // Ok: only the code of a Keeper error is asked for
    {
        return Error::ZOK;
    }
}

bool belongsTo(const Replica & member, const SharedMergeTreeSession::Identity & identity)
{
    return member.server == identity.server && member.table_uuid == identity.table_uuid;
}

}

SharedMergeTreeSession::SharedMergeTreeSession(
    ContextPtr context_, const StorageID & table_id, Identity identity_, CheckTable check_table_)
    : context(std::move(context_))
    , identity(std::move(identity_))
    , check_table(std::move(check_table_))
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreeSession)"))
    , has_uuid(table_id.hasUUID())
    , readonly_reason(has_uuid ? "The replica has not joined yet" : no_uuid_message)
    , readonly_start_time(time(nullptr))
{
    CurrentMetrics::add(CurrentMetrics::ReadonlyReplica);
    task = context->getSchedulePool()->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreeSession)", [this] { run(); });
    task->deactivate();
}

SharedMergeTreeSession::~SharedMergeTreeSession()
{
    stop();
    std::lock_guard lock(mutex);
    if (!joined)
        CurrentMetrics::sub(CurrentMetrics::ReadonlyReplica);
}

zkutil::ZooKeeperPtr SharedMergeTreeSession::getKeeper() const
{
    return context->getDefaultOrAuxiliaryZooKeeper(identity.zookeeper_name);
}

SharedMergeTreeSession::OpenResult SharedMergeTreeSession::open(zkutil::ZooKeeper & keeper) const
{
    return SharedMergeTreeKeeper::tryOpen(keeper, identity.table_path, identity.root, identity.replica);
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
    std::lock_guard lock(mutex);
    if (!joined)
        CurrentMetrics::sub(CurrentMetrics::ReadonlyReplica);
    joined = std::move(joined_);
    readonly_reason.clear();
}

void SharedMergeTreeSession::setReadonly(const String & reason)
{
    std::lock_guard lock(mutex);
    if (joined)
    {
        CurrentMetrics::add(CurrentMetrics::ReadonlyReplica);
        readonly_start_time = time(nullptr);
        joined.reset();
    }
    readonly_reason = reason;
}

LogEntry SharedMergeTreeSession::closeEntry(const String & author, UInt64 fence, const String & closed) const
{
    LogEntry entry;
    entry.type = "close epoch";
    entry.epoch = author;
    entry.id = AttemptID{author, 'f', fence}.toString();
    entry.replica = identity.replica;
    entry.created = time(nullptr);
    entry.closed = closed;
    return entry;
}

void SharedMergeTreeSession::create(const Definition & definition, const ZooKeeperRetriesInfo & retries_info)
{
    auto check_cancelled = [&]
    {
        if (retries_info.query_status)
            retries_info.query_status->checkTimeLimit();
    };

    if (!has_uuid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, no_uuid_message);

    /// Each attempt starts with a look at the path, so it does not matter whether the last one had an effect.
    std::optional<UnfinishedCreation> unfinished;
    ZooKeeperRetriesControl retries("SharedMergeTreeSession::create", log, retries_info);
    try
    {
        retries.retryLoop([&] { createOrJoin(definition, unfinished, check_cancelled); });
    }
    catch (...)
    {
        try
        {
            if (unfinished)
                resolve(*getKeeper(), definition, unfinished);
        }
        catch (...)
        {
            /// The reservation is ephemeral, so the creation is also prevented by the end of the session.
            tryLogCurrentException(log, "Cannot withdraw the creation of the table");
        }
        throw;
    }
}

void SharedMergeTreeSession::resolve(
    zkutil::ZooKeeper & keeper, const Definition & definition, std::optional<UnfinishedCreation> & unfinished) const
{
    const bool created = unfinished->table->resolveCreate(keeper, unfinished->creation);
    LOG_INFO(log, "The interrupted creation of the table {} at {} {}",
        unfinished->creation.incarnation(), identity.table_path, created ? "had succeeded" : "had no effect");

    /// Only a refusal, or a request that was never sent, allows to delete the object. Otherwise the table can have existed,
    /// even if Keeper does not show it: a Keeper that was restored from an older snapshot has lost it, and its recovery
    /// needs the object.
    if (unfinished->creation.wasRefused())
        definition.remove_table_object(unfinished->object);
    unfinished.reset();
}

void SharedMergeTreeSession::createOrJoin(
    const Definition & definition, std::optional<UnfinishedCreation> & unfinished, const std::function<void()> & check_cancelled)
{
    auto keeper = getKeeper();

    while (true)
    {
        check_cancelled();
        if (unfinished)
            resolve(*keeper, definition, unfinished);

        auto opened = open(*keeper);
        switch (opened.state)
        {
            case SharedMergeTreeKeeper::OpenState::Missing:
            case SharedMergeTreeKeeper::OpenState::Empty:
                createTable(*keeper, definition, unfinished);
                continue;
            case SharedMergeTreeKeeper::OpenState::Dropping:
                LOG_INFO(log, "Finishing the drop of the table {} at {} first", opened.table->getMarker().incarnation, identity.table_path);
                try
                {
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
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The table at {} is being recovered, which this version does not support", identity.table_path);
            case SharedMergeTreeKeeper::OpenState::Foreign:
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path {} in Keeper is used by something that is not a SharedMergeTree table", identity.table_path);
            case SharedMergeTreeKeeper::OpenState::Damaged:
                std::rethrow_exception(opened.error);
        }

        check_table(opened);

        const bool is_foreign = opened.member && !belongsTo(*opened.member, identity);
        if (is_foreign && opened.member_active)
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                "Replica {} of the table at {} already exists and is active. It belongs to the server {}. "
                "If that server is gone, repeat the query after its session in Keeper has expired",
                identity.replica, identity.table_path, opened.member->server);

        try
        {
            /// Nobody closes an epoch while its owner is connected, so a closed one needs no wait.
            std::optional<Int32> inactive_cversion;
            if (is_foreign && opened.member_open)
            {
                waitForInactiveOwner(*keeper, *opened.table, opened.member->epoch, check_cancelled);
                /// It counts every change of `active`. So `join` refuses if the owner was connected at any time since `open`.
                inactive_cversion = opened.member_cversion;
            }

            const auto mode = is_foreign ? JoinMode::TakeOverInactive : JoinMode::Create;
            join(keeper, std::move(opened), mode, inactive_cversion);
            return;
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

void SharedMergeTreeSession::createTable(
    zkutil::ZooKeeper & keeper, const Definition & definition, std::optional<UnfinishedCreation> & unfinished) const
{
    const auto root_id = SharedMergeTreeKeeper::initializeRoot(keeper, identity.root, randomID()).root_id;
    auto creation = SharedMergeTreeKeeper::reserveIncarnation(keeper, identity.root, root_id);

    TableMarker marker;
    marker.incarnation = creation.incarnation();
    marker.root = identity.root;
    marker.root_id = root_id;
    marker.shards = definition.shards;

    auto registry = definition.location;
    registry.table_path = identity.table_path;
    registry.incarnation = marker.incarnation;
    registry.root_id = marker.root_id;
    registry.shards = marker.shards;

    auto table = std::make_unique<SharedMergeTreeKeeper>(marker, registry);

    /// The author of this entry never joins. The multi records its epoch as closed.
    LogEntry entry;
    entry.type = "create";
    entry.epoch = table->newEpoch();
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

    /// An incarnation is sent to Keeper only once. The next attempt takes a new one.
    LOG_DEBUG(log, "Creating the table {} at {}", marker.incarnation, identity.table_path);
    try
    {
        definition.write_table_object(object);
        table->createTable(keeper, entry, creation);
    }
    catch (...)
    {
        unfinished.emplace(std::move(table), std::move(creation), std::move(object));

        if (!Coordination::isUserError(getCurrentKeeperError()))
            throw;
        LOG_DEBUG(log, "The path {} has changed while the table was created, will look again: {}",
            identity.table_path, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
}

void SharedMergeTreeSession::waitForInactiveOwner(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch,
    const std::function<void()> & check_cancelled) const
{
    const auto timeout_ms = static_cast<UInt64>(keeper.getSessionTimeoutMS());
    LOG_INFO(log, "Replica {} of the table at {} is not connected. Will take its name if it does not connect within {} ms",
        identity.replica, identity.table_path, timeout_ms);

    auto event = std::make_shared<Poco::Event>();
    Stopwatch watch;
    for (UInt64 elapsed_ms = 0; elapsed_ms < timeout_ms; elapsed_ms = watch.elapsedMilliseconds())
    {
        check_cancelled();
        /// An expired session throws here, and the whole wait starts again in the next one.
        if (keeper.exists(table.activePath(epoch), nullptr, event))
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                "Replica {} of the table at {} already exists, and its owner has connected again", identity.replica, identity.table_path);
        event->tryWait(std::min<UInt64>(1000, timeout_ms - elapsed_ms));
    }
}

void SharedMergeTreeSession::join(
    const zkutil::ZooKeeperPtr & keeper, OpenResult opened, JoinMode mode, std::optional<Int32> inactive_cversion)
{
    std::shared_ptr<const SharedMergeTreeKeeper> table = std::move(opened.table);
    const auto epoch = table->newEpoch();

    const Replica owner{epoch, identity.server, identity.table_uuid, {}};
    Epoch record;
    record.replica = identity.replica;
    record.server = identity.server;
    record.host = identity.host;
    record.created = time(nullptr);

    std::optional<LogEntry> close;
    if (opened.member && opened.member_open)
        close = closeEntry(epoch, 0, opened.member->epoch);

    auto result = std::make_shared<Joined>();
    result->keeper = keeper;
    result->epoch = table->join(*keeper, owner, record, mode, close ? &*close : nullptr, inactive_cversion);
    result->table = table;

    /// Otherwise the name would look connected as long as the session of this server lives, and nobody could take it.
    bool success = false;
    SCOPE_EXIT_SAFE({
        if (!success)
            removeLivenessNode(*result);
    });

    /// The node lives as long as the epoch. A new session does not find the watch, but it always joins again.
    if (!keeper->existsWatch(table->epochPath(epoch), nullptr, task->getWatchCallback()))
        throw Coordination::Exception::fromPath(Error::ZNONODE, table->epochPath(epoch));

    /// All of these are read under one lock of Keeper, so they show one state.
    auto lists = keeper->getChildren(Strings{table->partsPath(), table->logPath()});
    if (!lists[0].names.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The table at {} has parts, which this version cannot read", identity.table_path);
    if (lists[1].names.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The log of the table at {} is empty", identity.table_path);
    for (const auto & name : lists[1].names)
        result->head = std::max(result->head, SharedMergeTreeKeeper::parseLogName(name));

    /// The position exists from now on, so a replica of an idle table does not hold back the cleaning of the log.
    Position position;
    position.writes = 1;
    position.applied = result->head;
    keeper->multi({
        table->checkEpoch(result->epoch),
        zkutil::makeSetRequest(table->positionPath(epoch), serializeRecord(position), 0)});

    fiu_do_on(FailPoints::smt_create_table_throw_after_join,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the epoch of the replica was created");
    });

    success = true;
    setJoined(std::move(result));
    LOG_INFO(log, "Replica {} has joined the table at {} with the epoch {}", identity.replica, identity.table_path, epoch);
}

std::optional<String> SharedMergeTreeSession::attach()
{
    auto keeper = getKeeper();
    auto opened = open(*keeper);
    switch (opened.state)
    {
        case SharedMergeTreeKeeper::OpenState::Table:
            break;
        case SharedMergeTreeKeeper::OpenState::Missing:
        case SharedMergeTreeKeeper::OpenState::Empty:
            return fmt::format("There is no table at {} in Keeper", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Dropping:
            return fmt::format("The table at {} is being dropped. DROP TABLE finishes this", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Recovery:
            return fmt::format("The table at {} is being recovered, which this version does not support", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Foreign:
            return fmt::format("The path {} in Keeper is used by something that is not a SharedMergeTree table", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Damaged:
            return getExceptionMessage(opened.error, /*with_stacktrace=*/ false);
    }

    if (!opened.member)
        return fmt::format(
            "The name {} was removed from the table at {}. To join again, drop this table and create it again. No data is copied",
            identity.replica, identity.table_path);
    if (!belongsTo(*opened.member, identity))
        return fmt::format(
            "The name {} in the table at {} belongs to another table (server {}, table UUID {}). "
            "To join with another name, drop this table and create it again. No data is copied",
            identity.replica, identity.table_path, opened.member->server, opened.member->table_uuid);

    check_table(opened);
    join(keeper, std::move(opened), JoinMode::Attach);
    return {};
}

void SharedMergeTreeSession::run()
{
    SCOPE_EXIT({
        std::lock_guard lock(mutex);
        attempted = true;
        first_attempt.notify_all();
    });

    std::optional<size_t> next_run_ms;
    try
    {
        auto current = tryGetJoined();
        if (current && !current->keeper->expired() && current->keeper->exists(current->table->epochPath(current->epoch.epoch)))
        {
            failures = 0;
            task->scheduleAfter(check_period_ms);
            return;
        }

        if (current)
            setReadonly(current->keeper->expired() ? "The session in Keeper has expired" : "The epoch of the replica was closed");

        if (auto reason = attach())
        {
            LOG_ERROR(log, "The table stays in readonly mode: {}", *reason);
            setReadonly(*reason);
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
        setReadonly(reason);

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
        catch (...) /// Ok: only the type matters here.
        {
        }

        if (retry)
        {
            next_run_ms = std::min<size_t>(max_retry_ms, 100ul << std::min<size_t>(failures, 10));
            ++failures;
            LOG_WARNING(log, "Cannot join, will try again in {} ms: {}", *next_run_ms, reason);
        }
        else
            LOG_ERROR(log, "The table stays in readonly mode: {}", reason);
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
    JoinedPtr current;
    {
        std::lock_guard lock(mutex);
        stopped = true;
        first_attempt.notify_all();
    }

    /// Waits for a running attempt, so nothing can join after this.
    task->deactivate();

    current = tryGetJoined();
    if (!current)
        return;
    setReadonly("The table is shut down");
    removeLivenessNode(*current);
}

void SharedMergeTreeSession::removeLivenessNode(const Joined & current) const
{
    /// The session belongs to the whole server and goes on, so the node does not disappear by itself.
    try
    {
        current.keeper->multi({
            current.table->checkEpoch(current.epoch),
            zkutil::makeRemoveRequest(current.table->activePath(current.epoch.epoch), -1)});
    }
    catch (const Coordination::Exception & e)
    {
        /// The session has ended, or somebody has closed the epoch. Then the node does not exist either.
        LOG_DEBUG(log, "Cannot remove the liveness node: {}", e.displayText());
    }
}

bool SharedMergeTreeSession::removeMember(const String & replica, const std::function<void()> & check_cancelled)
{
    using RemoveResult = SharedMergeTreeKeeper::RemoveResult;

    const auto current = getJoined();
    while (true)
    {
        check_cancelled();
        const auto opened = SharedMergeTreeKeeper::tryOpen(*current->keeper, identity.table_path, identity.root, replica);
        if (opened.state != SharedMergeTreeKeeper::OpenState::Table || opened.table->getMarker().incarnation != current->table->getMarker().incarnation)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table at {} is not the one that this replica has joined", identity.table_path);
        if (!opened.member)
            return false;

        /// The epoch is a part of the request, so if somebody takes the name now, nothing happens to the new owner.
        const auto entry = closeEntry(current->epoch.epoch, current->next_fence.fetch_add(1), opened.member->epoch);
        switch (current->table->removeMember(*current->keeper, replica, opened.member->epoch, entry, &current->epoch))
        {
            case RemoveResult::Retry:
                continue;
            case RemoveResult::NotFound:
                return false;
            case RemoveResult::Active:
                throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Cannot drop the replica {} of the table at {}, because it is active", replica, identity.table_path);
            case RemoveResult::Removed:
                return true;
        }
    }
}

void SharedMergeTreeSession::leave(const std::function<void()> & check_cancelled)
{
    using DropResult = SharedMergeTreeKeeper::DropResult;

    {
        std::lock_guard lock(mutex);
        if (!stopped)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A replica has to be stopped before it leaves the table");
    }
    if (!has_uuid)
        return;

    auto keeper = getKeeper();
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
            LOG_INFO(log, "Removing the nodes of the dropped table {} at {}", opened.table->getMarker().incarnation, identity.table_path);
            opened.table->finishDrop(*keeper, check_cancelled);
            return;
        }

        if (opened.state != SharedMergeTreeKeeper::OpenState::Table || !opened.member || !belongsTo(*opened.member, identity))
        {
            LOG_INFO(log, "The name {} at {} does not belong to this table, so nothing in Keeper is changed", identity.replica, identity.table_path);
            return;
        }

        /// The server and the UUID of the table decide whose name it is. So this does not depend on what this process
        /// remembers about its epochs, which can be incomplete if the reply to a join was lost.
        const Replica owner{{}, identity.server, identity.table_uuid, {}};
        const auto result = opened.table->dropReplica(
            *keeper, identity.replica, owner, closeEntry(opened.table->newEpoch(), 0, opened.member->epoch));

        switch (result)
        {
            case DropResult::Retry:
                continue;
            case DropResult::NotOwner:
                continue;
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
