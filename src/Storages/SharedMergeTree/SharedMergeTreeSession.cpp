#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/UUID.h>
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
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/thread_local_rng.h>
#include <base/sleep.h>

#include <algorithm>
#include <random>


namespace CurrentMetrics
{
    extern const Metric ReadonlyReplica;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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
    extern const char smt_drop_replica_pause_before_removal[];
    extern const char smt_join_throw_before_request[];
    extern const char smt_session_pause[];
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

/// Somebody else has changed the table at the same time. The pause keeps several of them from disturbing each other for long.
void pauseBeforeRetry(size_t retries, const LoggerPtr & log, const String & what)
{
    if (retries && retries % 10 == 0)
        LOG_WARNING(log, "Cannot remove {} after {} attempts, because the table changes at the same time. Will try again", what, retries);

    const UInt64 max_pause_ms = std::min<UInt64>(1000, 10ULL << std::min<size_t>(retries, 7));
    sleepForMilliseconds(std::uniform_int_distribution<UInt64>(1, max_pause_ms)(thread_local_rng));
}

}

SharedMergeTreeSession::SharedMergeTreeSession(
    ContextPtr context_, const StorageID & table_id, Identity identity_, Callbacks callbacks_)
    : context(std::move(context_))
    , identity(std::move(identity_))
    , callbacks(std::move(callbacks_))
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreeSession)"))
    , has_uuid(table_id.hasUUID())
    , readonly_reason(has_uuid ? "The replica has not joined yet" : no_uuid_message)
    , readonly_start_time(time(nullptr))
    , readonly_metric(CurrentMetrics::ReadonlyReplica)
{
    task = context->getSchedulePool()->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreeSession)", [this] { run(); });
    task->deactivate();
}

SharedMergeTreeSession::~SharedMergeTreeSession()
{
    stop();
}

zkutil::ZooKeeperPtr SharedMergeTreeSession::getKeeper() const
{
    return context->getDefaultOrAuxiliaryZooKeeper(identity.zookeeper_name);
}

SharedMergeTreeSession::OpenResult SharedMergeTreeSession::open(zkutil::ZooKeeper & keeper) const
{
    return SharedMergeTreeKeeper::tryOpen(keeper, identity.table_path, identity.root, identity.replica);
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
    readonly_metric.reset();
    joined = std::move(joined_);
    readonly_reason.clear();
}

void SharedMergeTreeSession::setReadonly(const String & reason, bool can_read)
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
    }
    callbacks.deactivate(can_read);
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
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::create");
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
    bool created = false;
    if (unfinished->table)
        created = unfinished->table->resolveCreate(keeper, unfinished->creation);
    else
        unfinished->creation.cancel(keeper);
    LOG_INFO(log, "The interrupted creation of the table {} at {} {}",
        unfinished->creation.incarnation(), identity.table_path, created ? "had succeeded" : "had no effect");

    /// Only a refusal, or a request that was never sent, allows to delete the object. Otherwise the table can have existed,
    /// even if Keeper does not show it: a Keeper that was restored from an older snapshot has lost it, and its recovery
    /// needs the object.
    if (unfinished->object && unfinished->creation.wasRefused())
        definition.remove_table_object(*unfinished->object);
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
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", describeForeignPath(*keeper, identity.table_path));
            case SharedMergeTreeKeeper::OpenState::Damaged:
                std::rethrow_exception(opened.error);
        }

        callbacks.check_table(opened);

        const bool is_foreign = opened.member && !belongsTo(*opened.member, identity);
        if (opened.member && !is_foreign && !mayTakeBack(opened.member->epoch))
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS, "{}", describeOtherOwner(*keeper, *opened.table, opened.member->epoch));
        if (is_foreign && opened.member_active)
            throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                "Replica {} of the table at {} already exists and is active. It belongs to the server {}. "
                "If that server is gone, repeat the query after its session in Keeper has expired",
                identity.replica, identity.table_path, opened.member->server);

        try
        {
            /// Nobody closes an epoch while its owner is connected, so a closed one needs no wait.
            std::optional<SharedMergeTreeKeeper::Observation> observation;
            if (is_foreign && opened.member_open)
            {
                const auto timeout_ms = SharedMergeTreeKeeper::observationTimeoutMs(keeper->getSessionTimeoutMS(), opened.member_session_timeout_ms);
                LOG_INFO(log, "Replica {} of the table at {} is not connected. Will take its name if it does not connect within {} ms",
                    identity.replica, identity.table_path, timeout_ms);
                if (!staysInactive(*keeper, *opened.table, opened.member->epoch, timeout_ms, check_cancelled))
                    throw Exception(ErrorCodes::REPLICA_ALREADY_EXISTS,
                        "Replica {} of the table at {} already exists, and its owner has connected again", identity.replica, identity.table_path);
                observation = opened.observation;
            }

            const auto mode = is_foreign ? JoinMode::TakeOverInactive : JoinMode::Create;
            join(keeper, std::move(opened), mode, observation);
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
    /// The session belongs to the whole server, so the reservation would stay as long as the server runs. From now on an
    /// exception leaves it to `resolve`.
    unfinished.emplace(SharedMergeTreeKeeper::reserveIncarnation(keeper, identity.root, root_id));

    TableMarker marker;
    marker.incarnation = unfinished->creation.incarnation();
    marker.root = identity.root;
    marker.root_id = root_id;
    marker.shards = definition.shards;

    auto registry = definition.location;
    registry.table_path = identity.table_path;
    registry.incarnation = marker.incarnation;
    registry.root_id = marker.root_id;
    registry.shards = marker.shards;

    /// Throws if the path is not allowed.
    unfinished->table = std::make_unique<SharedMergeTreeKeeper>(marker, registry);
    const auto & table = *unfinished->table;

    /// The author of this entry never joins. The multi records its epoch as closed.
    LogEntry entry;
    entry.type = "create";
    entry.epoch = table.newEpoch(keeper);
    entry.id = AttemptID{entry.epoch, 'f', 0}.toString();
    entry.replica = identity.replica;
    entry.created = time(nullptr);
    entry.metadata = definition.metadata;
    entry.columns = definition.columns;
    entry.metadata_version = 0;

    auto & object = unfinished->object.emplace();
    object.incarnation = marker.incarnation;
    object.table_path = identity.table_path;
    object.root = marker.root;
    object.root_id = marker.root_id;
    object.shards = marker.shards;
    object.created = entry.created;

    /// An incarnation is sent to Keeper only once. The next attempt takes a new one.
    LOG_DEBUG(log, "Creating the table {} at {}", marker.incarnation, identity.table_path);
    definition.write_table_object(object);
    try
    {
        table.createTable(keeper, entry, unfinished->creation);
    }
    catch (const Coordination::Exception & e)
    {
        if (!Coordination::isUserError(e.code))
            throw;
        LOG_DEBUG(log, "The path {} has changed while the table was created, will look again: {}", identity.table_path, e.displayText());
        return;
    }
    unfinished.reset();
}

bool SharedMergeTreeSession::staysInactive(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, UInt64 timeout_ms,
    const std::function<void()> & check_cancelled)
{
    auto event = std::make_shared<Poco::Event>();
    Stopwatch watch;
    for (UInt64 elapsed_ms = 0; elapsed_ms < timeout_ms; elapsed_ms = watch.elapsedMilliseconds())
    {
        check_cancelled();
        if (keeper.exists(table.activePath(epoch), nullptr, event))
            return false;
        event->tryWait(std::min<UInt64>(1000, timeout_ms - elapsed_ms));
    }
    return true;
}

void SharedMergeTreeSession::join(
    const zkutil::ZooKeeperPtr & keeper, OpenResult opened, JoinMode mode, std::optional<SharedMergeTreeKeeper::Observation> observation)
{
    std::shared_ptr<const SharedMergeTreeKeeper> table = std::move(opened.table);

    const auto epoch = table->newEpoch(*keeper);

    const Replica owner{epoch, identity.server, identity.table_uuid, {}};
    Epoch record;
    record.replica = identity.replica;
    record.server = identity.server;
    record.host = identity.host;
    record.created = time(nullptr);
    record.session_timeout_ms = keeper->getSessionTimeoutMS();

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
    confirmed = table->join(*keeper, owner, record, mode, close ? &*close : nullptr, observation);
    result->epoch = *confirmed;
    result->table = table;

    /// The node lives as long as the epoch. A new session does not find the watch, but it always joins again.
    if (!keeper->existsWatch(table->epochPath(epoch), nullptr, task->getWatchCallback()))
        throw Coordination::Exception::fromPath(Error::ZNONODE, table->epochPath(epoch));

    /// The position exists from now on, so a replica of an idle table does not hold back the cleaning of the log.
    Position position;
    position.writes = 1;
    position.applied = callbacks.load(*result);
    keeper->multi({
        table->checkEpoch(result->epoch),
        zkutil::makeSetRequest(table->positionPath(epoch), serializeRecord(position), 0)});

    fiu_do_on(FailPoints::smt_create_table_throw_after_join,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the epoch of the replica was created");
    });

    callbacks.activate(result);
    /// The name never goes back to an earlier epoch.
    UnorderedSetWithMemoryTracking<String> only_this_epoch{epoch};
    own_epochs.swap(only_this_epoch);
    found_epoch.clear();
    setJoined(std::move(result));
    success = true;
    LOG_INFO(log, "Replica {} has joined the table at {} with the epoch {}", identity.replica, identity.table_path, epoch);
}

bool SharedMergeTreeSession::mayTakeBack(const String & epoch)
{
    if (own_epochs.empty() && found_epoch.empty())
        found_epoch = epoch;
    return epoch == found_epoch || own_epochs.contains(epoch);
}

String SharedMergeTreeSession::describeOtherOwner(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch) const
{
    String data;
    String host = "unknown";
    if (keeper.tryGet(table.epochPath(epoch), data))
        host = parseRecord<Epoch>(data).host;

    return fmt::format(
        "The name {} in the table at {} was taken by another process with the same server UUID and table UUID, on the host {}. "
        "A copy of a server needs its own server UUID. This replica does not take the name back, "
        "because the two would close each other's epoch forever. To take it, restart this server or attach the table again",
        identity.replica, identity.table_path, host);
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
            return fmt::format(
                "There is no table at {} in Keeper. Nothing is created there, because Keeper can have lost its data", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Dropping:
            return fmt::format("The table at {} is being dropped. DROP TABLE finishes this", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Recovery:
            return fmt::format("The table at {} is being recovered, which this version does not support", identity.table_path);
        case SharedMergeTreeKeeper::OpenState::Foreign:
            return describeForeignPath(*keeper, identity.table_path);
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
    if (!mayTakeBack(opened.member->epoch))
        return describeOtherOwner(*keeper, *opened.table, opened.member->epoch);

    callbacks.check_table(opened);
    join(keeper, std::move(opened), JoinMode::Attach);
    return {};
}

void SharedMergeTreeSession::schedule()
{
    task->schedule();
}

void SharedMergeTreeSession::run()
{
    FailPointInjection::pauseFailPoint(FailPoints::smt_session_pause);
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::run");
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

        /// As long as the epoch is open, the parts that it can see are not deleted. An expired session does not close it.
        if (current && current->keeper->expired())
            setReadonly("The session in Keeper has expired", /*can_read=*/ true);
        else if (current)
            setReadonly("The epoch of the replica was closed", /*can_read=*/ false);

        if (auto reason = attach())
        {
            LOG_ERROR(log, "The table stays in readonly mode: {}", *reason);
            setReadonly(*reason, /*can_read=*/ false);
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
        catch (...) /// Ok: only the type matters here.
        {
        }

        setReadonly(reason, /*can_read=*/ retry);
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
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::stop");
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
    setReadonly("The table is shut down", /*can_read=*/ true);
    removeLivenessNode(*current->keeper, *current->table, current->epoch);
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

bool SharedMergeTreeSession::waitForDisconnect(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, UInt64 timeout_ms,
    const std::function<void()> & check_cancelled)
{
    auto event = std::make_shared<Poco::Event>();
    Stopwatch watch;
    while (keeper.exists(table.activePath(epoch), nullptr, event))
    {
        check_cancelled();
        const auto elapsed_ms = watch.elapsedMilliseconds();
        if (elapsed_ms >= timeout_ms)
            return false;
        event->tryWait(std::min<UInt64>(1000, timeout_ms - elapsed_ms));
    }
    return true;
}

bool SharedMergeTreeSession::removeMember(const String & replica, const std::function<void()> & check_cancelled)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSession::removeMember");
    using RemoveResult = SharedMergeTreeKeeper::RemoveResult;

    const auto current = getJoined();
    std::optional<String> epoch;
    size_t retries = 0;
    while (true)
    {
        check_cancelled();
        const auto opened = SharedMergeTreeKeeper::tryOpen(*current->keeper, identity.table_path, identity.root, replica);
        if (opened.state != SharedMergeTreeKeeper::OpenState::Table || opened.table->getMarker().incarnation != current->table->getMarker().incarnation)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table at {} is not the one that this replica has joined", identity.table_path);
        if (!opened.member)
            return false;

        /// The epoch is a part of the request, so if somebody takes the name now, nothing happens to the new owner. The
        /// statement was not about that one, so it does not go on with it either.
        if (!epoch)
            epoch = opened.member->epoch;
        else if (*epoch != opened.member->epoch)
            throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED,
                "Did not drop the replica {} of the table at {}, because its name was taken again in the meantime", replica, identity.table_path);

        FailPointInjection::pauseFailPoint(FailPoints::smt_drop_replica_pause_before_removal);

        const auto entry = closeEntry(current->epoch.epoch, next_fence.fetch_add(1), opened.member->epoch);
        switch (current->table->removeMember(*current->keeper, replica, opened.member->epoch, entry, &current->epoch))
        {
            case RemoveResult::Retry:
            case RemoveResult::NotFound:
                /// Look again: either the name is gone, or it has another epoch.
                pauseBeforeRetry(retries++, log, fmt::format("the replica {} of the table at {}", replica, identity.table_path));
                continue;
            case RemoveResult::Active:
                throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Cannot drop the replica {} of the table at {}, because it is active", replica, identity.table_path);
            case RemoveResult::Removed:
                return true;
        }
    }
}

void SharedMergeTreeSession::leave(const std::function<void()> & check_cancelled)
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

    auto keeper = getKeeper();
    bool had_connection = false;
    std::optional<SharedMergeTreeKeeper::Observation> observation;
    size_t retries = 0;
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

        const auto & epoch = opened.member->epoch;
        const Replica owner{epoch, identity.server, identity.table_uuid, {}};
        DropResult result;
        if (own_epochs.contains(epoch))
        {
            result = opened.table->dropReplica(
                *keeper, identity.replica, owner, closeEntry(epoch, next_fence.fetch_add(1), epoch), DropAuthor::OwnEpoch);
        }
        else
        {
            /// After a restart, this process does not know its epoch, and the identity shows whose name it is. But a copy of
            /// this server has the same identity, and dropping the table here must not drop it there. The copy has the name
            /// if the epoch is not the one of the first look, because a name never goes back to an earlier epoch, or if the
            /// owner of the epoch lives. If the epoch was closed, nobody uses it.
            bool is_copy = !mayTakeBack(epoch) || (opened.member_open && observation && observation != opened.observation);
            if (!is_copy && opened.member_open && !observation)
            {
                if (opened.member_active)
                {
                    /// It can also be the session of this server from before the restart. That one expires and never comes back.
                    const auto timeout_ms = std::max<UInt64>(keeper->getSessionTimeoutMS(), opened.member_session_timeout_ms);
                    is_copy = std::exchange(had_connection, true) || !waitForDisconnect(*keeper, *opened.table, epoch, timeout_ms, check_cancelled);
                    if (!is_copy)
                        continue;
                }
                else
                {
                    const auto timeout_ms = SharedMergeTreeKeeper::observationTimeoutMs(keeper->getSessionTimeoutMS(), opened.member_session_timeout_ms);
                    is_copy = !staysInactive(*keeper, *opened.table, epoch, timeout_ms, check_cancelled);
                    observation = opened.observation;
                }
            }
            if (is_copy)
            {
                LOG_INFO(log, "Another process with the same UUIDs has the name {} at {}, with the epoch {}, so nothing in Keeper is changed",
                    identity.replica, identity.table_path, epoch);
                return;
            }
            result = opened.table->dropReplica(
                *keeper, identity.replica, owner, closeEntry(opened.table->newEpoch(*keeper), 0, epoch), DropAuthor::FreshEpoch, observation);
        }

        switch (result)
        {
            case DropResult::NotOwner:
            case DropResult::Active:
            case DropResult::Retry:
                pauseBeforeRetry(retries++, log, fmt::format("the replica {} of the table at {}", identity.replica, identity.table_path));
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
