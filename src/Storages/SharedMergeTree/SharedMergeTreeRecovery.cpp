#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Storages/StorageSharedMergeTree.h>
#include <base/sleep.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_drop_table_throw_before_end[];
    extern const char smt_recovery_task_pause[];
    extern const char smt_recovery_client_repeats_write[];
    extern const char smt_recovery_throw_before_position[];
    extern const char smt_recovery_write_base_always[];
    extern const char smt_recovery_base_limit_is_ten_entries[];
    extern const char smt_recovery_pause_before_base[];
    extern const char smt_recovery_pause_in_comparison[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_recovery_period_seconds;
}

using namespace SharedMergeTree;

namespace
{

/// A delta is written with a single request, which has a limit of size. A larger one would be refused each time.
constexpr size_t max_bytes_in_delta = 8 * 1024 * 1024;
/// The operator waits as many periods before a recovery, see "Operator procedure" in `RECOVERY.md`.
constexpr UInt64 periods_between_looks = 10;
/// An operator waits for five minutes before a recovery, whatever the period of the table is: it is a local setting, and nobody knows it any
/// more when Keeper and all servers are lost. One minute is left for the object that shows that the old side is alive, which can be older
/// than the last look.
constexpr UInt64 max_ms_between_looks = 240'000;
/// A recovery reads the newest state and all deltas after it. So there is a new state after this number of deltas, or after as many entries
/// as a tenth of the parts, but not after a few entries of a small table.
constexpr size_t max_deltas_after_base = 1000;
constexpr size_t min_entries_before_base = 1000;
/// Then another replica can write the next one, if there is one.
constexpr Int32 deltas_of_one_writer = 20;
/// All of them are in memory. After a base that nobody could write for a long time, several ones follow each other.
constexpr size_t max_deltas_in_base = 10'000;
/// If the setting is 0 on this server, but the table was created with recovery.
constexpr UInt64 default_period_seconds = 30;
constexpr UInt64 min_retry_ms = 50;
constexpr UInt64 max_retry_ms = 5'000;
/// A query that has failed waits for the reason.
constexpr UInt64 max_ms_of_explanation = 10'000;

const String replaced_reason
    = "The table was recovered in another Keeper, and everything goes on there. Here it can only be read and dropped";

constexpr auto lost_log_entry_advice
    = "Nothing that comes after it gets into the object storage any more, see \"An entry of the log is missing\" in `RUNBOOK.md`";

/// `SYSTEM RESTORE REPLICA` shows it too, because it can do nothing as long as Keeper has the nodes of the table.
constexpr auto lost_entries_advice
    = "The table has to be recovered from the object storage, and that is only possible if Keeper does not have it any more: start Keeper "
      "without data, then use SYSTEM RESTORE REPLICA. Tables that were created without recovery are lost by that";

bool startsWith(const VectorWithMemoryTracking<Delta::Entry> & entries, const VectorWithMemoryTracking<Delta::Entry> & prefix)
{
    return entries.size() >= prefix.size()
        && std::equal(prefix.begin(), prefix.end(), entries.begin(),
            [](const auto & left, const auto & right) { return left.number == right.number && left.text == right.text; });
}

/// Another thread can have begun later.
void raiseTo(std::atomic<UInt64> & time_ns, UInt64 value)
{
    UInt64 last = time_ns;
    while (last < value && !time_ns.compare_exchange_weak(last, value))
        ;
}

String describeEntry(const VectorWithMemoryTracking<Delta::Entry> & entries, const VectorWithMemoryTracking<Delta::Entry> & found)
{
    for (size_t i = 0; i < entries.size(); ++i)
    {
        if (i >= found.size())
            return fmt::format("The object storage has the log entry {}, but Keeper does not have it", entries[i].number);
        if (entries[i].number != found[i].number || entries[i].text != found[i].text)
            return fmt::format("The log entry {} in Keeper is not the one in the object storage", entries[i].number);
    }
    return "The log in Keeper does not go on from where the object storage does";
}

}

ThreadGroupPtr SharedMergeTreeRecovery::makeStoppableGroup(const ContextPtr & context, std::function<void()> check)
{
    const auto parent = CurrentThread::getGroup();
    auto group = parent ? ThreadGroup::createNested(parent) : ThreadGroup::createWithoutQueryContext(context);
    auto is_stopped = [check]
    {
        try
        {
            check();
            return false;
        }
        catch (...) // Ok: whoever has begun the request finds out by itself
        {
            return true;
        }
    };
    group->setQueryCancellationPredicates(std::move(is_stopped), std::move(check));
    return group;
}

SharedMergeTreeRecovery::SharedMergeTreeRecovery(StorageSharedMergeTree & storage_, const StorageID & table_id, const ContextPtr & context)
    : storage(storage_)
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreeRecovery)"))
{
    task = context->getSchedulePool()->createTask(
        table_id, table_id.getFullTableName() + " (SharedMergeTreeRecovery)", [this]
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_recovery_task_pause);
        run();
    });
    /// `check` schedules it already during a `CREATE`. If that is refused, the session is destroyed before this task.
    task->deactivate();
    base_task = context->getSchedulePool()->createTask(
        table_id, table_id.getFullTableName() + " (SharedMergeTreeRecovery, base)", [this] { runForBase(); });
    base_task->deactivate();
}

SharedMergeTreeRecovery::~SharedMergeTreeRecovery()
{
    stop();
}

void SharedMergeTreeRecovery::start()
{
    stopped = false;
    base_task->activate();
    task->activate();
    if (generation)
        task->schedule();
}

void SharedMergeTreeRecovery::stop()
{
    stopped = true;
    task->deactivate();
    base_task->deactivate();
}

UInt64 SharedMergeTreeRecovery::getPeriodMs() const
{
    const UInt64 seconds = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_recovery_period_seconds];
    return 1000 * std::min<UInt64>(seconds ? seconds : default_period_seconds, 86400);
}

std::optional<SharedMergeTreeRecovery::Problem> SharedMergeTreeRecovery::compare(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid, std::optional<Compared> & compared,
    const ComparisonStart * start) const
{
    if (start && !start->objects)
    {
        /// The statement has written the first state itself, and has created the table with it.
        compared = {
            .generation = start->recovery.generation,
            .position = start->recovery.position,
            .version = start->recovery_version,
            .base_position = start->recovery.position,
            .deltas_after_base = 0,
            .look_ns = start->look_ns,
            .damaged = {}};
        return {};
    }

    while (true)
    {
        /// What was read ahead only fits to this read of Keeper, so the next round begins without it.
        const auto * ahead = std::exchange(start, nullptr);
        const auto objects = ahead ? *ahead->objects : storage.getRecoveryObjects(table.getMarker().incarnation);
        const auto read = ahead
            ? SharedMergeTreeKeeper::RecoveryLog{.recovery = ahead->recovery, .version = ahead->recovery_version, .entries = {}}
            : table.readRecoveryLog(keeper, marker_czxid, /*max_bytes=*/ 0, /*last_entry=*/ 0);
        if (read.is_replaced)
            return Problem{.reason = replaced_reason, .is_replaced = true};
        /// Nobody can join such a table, so the caller reports it.
        if (read.recovery.state != "on")
            return {};

        const UInt64 now_ns = ahead ? ahead->look_ns : clock_gettime_ns();
        if (const auto end = objects.tryRead<GenerationEnd>(getGenerationEndName(read.recovery.generation)))
        {
            if (end->decision != "closed")
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The recovery of the table is on, but its generation {} is {}",
                    read.recovery.generation, end->decision);
            table.setReplaced(keeper, marker_czxid, read.recovery.generation);
            continue;
        }

        auto chain = readRecoveryChainEnd(objects, read.recovery.generation, read.recovery.position);
        /// If the table was not only dropped but also cleaned, nothing else is left.
        const bool has_end = chain ? chain->has_end : objects.tryRead<IncarnationEnd>(incarnation_end_name).has_value();
        if (!chain && !has_end)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The object storage does not have the beginning of the generation {}, "
                "although the recovery of the table is on", read.recovery.generation);

        FailPointInjection::pauseFailPoint(FailPoints::smt_recovery_pause_in_comparison);
        /// Only what Keeper shows after the end of the chain was seen proves that something is missing.
        keeper.sync(table.tablePath());
        const auto last_entry = !chain || chain->entries.empty() ? read.recovery.position : chain->entries.back().number;
        const auto found = table.readRecoveryLog(keeper, marker_czxid, max_bytes_in_delta, last_entry);
        if (found.is_replaced)
            continue;
        /// Under load there is always a new position, so to read everything again after each one would never end.
        if (found.version != read.version
            && (has_end || found.version < read.version || !moveRecoveryChainEnd(*chain, read.recovery, found.recovery)))
            continue;
        const auto & recovery = found.recovery;

        /// In the Keeper in which it was dropped, the table was not there any more before `end` was written.
        if (has_end)
            return Problem{.reason = fmt::format(
                "The object storage says that the table {} was dropped or recovered, but Keeper still has it, for example because it was "
                "restored from an older snapshot. Whatever is written now would be lost, because the table cannot be recovered again",
                table.getMarker().incarnation), .is_keeper_behind = true};
        /// If the object that has it is damaged, only the next delta can tell. The position is right in any case.
        const bool is_id_known = !chain->damaged || !chain->id.empty();
        if (is_id_known && chain->id != *recovery.id)
            return Problem{.reason = fmt::format(
                "Keeper does not have everything that it has confirmed before, for example because it was restored from an older "
                "snapshot. According to Keeper, the object storage has the log up to the entry {} with the id {}, but it does not. {}",
                recovery.position, *recovery.id, lost_entries_advice), .is_keeper_behind = true};
        if (!startsWith(found.entries, chain->entries))
            return Problem{.reason = fmt::format(
                "Keeper does not have everything that it has confirmed before, for example because it was restored from an older "
                "snapshot. {}. {}", describeEntry(chain->entries, found.entries), lost_entries_advice), .is_keeper_behind = true};

        compared = {
            .generation = recovery.generation,
            .position = recovery.position,
            .version = found.version,
            .base_position = chain->beginning,
            .deltas_after_base = chain->deltas,
            .look_ns = now_ns,
            .damaged = chain->damaged};
        return {};
    }
}

std::optional<SharedMergeTreeRecovery::Problem> SharedMergeTreeRecovery::check(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid, const ComparisonStart * start)
{
    if (!table.hasRecovery())
    {
        was_checked = true;
        return {};
    }

    std::optional<Problem> result;
    try
    {
        std::optional<Compared> compared;
        result = compare(keeper, table, marker_czxid, compared, start);
        if (compared)
        {
            /// The table exists, and this replica has not committed anything yet.
            if (!start)
                writeIndexEntry(table.tablePath(), table.getMarker().incarnation);

            last_look_ns = compared->look_ns;
            last_look_for_end_ns = compared->look_ns;
            base_position = compared->base_position;
            deltas_after_base = compared->deltas_after_base;
            counted_version = compared->version;
            {
                std::lock_guard lock(checked_mutex);
                if (checked_incarnation != table.getMarker().incarnation)
                {
                    damaged_object.clear();
                    damaged_since_ms = 0;
                }
                checked_incarnation = table.getMarker().incarnation;
                position = compared->position;
            }
            if (compared->damaged)
            {
                setDamagedObject(compared->damaged->name);
                LOG_ERROR(log, "The table can be used, but not recovered if Keeper loses its data, because an object is damaged: {}",
                    compared->damaged->error);
            }
            generation = compared->generation;
            was_checked = true;
            storage.showSignOfLife();
        }
    }
    catch (const Coordination::Exception &)
    {
        throw;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot compare the log of the table with the object storage, will try again");
        /// The object storage can answer again at any time. Until then, nothing could be inserted anyway. But a damaged object stays.
        return Problem{
            .reason = fmt::format("The log of the table cannot be compared with the object storage: {}", getCurrentExceptionMessage(false)),
            .ends_by_itself = getCurrentExceptionCode() != ErrorCodes::CORRUPTED_DATA};
    }
    has_problem = false;
    if (!result && generation)
    {
        /// Also after a restart: then nobody knows how the statement has ended.
        may_lack_join = true;
        task->schedule();
    }
    return result;
}

void SharedMergeTreeRecovery::writeIndexEntry(const String & table_path, const String & incarnation)
{
    if (indexed_incarnation == incarnation)
        return;
    storage.getRecoveryIndex(table_path).write(incarnation, RecoveryIndexEntry{table_path, {}});
    indexed_incarnation = incarnation;
}

std::optional<String> SharedMergeTreeRecovery::finishDroppedTable(
    const zkutil::ZooKeeperPtr & keeper, const SharedMergeTreeKeeper & table, Int64 dropping_czxid,
    const std::function<void()> & check_cancelled) const
{
    if (!table.hasRecovery())
        return {};
    /// A `CREATE` that finishes the drop can have another disk, and nobody would find the end there.
    storage.checkObjectStorage(table);
    const auto find_older_keeper = [&]() -> std::optional<String>
    {
        const auto problem = storage.proveKeeper(keeper, table, check_cancelled);
        if (problem && !problem->is_keeper_behind)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "{}", problem->reason);
        return problem ? std::make_optional(problem->reason) : std::nullopt;
    };
    return writeEndOfDroppedTable(
        *keeper, table, dropping_czxid, storage.getRecoveryObjects(table.getMarker().incarnation), find_older_keeper, check_cancelled);
}

std::optional<String> SharedMergeTreeRecovery::writeEndOfDroppedTable(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 dropping_czxid, const SharedMergeTreeRecoveryObjects & objects,
    const std::function<std::optional<String>()> & find_older_keeper, const std::function<void()> & check_cancelled)
{
    using LogOf = SharedMergeTreeKeeper::LogOf;
    const auto & incarnation = table.getMarker().incarnation;
    const auto log = getLogger("SharedMergeTreeRecovery");
    auto decide = [&](const IncarnationEnd & end) -> std::optional<String>
    {
        if (!end.successor)
            return {};
        LOG_WARNING(log, "The dropped table {} was recovered as {}, so its nodes at {} and its objects stay",
            incarnation, *end.successor, table.tablePath());
        return "was recovered in another place";
    };
    /// Then the deltas can be deleted already, and nobody would delete another one.
    if (const auto end = objects.tryRead<IncarnationEnd>(incarnation_end_name))
        return decide(*end);

    /// Others can still have the table, although Keeper does not know them.
    auto keep = [&](const String & evidence)
    {
        LOG_WARNING(log, "Keeper does not have everything about the dropped table {} that it has confirmed before. {}. So its nodes at {} and "
            "its objects stay, and it can be recovered from the object storage", incarnation, evidence, table.tablePath());
        return fmt::format("is newer in the object storage than in Keeper ({})", evidence);
    };
    if (const auto evidence = find_older_keeper())
        return keep(*evidence);
    while (true)
    {
        check_cancelled();
        auto read = table.readRecoveryLog(keeper, dropping_czxid, max_bytes_in_delta, /*last_entry=*/ {}, LogOf::DroppedTable);
        if (read.is_removed)
            return {};
        const auto name = getDeltaName(read.recovery.generation, read.recovery.position);
        if (read.entries.empty())
        {
            /// Whoever has written a delta after the last entry has read it from Keeper.
            if (const auto delta = read.is_replaced ? std::nullopt : objects.tryRead<Delta>(name))
                return keep(describeEntry(delta->entries, {}));
            if (!read.is_replaced)
            {
                /// If many entries are lost, the end of the log looks the same, and the table would come back without them. The entry of the drop
                /// itself shows that, too.
                const Int64 next = read.recovery.position + 1;
                if (const auto found = table.findEntryAfter(keeper, read.recovery.position); found && found->number != next)
                {
                    /// These were several requests. Somebody else can have gone on with this meanwhile.
                    const auto again
                        = table.readRecoveryLog(keeper, dropping_czxid, /*max_bytes=*/ 0, /*last_entry=*/ 0, LogOf::DroppedTable);
                    if (again.is_removed || again.version != read.version)
                        continue;
                    throw LostLogEntryException(ErrorCodes::CORRUPTED_DATA,
                        "The log entry {} is missing, but {} exists", table.logPath(next), table.logPath(found->number));
                }
            }
            break;
        }

        const Delta own{*read.recovery.id, std::move(read.entries), {}};
        const auto delta = objects.writeOnce(name, own);
        if (delta.from_id != own.from_id)
            return keep(fmt::format("{} begins after the entry {}, and in Keeper it is {}", name, delta.from_id, own.from_id));
        if (!startsWith(own.entries, delta.entries))
        {
            /// Another server can have read more entries in one delta.
            const auto found = table.readRecoveryLog(
                keeper, dropping_czxid, max_bytes_in_delta, delta.entries.back().number, LogOf::DroppedTable);
            if (found.is_removed)
                return {};
            if (found.version != read.version)
                continue;
            if (!startsWith(found.entries, delta.entries))
                return keep(describeEntry(delta.entries, found.entries));
        }
        const auto last = delta.entries.back().number;
        /// If somebody else was faster, the next read shows it.
        table.advanceRecovery(keeper, dropping_czxid, read, last, parseRecord<LogEntry>(delta.entries.back().text).id, LogOf::DroppedTable);
    }

    fiu_do_on(FailPoints::smt_drop_table_throw_before_end,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before the end of the dropped table {} is written", incarnation);
    });

    return decide(objects.writeOnce(
        incarnation_end_name, IncarnationEnd{.decision = "dropped", .root_id = table.getMarker().root_id, .successor = {}, .extensions = {}}));
}

void SharedMergeTreeRecovery::throwReplaced()
{
    has_problem = true;
    storage.session->schedule();
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "{}", replaced_reason);
}

void SharedMergeTreeRecovery::throwLostEntries(const String & evidence)
{
    has_problem = true;
    storage.session->schedule();
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Keeper does not have everything that it has confirmed before. {}", evidence);
}

void SharedMergeTreeRecovery::look(const Joined & current)
{
    const UInt64 now_ns = clock_gettime_ns();
    const auto objects = storage.getRecoveryObjects(current.table->getMarker().incarnation);
    if (const auto end = objects.tryRead<GenerationEnd>(getGenerationEndName(generation)))
    {
        if (end->decision != "closed")
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The recovery of the table is on, but its generation {} is {}",
                generation.load(), end->decision);
        LOG_ERROR(log, "Somebody is recovering this table in another Keeper, so all its replicas stop here");
        current.table->setReplaced(*current.keeper, current.epoch.marker_czxid, generation);
        throwReplaced();
    }
    raiseTo(last_look_ns, now_ns);
}

void SharedMergeTreeRecovery::lookForEnd(const Joined & current)
{
    const UInt64 now_ns = clock_gettime_ns();
    const auto end = storage.getRecoveryObjects(current.table->getMarker().incarnation).tryRead<IncarnationEnd>(incarnation_end_name);
    if (end)
        throwLostEntries(fmt::format("The object storage says that the table was {}",
            end->successor ? "recovered as " + *end->successor : "dropped"));
    raiseTo(last_look_for_end_ns, now_ns);
}

void SharedMergeTreeRecovery::lookBeforeCommit()
{
    if (!generation)
        return;
    const UInt64 max_age_ms = std::min(periods_between_looks * getPeriodMs(), max_ms_between_looks);
    const UInt64 now_ns = clock_gettime_ns();
    const auto is_recent = [&](UInt64 look_ns) { return look_ns >= now_ns || now_ns - look_ns < max_age_ms * 1'000'000; };
    /// Not together with the other one: each delta comes with a look for the end of the generation, so that one is always recent under steady inserts.
    const bool must_look_for_end = !is_recent(last_look_for_end_ns);
    const bool must_look = !is_recent(last_look_ns);
    if (!must_look && !must_look_for_end && !has_problem)
        return;
    const auto current = storage.session->tryGetJoined();
    if (!current || has_problem)
        throw Coordination::Exception(Coordination::Error::ZSESSIONEXPIRED,
            "Nothing can be committed before the table was compared with the object storage in the next session");
    if (must_look_for_end)
        lookForEnd(*current);
    if (must_look)
        look(*current);
}

void SharedMergeTreeRecovery::lookBeforeDeletion(const Joined & current)
{
    storage.checkMarks(current);
    if (!current.table->hasRecovery())
        return;
    lookForEnd(current);
    look(current);
}

std::optional<String> SharedMergeTreeRecovery::findForeignDeletion(const Joined & current, const std::function<void()> & check_cancelled)
{
    if (!current.table->hasRecovery())
        return {};
    /// Many parts can ask at once, and the session finds out the rest.
    if (has_problem)
        return "Keeper and the object storage do not say the same about the table any more, see `zookeeper_exception` in `system.replicas`";

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeRecovery::findForeignDeletion");
    if (current.keeper->exists(current.table->replacedPath()))
        return replaced_reason;
    const auto check = [check_cancelled, watch = Stopwatch()]
    {
        check_cancelled();
        if (watch.elapsedMilliseconds() >= max_ms_of_explanation)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The object storage has not answered for {} seconds", max_ms_of_explanation / 1000);
    };
    const ThreadGroupSwitcher switcher(
        makeStoppableGroup(storage.getContext(), check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
    try
    {
        lookForEnd(current);
        if (!generation)
            throw Exception(ErrorCodes::ABORTED, "The table was not compared with the object storage yet");
        look(current);
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY)
            throw;
        return e.message();
    }
    return {};
}

void SharedMergeTreeRecovery::compareBeforeSweep(const Joined & current)
{
    if (!current.table->hasRecovery())
        return;
    std::optional<Compared> compared;
    if (const auto problem = compare(*current.keeper, *current.table, current.epoch.marker_czxid, compared))
    {
        has_problem = true;
        storage.session->schedule();
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The objects that seem to belong to nobody stay. {}", problem->reason);
    }
    if (!compared)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The recovery of the table is not on, so the objects that seem to belong to nobody stay");
    if (compared->damaged)
        setDamagedObject(compared->damaged->name);
    std::lock_guard lock(checked_mutex);
    if (!damaged_object.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The objects that seem to belong to nobody stay, because the object {} of the recovery is damaged", damaged_object);
}

void SharedMergeTreeRecovery::countDeltas(Int32 version)
{
    Int32 counted = counted_version;
    while (counted < version)
    {
        if (counted_version.compare_exchange_weak(counted, version))
        {
            deltas_after_base += version - counted;
            return;
        }
    }
}

bool SharedMergeTreeRecovery::isChangeOfWriter(const String & incarnation, Int32 version)
{
    if (version % deltas_of_one_writer != 0)
        return false;
    /// Only in half of the cases. The last writer does not come first at a change, so with a change each time, two servers would give all their
    /// tables to each other again and again.
    SipHash hash;
    hash.update(incarnation);
    hash.update(version);
    return hash.get64() % 2 == 1;
}

UInt64 SharedMergeTreeRecovery::getWaitMs(UInt64 period_ms, bool is_change, bool is_last_writer, bool is_alone, UInt64 hash)
{
    const UInt64 third = std::max<UInt64>(1, period_ms / 3);
    /// The others leave the one that wrote the last delta enough time for the next one. With the same time for all, two of them that
    /// have written at once would do so again in each period, because both begin to wait when they have finished.
    if (!is_change)
        return is_last_writer ? period_ms : period_ms + third;
    /// Earlier than usual and not later, because until the next delta the newest inserts are only in Keeper.
    if (!is_last_writer)
        return std::max(period_ms, third) - third + hash % third;
    return is_alone ? period_ms : period_ms + third;
}

void SharedMergeTreeRecovery::advancePosition(const String & incarnation, Int64 new_position)
{
    std::lock_guard lock(checked_mutex);
    if (checked_incarnation == incarnation && position < new_position)
        position = new_position;
}

std::optional<Int64> SharedMergeTreeRecovery::findMissingJoin(const Joined & current) const
{
    const auto read = current.table->readRecoveryLog(*current.keeper, current.epoch.marker_czxid, max_bytes_in_delta);
    std::optional<Int64> result;
    for (const auto & entry : read.entries)
    {
        if (entry.number <= first_join_entry)
            continue;
        const auto type = parseRecord<LogEntry>(entry.text).type;
        if (type == "empty" || type == "close epoch")
            result = entry.number;
    }
    /// More than one delta is missing, and a join can be behind the entries that were read. To write all is not more work than to read all.
    if (const auto newest = storage.updater->getNewestEntry(); !read.entries.empty() && read.entries.back().number < newest)
        result = newest;
    return result;
}

bool SharedMergeTreeRecovery::writeDelta(const Joined & current, Int64 last_entry, std::optional<Int32> * seen)
{
    auto & keeper = *current.keeper;
    const auto & table = *current.table;
    const auto marker_czxid = current.epoch.marker_czxid;

    auto read = table.readRecoveryLog(keeper, marker_czxid, max_bytes_in_delta, /*last_entry=*/ {}, SharedMergeTreeKeeper::LogOf::Table,
        SharedMergeTreeKeeper::ExpectedRecoveryLog{.position = position, .last_entry = last_entry});
    if (read.is_replaced)
        throwReplaced();
    if (read.recovery.state != "on" || read.recovery.generation != generation)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The recovery of the table is {} in the generation {} instead of on in {}",
            read.recovery.state, read.recovery.generation, generation.load());
    position = read.recovery.position;
    countDeltas(read.version);
    /// Another replica has written a delta, and no entry has come since that would have shown it.
    if (seen && std::exchange(*seen, read.version) != read.version)
        return false;
    if (read.entries.empty())
        return false;

    const auto name = getDeltaName(read.recovery.generation, read.recovery.position);
    const Delta own{*read.recovery.id, std::move(read.entries), {}};
    while (true)
    {
        /// What the S3 client does while the object storage refuses the request.
        bool is_refused = false;
        fiu_do_on(FailPoints::smt_recovery_client_repeats_write, { is_refused = true; });
        if (!is_refused)
            break;
        if (CurrentThread::get().isQueryCanceled())
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure to write {}", name);
        sleepForMilliseconds(100);
    }
    const auto delta = storage.getRecoveryObjects(table.getMarker().incarnation).writeOnce(name, own);
    if (delta.from_id != own.from_id || delta.entries.size() != own.entries.size() || !startsWith(delta.entries, own.entries))
    {
        /// Another replica was faster. It can have seen more entries than this one, or fewer, but not others.
        keeper.sync(table.tablePath());
        const auto found = table.readRecoveryLog(keeper, marker_czxid, max_bytes_in_delta, delta.entries.back().number);
        if (found.is_replaced)
            throwReplaced();
        if (found.version != read.version)
            return true;
        if (delta.from_id != own.from_id)
            throwLostEntries(fmt::format("{} begins after the entry {}, and in Keeper it is {}", name, delta.from_id, own.from_id));
        if (!startsWith(found.entries, delta.entries))
            throwLostEntries(describeEntry(delta.entries, found.entries));
    }

    fiu_do_on(FailPoints::smt_recovery_throw_before_position,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after {} was written", name);
    });

    /// After the delta: a recovery closes the generation first and lists the deltas then. So it finds this one, or this look finds it.
    look(current);
    const auto last = delta.entries.back().number;
    if (table.advanceRecovery(keeper, marker_czxid, read, last, parseRecord<LogEntry>(delta.entries.back().text).id))
    {
        position = last;
        if (seen)
            *seen = read.version + 1;
        last_written = last;
        countDeltas(read.version + 1);
        LOG_DEBUG(log, "The object storage has the log up to the entry {}", last);
    }
    return true;
}

bool SharedMergeTreeRecovery::isBaseDue() const
{
    /// If many statements write deltas, any replica can have written the last one at this moment. So the owner does not need that.
    const Int64 beginning = base_position;
    return (last_own_base == beginning || last_written == position) && isEnoughForBase(beginning, position, deltas_after_base);
}

bool SharedMergeTreeRecovery::isEnoughForBase(Int64 beginning, Int64 end, size_t deltas) const
{
    fiu_do_on(FailPoints::smt_recovery_write_base_always,
    {
        return end > beginning;
    });
    size_t min_entries = std::max(min_entries_before_base, storage.updater->getPartsCount() / 10);
    fiu_do_on(FailPoints::smt_recovery_base_limit_is_ten_entries, { min_entries = 10; });
    const size_t factor = last_own_base == beginning ? 1 : 2;
    const auto entries = static_cast<UInt64>(std::max<Int64>(0, end - beginning));
    return entries > 0 && (deltas >= factor * max_deltas_after_base || entries >= factor * min_entries);
}

void SharedMergeTreeRecovery::writeBase(const Joined & current)
{
    const auto & incarnation = current.table->getMarker().incarnation;
    Int64 end = 0;
    {
        /// Before the names are listed. Keeper has shown this position, so it is the end of a delta, and everything up to it can be listed. Without a fixed
        /// end, this would never be ready: others can write deltas faster than one replica can follow them.
        std::lock_guard lock(checked_mutex);
        if (checked_incarnation != incarnation)
            return;
        end = position;
    }
    const auto objects = storage.getRecoveryObjects(incarnation);
    auto chain = readRecoveryChainForBase(objects, generation, end, max_deltas_in_base, [this](const BaseCandidate & candidate)
    {
        base_position = candidate.beginning;
        deltas_after_base = candidate.deltas + candidate.deltas_after_end;
        if (!isEnoughForBase(candidate.beginning, candidate.end, candidate.deltas))
            return false;
        FailPointInjection::pauseFailPoint(FailPoints::smt_recovery_pause_before_base);
        return true;
    });
    if (!chain)
    {
        LOG_DEBUG(log, "No new state is needed yet, the newest one in the object storage is at the position {}", base_position.load());
        return;
    }

    const auto read
        = current.table->readRecoveryLog(*current.keeper, current.epoch.marker_czxid, /*max_bytes=*/ 0, /*last_entry=*/ 0);
    if (read.is_replaced)
        throwReplaced();
    if (read.recovery.position < chain->position)
    {
        LOG_DEBUG(log, "No new state is written at the position {}, because this node of Keeper still has the position {}",
            chain->position, read.recovery.position);
        return;
    }

    const Stopwatch watch;
    const auto beginning = chain->beginning;
    const auto beginning_position = chain->state.position;
    const auto deltas_after_end = chain->deltas_after_end;
    const auto base = writeRecoveryBase(
        objects, std::move(*chain), read.recovery, (*storage.getSettings())[MergeTreeSetting::replicated_deduplication_window],
        storage.getDefinitionWithoutSecrets());
    if (!base)
    {
        LOG_DEBUG(log, "No new state is written, because another replica has just replaced {}", beginning);
        return;
    }
    last_own_base = base->position;
    base_position = base->position;
    deltas_after_base = deltas_after_end;
    LOG_DEBUG(log, "The object storage has the state {} of the table, written in {} ms", base->toString(), watch.elapsedMilliseconds());
    /// After the next base, the older ones are still there.
    if (const auto problem = storage.findMarksObstacle(current))
    {
        LOG_DEBUG(log, "The older states and deltas stay. {}", problem->reason);
        return;
    }
    removeReplacedRecoveryObjects(objects, generation, beginning_position, [&] { look(current); });
}

void SharedMergeTreeRecovery::checkHasNextEntry(const Joined & current, Int64 last_entry) const
{
    /// This node of Keeper can lag behind.
    current.keeper->sync(current.table->tablePath());
    if (const Int64 from = position; from < last_entry)
        current.table->checkHasEntryAfter(*current.keeper, current.epoch.marker_czxid, from, last_entry);
}

String SharedMergeTreeRecovery::rememberLostEntry(const LostLogEntryException & e)
{
    auto message = fmt::format("{}. {}", e.message(), lost_log_entry_advice);
    std::lock_guard lock(lost_entry_mutex);
    lost_entry_after = position;
    lost_entry_message = message;
    return message;
}

String SharedMergeTreeRecovery::getLostEntry() const
{
    std::lock_guard lock(lost_entry_mutex);
    return generation && lost_entry_after == position ? lost_entry_message : "";
}

void SharedMergeTreeRecovery::waitForEntry(Int64 entry, const std::function<void()> & check_cancelled)
{
    if (!generation || position >= entry)
        return;

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeRecovery::waitForEntry");
    const auto check = [&]
    {
        check_cancelled();
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The table is shut down");
    };
    size_t failures = 0;
    String last_error;
    bool is_lost = false;
    try
    {
        while (true)
        {
            check();

            std::unique_lock lock(write_mutex, std::chrono::milliseconds(100));
            if (position >= entry)
                return;
            if (!lock)
                continue;

            SharedMergeTreeSession::JoinedPtr current;
            try
            {
                /// Throws if somebody has to act first.
                current = storage.session->tryGetJoinedForInsert();
            }
            catch (const Exception & e)
            {
                /// Not with the code of a table that is readonly: for the statement, that would mean that it can begin again.
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "{}", e.message());
            }
            try
            {
                const ThreadGroupSwitcher switcher(
                    makeStoppableGroup(storage.getContext(), check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
                if (current && writeDelta(*current, std::max(entry, storage.updater->getNewestEntry())))
                {
                    failures = 0;
                    continue;
                }
                if (current)
                    checkHasNextEntry(*current, entry);
            }
            catch (const LostLogEntryException & e)
            {
                is_lost = true;
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "{}", rememberLostEntry(e));
            }
            catch (const DamagedRecoveryObjectException & e)
            {
                /// Somebody has to act first.
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION, "{}", e.message());
            }
            catch (...)
            {
                last_error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
                tryLogCurrentException(log, fmt::format("Cannot write the log up to the entry {} to the object storage, will try again", entry));
            }
            lock.unlock();
            sleepForMilliseconds(std::min(max_retry_ms, min_retry_ms << std::min<size_t>(failures++, 10)));
        }
    }
    catch (Exception & e)
    {
        may_lack_join = true;
        task->schedule();
        if (is_lost)
            e.addMessage("The table has the log entry {}, but the object storage does not get it. If Keeper is lost, a recovery undoes the change", entry);
        else
            e.addMessage("The table has the log entry {}, but the object storage does not have it yet. "
                "If Keeper is lost before that, a recovery can undo the change", entry);
        if (!last_error.empty())
            e.addMessage("The last attempt has failed: {}", last_error);
        throw;
    }
}

UInt64 SharedMergeTreeRecovery::getSecondsSince(Int64 time_ms)
{
    return std::max<Int64>(0, timeInMilliseconds(std::chrono::system_clock::now()) - time_ms) / 1000;
}

UInt64 SharedMergeTreeRecovery::getDelaySeconds() const
{
    /// Nobody writes without a session, and then the table is readonly.
    if (!storage.session->tryGetJoined())
        return 0;
    const Int64 since_ms = missing_since_ms;
    return std::max(since_ms && position < missing_entry ? getSecondsSince(since_ms) : 0, getDamagedSeconds());
}

UInt64 SharedMergeTreeRecovery::getDamagedSeconds() const
{
    const Int64 since_ms = damaged_since_ms;
    return since_ms ? getSecondsSince(since_ms) : 0;
}

void SharedMergeTreeRecovery::setDamagedObject(const String & name)
{
    std::lock_guard lock(checked_mutex);
    if (damaged_object == name)
        return;
    damaged_object = name;
    /// If two objects are damaged, one server can find them in turn.
    if (!damaged_since_ms)
        damaged_since_ms = timeInMilliseconds(std::chrono::system_clock::now());
}

void SharedMergeTreeRecovery::lookAtDamagedObject(const Joined & current)
{
    if (!damaged_since_ms
        || (since_look_at_damaged_object && since_look_at_damaged_object->elapsedMilliseconds() < periods_between_looks * getPeriodMs()))
        return;
    since_look_at_damaged_object.emplace();
    String name;
    {
        std::lock_guard lock(checked_mutex);
        name = damaged_object;
    }
    const auto & incarnation = current.table->getMarker().incarnation;
    const auto objects = storage.getRecoveryObjects(incarnation);
    if (isNeededAndDamaged(objects, generation, name))
        return;

    /// Often there is more than one, so read everything that a recovery needs. This happens only after a repair.
    try
    {
        const auto table = objects.tryRead<TableObject>("table", /*is_expected=*/ true);
        if (!table)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The object recovery/{}/table is missing", incarnation);
        readRecoveryState(objects, *table, generation, ReadChain::Listed, [this]
        {
            if (stopped)
                throw Exception(ErrorCodes::ABORTED, "The table is shut down");
        });
    }
    catch (const DamagedRecoveryObjectException & e)
    {
        setDamagedObject(e.getObjectName());
        LOG_ERROR(log, "The object {} of the recovery was repaired or replaced, but another one is damaged, so the table still cannot be recovered: {}",
            name, e.message());
        return;
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format(
            "The object {} of the recovery was repaired or replaced, but the rest cannot be read. Will look again", name));
        return;
    }

    std::lock_guard lock(checked_mutex);
    if (damaged_object != name)
        return;
    damaged_object.clear();
    damaged_since_ms = 0;
    LOG_INFO(log, "The object {} of the recovery is not damaged any more, or a newer state has replaced it", name);
}

void SharedMergeTreeRecovery::run()
{
    if (stopped || !generation)
        return;

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeRecovery::run");
    const UInt64 period_ms = getPeriodMs();
    UInt64 next_run_ms = std::max<UInt64>(1, period_ms / 3);
    /// Otherwise a `DROP TABLE` would wait for a request that the object storage refuses.
    const auto check = [this]
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The table is shut down");
    };
    try
    {
        const ThreadGroupSwitcher switcher(
            makeStoppableGroup(storage.getContext(), check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
        /// While the table is not used, this costs nothing.
        const auto current = storage.session->tryGetJoined();
        /// Before anything is read, because a statement can set it again meanwhile.
        const bool may_be_urgent = current && may_lack_join.exchange(false);
        if (current && seen_epoch != current->epoch.epoch)
        {
            seen_epoch = current->epoch.epoch;
            seen_version.reset();
            since_seen.restart();
        }
        /// Its own commits count, too: if an entry between them is lost, the replica cannot apply them, and its position stays.
        const auto lacks_entry = [&] { return current && storage.updater->getNewestEntry() > position; };
        if (lacks_entry())
        {
            /// Every replica looks at this, and the first one that sees no progress for long enough writes, see `getWaitMs`. After that, the others
            /// see progress.
            const auto seen = storage.updater->tryGetSeenRecovery(seen_epoch);
            if (seen && (!seen_version || *seen_version < seen->version))
            {
                seen_version = seen->version;
                /// Not from now on, because this looks only a few times in each period.
                since_seen = Stopwatch(STOPWATCH_DEFAULT_CLOCK, seen->since_ns, /*is_running_=*/ true);
                countDeltas(seen->version);
                advancePosition(current->table->getMarker().incarnation, parseRecord<Recovery>(seen->record).position);
            }
        }
        /// Before the log is written, because nothing after that happens if an entry is lost.
        if (current && damaged_since_ms)
            base_task->schedule();
        if (lacks_entry())
        {
            const Int64 next_entry = position + 1;
            /// Before the attempt to write, which can take long if the object storage does not answer.
            if (missing_entry != next_entry || !missing_since_ms)
            {
                Int64 since_ms = 0;
                if (missing_since_ms)
                    since_ms = timeInMilliseconds(std::chrono::system_clock::now());
                /// If the next entry is lost, the time of the first one after it.
                else if (const auto found = current->table->findEntryAfter(*current->keeper, next_entry - 1))
                    since_ms = found->time_ms;
                missing_since_ms = since_ms;
                missing_entry = next_entry;
            }
            /// Only a join does not wait for the period: if Keeper starts with a copy from before it, a `DROP TABLE` on another replica has to
            /// find it in the object storage.
            const auto missing_join = may_be_urgent ? findMissingJoin(*current) : std::nullopt;
            const bool is_last_writer = last_written == position;
            is_alone = is_alone && is_last_writer;
            const auto & incarnation = current->table->getMarker().incarnation;
            const bool is_change = seen_version && isChangeOfWriter(incarnation, *seen_version);
            SipHash hash;
            hash.update(incarnation);
            hash.update(current->epoch.epoch);
            hash.update(position.load());
            const UInt64 wait_ms = getWaitMs(period_ms, is_change, is_last_writer, is_alone, hash.get64());
            const UInt64 waited_ms = since_seen.elapsedMilliseconds();
            if (!missing_join && waited_ms < wait_ms)
                next_run_ms = std::min(next_run_ms, wait_ms - waited_ms);
            else
            {
                /// Otherwise a statement is writing. A thread of the pool does not wait for it, the next run looks again.
                std::unique_lock lock(write_mutex, std::try_to_lock);
                if (lock)
                {
                    /// After the object storage was away for some time, one delta is not enough. But what comes meanwhile is for the next
                    /// period, otherwise a table with many inserts would get a small delta after each large one.
                    const auto last_entry = std::max(storage.updater->getNewestEntry(), missing_join.value_or(0));
                    /// The delta of another replica can end before the join.
                    auto * seen = missing_join ? nullptr : &seen_version;
                    if (is_last_writer && is_change && !missing_join)
                        is_alone = true;
                    while (!stopped && last_entry > position && writeDelta(*current, last_entry, seen))
                        ;
                    since_seen.restart();
                    /// If many entries are lost, the log seems to end before them, and without this nobody would see an error.
                    if (!stopped && last_entry > position)
                        checkHasNextEntry(*current, last_entry);
                }
                else if (missing_join)
                    may_lack_join = true;
            }
        }
        if (current && isBaseDue())
        {
            wants_base = true;
            base_task->schedule();
        }
    }
    catch (const LostLogEntryException & e)
    {
        /// Nobody can bring it back, so there is no hurry to try again.
        LOG_ERROR(log, "{}", rememberLostEntry(e));
        since_seen.restart();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot write the log of the table to the object storage, will try again");
        may_lack_join = true;
    }
    if (may_lack_join)
        next_run_ms = std::min(next_run_ms, max_retry_ms);
    task->scheduleAfter(next_run_ms);
}

void SharedMergeTreeRecovery::runForBase()
{
    if (stopped || !generation)
        return;

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeRecovery::runForBase");
    /// Otherwise a `DROP TABLE` would wait for a request that the object storage refuses.
    const auto check = [this]
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The table is shut down");
    };
    try
    {
        const ThreadGroupSwitcher switcher(
            makeStoppableGroup(storage.getContext(), check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
        const auto current = storage.session->tryGetJoined();
        if (!current)
            return;
        lookAtDamagedObject(*current);
        if (!wants_base.exchange(false)
            || (since_base_failed && since_base_failed->elapsedMilliseconds() < periods_between_looks * getPeriodMs()))
            return;
        try
        {
            writeBase(*current);
            since_base_failed.reset();
        }
        catch (...)
        {
            since_base_failed.emplace();
            last_own_base = -1;
            throw;
        }
    }
    catch (const DamagedRecoveryObjectException & e)
    {
        setDamagedObject(e.getObjectName());
        tryLogCurrentException(log, "Cannot write a new state of the table to the object storage, will try again");
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot write a new state of the table to the object storage, will try again");
    }
}

}
