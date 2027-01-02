#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>

#include <Core/BackgroundSchedulePool.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <base/sleep.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <limits>
#include <random>
#include <tuple>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int S3_ERROR;
}

namespace FailPoints
{
    extern const char smt_cleaner_first_object_is_refused[];
    extern const char smt_cleaner_many_entries_is_ten[];
    extern const char smt_cleaner_one_record_in_batch[];
    extern const char smt_cleaner_pause_after_entry[];
    extern const char smt_cleaner_pause_after_requested_round[];
    extern const char smt_cleaner_pause_before_deletion[];
    extern const char smt_cleaner_pause_before_finish[];
    extern const char smt_cleaner_pause_before_last_objects[];
    extern const char smt_cleaner_request_for_many_objects_fails[];
    extern const char smt_finish_cleaning_zk_fail_after_op[];
    extern const char smt_slow_deletion_of_objects[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period_random_add;
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
    extern const MergeTreeSettingsBool remove_unused_patch_parts;
    extern const MergeTreeSettingsSeconds shared_merge_tree_dropped_parts_lifetime;
    extern const MergeTreeSettingsSeconds shared_merge_tree_inactive_replica_cutoff_seconds;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_deleted_objects_per_hour;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_log_entries;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window_seconds;
}

namespace
{

/// After that, a replica gives up the lease, so that the work spreads over the replicas.
constexpr UInt64 max_round_ms = 60 * 1000;
constexpr size_t tokens_in_one_step = 10 * zkutil::MULTI_BATCH_SIZE;
constexpr size_t entries_in_one_step = 1000;
/// Of one multi that announces or finishes the deletion: one for each record, each part, and each reference of a part to another one.
constexpr size_t max_operations_in_batch = 1000;
constexpr UInt64 minutes_in_window = 60;
/// Another replica can have released the last reference of a part and then died before it has deleted the part.
constexpr UInt64 max_referenced_age_ms = 3600 * 1000;
/// A round is worth its requests if so many entries can go, ...
constexpr size_t entries_worth_a_round = 100;
/// ... or if one of them could have gone for a random time between so many periods. The tables of a server often begin together, and
/// with the same time for all of them, their rounds would stay together, too.
constexpr double min_wait_periods = 20;
constexpr double max_wait_periods = 30;
/// With a period that is shorter than the default, the user wants the parts to go soon.
constexpr UInt64 min_period_for_long_wait_ms = 30 * 1000;
constexpr UInt64 short_wait_periods = 10;
/// The time between two looks in vain does not get longer.
constexpr UInt64 max_look_delay_periods = 10;
/// A table that waits for something gets a round at least that often, in case a look overlooks what it waits for.
constexpr UInt64 max_periods_without_round = 120;
constexpr std::string_view lost_writes_message = "Keeper has lost writes of this table, so nothing of it is deleted";
/// What somebody has asked for is tried again after so much time at most. The servers write the next mark after the same time.
constexpr UInt64 max_wait_of_request_ms = 30 * 1000;

/// If so many entries wait, the replica looks in each period.
bool isMany(size_t entries)
{
    size_t limit = 1000;
    fiu_do_on(FailPoints::smt_cleaner_many_entries_is_ten, { limit = 10; });
    return entries > limit;
}

}

SharedMergeTreeCleaner::Pace SharedMergeTreeCleaner::getPace()
{
    Pace pace;
    fiu_do_on(FailPoints::smt_slow_deletion_of_objects,
    {
        pace.objects_in_one_step = 1;
        pace.renew_lease_ms = 500;
        pace.max_lease_ms = 1500;
        pace.pause_ms = 300;
    });
    fiu_do_on(FailPoints::smt_cleaner_one_record_in_batch, { pace.has_one_record_in_batch = true; });
    return pace;
}

void SharedMergeTreeKnownTokens::add(const TokenNode & node)
{
    auto [it, inserted] = nodes.emplace(node.hash, node);
    if (!inserted && it->second.czxid < node.czxid)
        it->second = node;
}

const SharedMergeTreeKnownTokens::TokenNode * SharedMergeTreeKnownTokens::findNewer(const TokenNode & node) const
{
    const auto it = nodes.find(node.hash);
    return it != nodes.end() && it->second.czxid > node.czxid ? &it->second : nullptr;
}

void SharedMergeTreeKnownTokens::remove(const TokenNode & node)
{
    if (auto it = nodes.find(node.hash); it != nodes.end() && it->second.czxid <= node.czxid)
        nodes.erase(it);
}

SharedMergeTreeKnownTokens::TokenNodes SharedMergeTreeKnownTokens::getOld(UInt64 window, UInt64 window_seconds) const
{
    if (nodes.empty())
        return {};

    VectorWithMemoryTracking<const TokenNode *> sorted;
    sorted.reserve(nodes.size());
    for (const auto & [_, node] : nodes)
        sorted.push_back(&node);
    /// By the order of creation and not by the time: after a change of the leader of Keeper, the clock can be behind. Then the new
    /// tokens would look older than the last ones before, and the token of an insert that was just acknowledged could be removed.
    std::ranges::sort(sorted, {}, [](const auto * node) { return std::tie(node->czxid, node->hash); });

    const Int64 last_ctime = sorted.back()->ctime;
    const UInt64 max_age_ms = 1000 * std::min(window_seconds, std::numeric_limits<UInt64>::max() / 1000);
    const size_t beyond_window = sorted.size() - std::min<size_t>(sorted.size(), window);
    TokenNodes result;
    for (size_t i = 0; i < sorted.size(); ++i)
    {
        const Int64 age_ms = last_ctime - sorted[i]->ctime;
        if (i < beyond_window || (age_ms > 0 && static_cast<UInt64>(age_ms) > max_age_ms))
            result.push_back(*sorted[i]);
    }
    return result;
}

SharedMergeTreeCleaner::SharedMergeTreeCleaner(StorageSharedMergeTree & storage_, const StorageID & table_id, const ContextPtr & context)
    : storage(storage_)
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreeCleaner)"))
{
    task = context->getSchedulePool()->createTask(
        table_id, table_id.getFullTableName() + " (SharedMergeTreeCleaner)", [this] { run(); });
    /// A refused `CREATE` destroys the session before this task.
    task->deactivate();
}

SharedMergeTreeCleaner::~SharedMergeTreeCleaner()
{
    stop();
}

void SharedMergeTreeCleaner::start()
{
    stopped = false;
    task->activate();
    /// An idle table keeps its tokens, so nothing has to be read for it. After a `CREATE` a round is due.
    std::lock_guard lock(mutex);
    if (!tokens.empty() || due)
        scheduleNextRun(/*is_urgent=*/ false);
}

void SharedMergeTreeCleaner::stop()
{
    stopped = true;
    task->deactivate();
}

void SharedMergeTreeCleaner::wakeup()
{
    {
        std::lock_guard lock(mutex);
        is_round_requested = true;
        is_full_round_requested = true;
        is_sweep_requested = true;
        must_check_ranges = true;
    }
    task->schedule();
}

void SharedMergeTreeCleaner::onEntry(Int64 number, const SharedMergeTree::LogEntry & entry, Int64 czxid, Int64 ctime) noexcept
{
    bool has_many_entries = false;
    try
    {
        std::lock_guard lock(mutex);
        setDue();
        if (!entry.void_ranges.empty() && !std::exchange(must_check_ranges, true))
            unchecked_ranges_time = ctime;
        must_check_references |= entry.closed.has_value();
        /// If memory is short, the next round reads them from Keeper.
        const bool was_complete = std::exchange(is_complete, false);
        for (const auto & hash : entry.tokens)
            tokens.add({hash, czxid, ctime});
        is_complete = was_complete;
        setKeeperTime(ctime);
        waiting.insert_or_assign(number, WaitingEntry{{ctime, hasDroppedParts(entry)}, !entry.removed.empty()});
        has_many_entries = isMany(waiting.size());
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remember a new entry of the log");
        std::lock_guard lock(mutex);
        is_full_round_requested = true;
    }
    try
    {
        /// Afterwards. A run in between would not know the entry, and would schedule no other one.
        scheduleNextRun(/*is_urgent=*/ has_many_entries);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot schedule the next round");
    }
}

void SharedMergeTreeCleaner::onNewEpoch()
{
    std::lock_guard lock(mutex);
    tokens.clear();
    waiting.clear();
    is_complete = false;
    ++generation;
    must_check_ranges = true;
    /// The entries that closed other epochs in the meantime do not reach `onEntry`.
    must_check_references = true;
    /// The table can have garbage that nobody has removed yet.
    setDue();
    scheduleNextRun(/*is_urgent=*/ true);
}

void SharedMergeTreeCleaner::setDue()
{
    ++due_events;
    if (!due)
        due.emplace();
}

std::optional<UInt64> SharedMergeTreeCleaner::getSecondsSinceDue() const
{
    std::lock_guard lock(mutex);
    if (!due)
        return {};
    return due->elapsedMilliseconds() / 1000;
}

UInt64 SharedMergeTreeCleaner::getPeriodMs() const
{
    return 1000 * std::clamp<UInt64>((*storage.getSettings())[MergeTreeSetting::cleanup_delay_period], 1, max_lifetime_seconds);
}

UInt64 SharedMergeTreeCleaner::getRandomDelayMs() const
{
    const UInt64 max_random_ms
        = 1000 * std::min<UInt64>((*storage.getSettings())[MergeTreeSetting::cleanup_delay_period_random_add], max_lifetime_seconds);
    return std::uniform_int_distribution<UInt64>(0, max_random_ms)(thread_local_rng);
}

UInt64 SharedMergeTreeCleaner::getMaxWaitMs() const
{
    const UInt64 period_ms = getPeriodMs();
    if (period_ms < min_period_for_long_wait_ms)
        return short_wait_periods * period_ms;
    return static_cast<UInt64>(wait_periods * static_cast<double>(period_ms));
}

double SharedMergeTreeCleaner::getRandomWaitPeriods()
{
    return std::uniform_real_distribution<double>(min_wait_periods, max_wait_periods)(thread_local_rng);
}

void SharedMergeTreeCleaner::scheduleNextRun(bool is_urgent)
{
    const UInt64 next_ms = getPeriodMs() + getRandomDelayMs();
    std::lock_guard lock(schedule_mutex);
    const bool is_brought_forward = next_run == NextRun::Distant || (is_urgent && next_run == NextRun::AfterLookInVain);
    if (is_brought_forward)
        next_run = NextRun::Soon;
    task->scheduleAfter(next_ms, /*overwrite=*/ is_brought_forward);
}

void SharedMergeTreeCleaner::scheduleRun(UInt64 next_ms, NextRun kind)
{
    /// A lost epoch is closed as soon as its time is over.
    for (const auto & [_, observed] : observed_epochs)
        next_ms = std::min(next_ms, observed.wait_ms - std::min(observed.wait_ms, observed.watch.elapsedMilliseconds()));
    if (const auto sweep_delay_ms = getSweepDelayMs())
        next_ms = std::min(next_ms, *sweep_delay_ms);
    const UInt64 period_ms = getPeriodMs();
    if (next_ms <= period_ms)
        kind = NextRun::Soon;
    next_ms = std::max(next_ms, period_ms) + getRandomDelayMs();
    std::lock_guard lock(schedule_mutex);
    /// Not if a new entry has scheduled a run already.
    if (task->scheduleAfter(next_ms, /*overwrite=*/ false))
        next_run = kind;
}

void SharedMergeTreeCleaner::scheduleRequestedRun(UInt64 next_ms)
{
    std::lock_guard lock(schedule_mutex);
    if (task->scheduleAfter(next_ms, /*overwrite=*/ true))
        next_run = NextRun::Soon;
}

void SharedMergeTreeCleaner::scheduleDistantRun()
{
    std::optional<Int64> delay_ms;
    for (const auto & [_, entry] : holding.entries)
        delay_ms = std::min(delay_ms.value_or(std::numeric_limits<Int64>::max()), holding.getMissingAge(entry));
    if (const auto sweep_delay_ms = getSweepDelayMs())
        delay_ms = std::min(delay_ms.value_or(std::numeric_limits<Int64>::max()), static_cast<Int64>(*sweep_delay_ms));
    if (!delay_ms)
        return;
    std::lock_guard lock(schedule_mutex);
    /// Not if a new entry has scheduled a round already.
    if (task->scheduleAfter(std::max<Int64>(1000, *delay_ms), /*overwrite=*/ false))
        next_run = NextRun::Distant;
}

void SharedMergeTreeCleaner::setKeeperTime(Int64 time_ms)
{
    if (time_ms <= keeper_time_ms + static_cast<Int64>(keeper_time_watch.elapsedMilliseconds()))
        return;
    keeper_time_ms = time_ms;
    keeper_time_watch.restart();
}

void SharedMergeTreeCleaner::forgetEntries(const VectorWithMemoryTracking<Int64> & numbers)
{
    std::lock_guard lock(mutex);
    for (const auto number : numbers)
        waiting.erase(number);
}

SharedMergeTreeCleaner::Estimate SharedMergeTreeCleaner::estimateWork(const SharedMergeTreeKeeper::CleaningLook * look) const
{
    const auto settings = storage.getSettings();
    const Int64 lifetime_ms = 1000 * std::min<Int64>((*settings)[MergeTreeSetting::old_parts_lifetime].totalSeconds(), max_lifetime_seconds);
    const Int64 dropped_lifetime_ms = std::max(lifetime_ms,
        1000 * std::min<Int64>((*settings)[MergeTreeSetting::shared_merge_tree_dropped_parts_lifetime].totalSeconds(), max_lifetime_seconds));
    const Int64 max_delay_ms = getMaxWaitMs();

    std::lock_guard lock(mutex);
    const Int64 now = keeper_time_ms + static_cast<Int64>(keeper_time_watch.elapsedMilliseconds());
    Estimate res;
    size_t ready_entries = 0;
    for (auto it = waiting.begin(); it != waiting.end(); ++it)
    {
        const auto & [number, entry] = *it;
        const auto next = std::next(it);
        const bool is_needed = look && (number > look->passed_by_all || look->in_use.contains(number));
        /// It can have removed parts long ago, also if it is the newest one.
        if (entry.is_unread)
        {
            res.is_finished = false;
            res.is_late = true;
            res.is_worth_a_round |= !is_needed;
            continue;
        }
        /// The newest one stays. If it has removed parts, the round adds an empty one after it.
        if (!entry.has_removed_parts && next == waiting.end())
            continue;
        /// An entry without removed parts can go since the next one has come. In a quiet table it is much older than that.
        const Int64 ready_time = entry.has_removed_parts
            ? entry.age.ctime + (entry.age.is_dropped ? dropped_lifetime_ms : lifetime_ms)
            : next->second.age.ctime;
        const bool is_ready = ready_time <= now;
        const bool is_late = ready_time + max_delay_ms <= now;
        res.is_finished &= !is_ready;
        res.is_late |= is_late;
        if (is_needed)
            continue;
        ready_entries += is_ready;
        if (is_late)
            res.is_worth_a_round = true;
        else
            res.wait_ms = std::min<UInt64>(res.wait_ms.value_or(std::numeric_limits<UInt64>::max()), ready_time + max_delay_ms - now);
    }
    res.is_worth_a_round |= ready_entries >= entries_worth_a_round;

    /// A void range can go although no entry can: an insert has replaced its last token, and it is the newest entry, or a dropped part had none.
    std::optional<Int64> ranges_time;
    if (must_check_ranges)
        ranges_time = unchecked_ranges_time;
    else
        for (const auto & token : range_tokens)
            if (const auto * newer = tokens.findNewer(token))
                ranges_time = std::min(ranges_time.value_or(std::numeric_limits<Int64>::max()), newer->ctime);
    if (ranges_time)
    {
        const Int64 late_time = *ranges_time + max_delay_ms;
        res.is_finished = false;
        if (late_time <= now)
        {
            res.is_late = true;
            res.is_worth_a_round = true;
        }
        else
            res.wait_ms = std::min<UInt64>(res.wait_ms.value_or(std::numeric_limits<UInt64>::max()), late_time - now);
    }
    return res;
}

bool SharedMergeTreeCleaner::isRoundNeeded(const Joined & current)
{
    const UInt64 period_ms = getPeriodMs();
    bool must_run = !last_look || must_repeat_round || getSweepDelayMs() == UInt64{0}
        || round_watch.elapsedMilliseconds() >= max_periods_without_round * period_ms;
    const auto session_id = current.keeper->getClientID();
    for (const auto & [_, observed] : observed_epochs)
        must_run |= observed.session_id != session_id || observed.watch.elapsedMilliseconds() >= observed.wait_ms;
    UInt64 seen_events = 0;
    {
        std::lock_guard lock(mutex);
        seen_events = due_events;
        /// A lost replica can have released the last reference to a part whose objects are still there.
        must_run |= is_full_round_requested || must_check_references;
    }
    /// They do not wait until enough old entries can go, because their size limits further updates.
    must_run |= hasUnusedPatches();

    auto finish = [&](const Estimate & estimate, bool is_finished)
    {
        /// An error stays until a round succeeds.
        if (has_sweep_failed)
            return;
        std::lock_guard lock(mutex);
        if (is_finished && due_events == seen_events)
            due.reset();
        else if (!estimate.is_late)
            due.emplace();
    };

    if (!must_run)
    {
        const auto estimate = estimateWork(nullptr);
        if (!estimate.is_worth_a_round)
        {
            finish(estimate, estimate.is_finished && observed_epochs.empty());
            look_delay_ms = period_ms;
            auto wait_ms = estimate.wait_ms;
            /// In any case, if this replica overlooks something.
            if (!was_round_finished)
                wait_ms = std::min(
                    wait_ms.value_or(std::numeric_limits<UInt64>::max()),
                    max_periods_without_round * period_ms - std::min(max_periods_without_round * period_ms, round_watch.elapsedMilliseconds()));
            if (wait_ms || !observed_epochs.empty() || getSweepDelayMs())
                scheduleRun(wait_ms.value_or(std::numeric_limits<UInt32>::max()), NextRun::Distant);
            return false;
        }
    }

    std::optional<SharedMergeTreeKeeper::CleaningLook> look;
    try
    {
        look = current.table->lookBeforeCleaning(*current.keeper, current.epoch, last_look ? last_look->epochs : Strings{current.epoch.epoch});
        std::lock_guard lock(mutex);
        const auto newest = look->log.empty() ? -1 : look->log.back();
        std::erase_if(waiting, [&](const auto & entry)
        {
            return entry.first < newest && !std::ranges::binary_search(look->log, entry.first);
        });
        for (const auto number : look->log)
            waiting.try_emplace(number, WaitingEntry{.is_unread = true});
    }
    catch (...)
    {
        /// The round finds out what is wrong.
        tryLogCurrentException(log, "Cannot look whether something has to be cleaned");
        last_look.reset();
        return true;
    }

    must_run = must_run || look->is_deleting || look->epochs != last_look->epochs || look->retired_pzxid != last_look->retired_pzxid
        || std::ranges::any_of(look->inactive_epochs, [&](const auto & epoch) { return !observed_epochs.contains(epoch); });
    const auto estimate = estimateWork(&*look);
    const bool has_many_entries = isMany(look->log.size());
    const bool is_everybody_active = look->inactive_epochs.empty();
    last_look = std::move(look);
    if (must_run || estimate.is_worth_a_round)
        return true;

    finish(estimate, estimate.is_finished && is_everybody_active);
    look_delay_ms = has_many_entries ? period_ms : std::min(2 * std::max(look_delay_ms, period_ms), max_look_delay_periods * period_ms);
    scheduleRun(look_delay_ms, NextRun::AfterLookInVain);
    return false;
}

void SharedMergeTreeCleaner::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeCleaner::run");
    {
        std::lock_guard lock(schedule_mutex);
        next_run = NextRun::Soon;
    }
    /// `wakeup` starts it again.
    if (isStopped())
        return;

    const auto current = storage.session->tryGetJoined();
    if (!current || current->keeper->expired())
    {
        /// Before anything is reset: what the last round has left still has to be done when there is a session again.
        look_delay_ms = getPeriodMs();
        const bool is_requested = [&]
        {
            std::lock_guard lock(mutex);
            return is_full_round_requested || is_sweep_requested || is_sweep_requested_now;
        }();
        if (is_requested)
            scheduleRequestedRun(std::min(look_delay_ms, max_wait_of_request_ms));
        else
            scheduleRun(look_delay_ms, NextRun::Soon);
        return;
    }
    /// Otherwise `stop`, and with it a `DROP TABLE`, would wait for as long as the object storage does not answer.
    const ThreadGroupSwitcher switcher(
        SharedMergeTreeRecovery::makeStoppableGroup(storage.getContext(), [this] { checkStopped(); }),
        ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
    bool is_done = true;
    had_lease = false;
    round_error.clear();
    round_sweep.reset();
    marks_obstacle.reset();
    UInt64 seen_events = 0;
    {
        std::lock_guard lock(mutex);
        seen_events = due_events;
        if (std::exchange(is_sweep_requested, false))
            acceptSweepRequest();
    }
    if (current->epoch.epoch != last_epoch)
    {
        /// What this replica has seen in an earlier epoch does not count any more. Keeper can have been restored since.
        last_epoch = current->epoch.epoch;
        current_sweep.reset();
        sweep_wait_ms = 0;
        has_sweep_failed = false;
        has_lost_writes = false;
        last_look.reset();
        must_repeat_round = false;
        was_round_finished = false;
        look_delay_ms = 0;
    }
    if (!isRoundNeeded(*current))
    {
        scheduleRequestedSweep();
        return;
    }
    round_watch.restart();
    wait_periods = getRandomWaitPeriods();
    must_repeat_round = false;
    has_removed_something = false;
    bool was_requested = false;
    {
        std::lock_guard lock(mutex);
        was_requested = std::exchange(is_full_round_requested, false);
    }
    auto run_step = [&](const char * what, auto && step)
    {
        if (isStopped())
            return;
        try
        {
            is_done &= step();
        }
        catch (...)
        {
            is_done = false;
            if (isStopped())
                return;
            tryLogCurrentException(log, fmt::format("Cannot {}, will try again", what));
            rememberError(getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        }
    };
    /// Each on its own, so that a problem with one of them does not hold back the others.
    run_step("close the epochs of lost replicas", [&] { return closeLostEpochs(*current); });
    /// No look at Keeper shows whether something of the next two is left.
    run_step("remove old deduplication tokens", [&]
    {
        const bool is_complete_step = removeOldTokens(*current);
        must_repeat_round |= !is_complete_step;
        return is_complete_step;
    });
    /// Afterwards, because a range goes when its last token is gone.
    run_step("remove void ranges", [&]
    {
        const bool is_complete_step = removeVoidRanges(*current);
        must_repeat_round |= !is_complete_step;
        return is_complete_step;
    });
    run_step("remove patch parts that all parts have applied", [&] { return removeUnusedPatches(*current); });
    run_step("remove unused parts", [&]
    {
        bool has_seen_all = false;
        const bool is_finished = removeGarbage(*current, has_seen_all);
        must_repeat_round |= !has_seen_all;
        return is_finished && has_seen_all;
    });
    /// The last one, because it can take long.
    run_step("sweep the objects that belong to nobody", [&] { return sweep(current); });
    if (isStopped())
        return;
    /// Also if nothing had to go in this round, so that nobody overlooks it.
    if (has_lost_writes)
        rememberError(String(lost_writes_message));
    if (had_lease || round_sweep)
        writeLastCleaning(*current);
    must_repeat_round |= !round_error.empty();
    const UInt64 period_ms = getPeriodMs();
    bool has_many_entries = false;
    {
        std::lock_guard lock(mutex);
        has_many_entries = isMany(waiting.size());
    }
    was_round_finished = is_done;
    if (was_requested)
        FailPointInjection::pauseFailPoint(FailPoints::smt_cleaner_pause_after_requested_round);
    /// There is no mark of this session yet, or the session has ended during the round.
    const bool can_go_on_soon = isWaitingForMark() || current->keeper->expired();
    if (is_done || has_removed_something || has_many_entries || current_sweep)
        look_delay_ms = period_ms;
    else
        look_delay_ms = std::min(2 * std::max(look_delay_ms, period_ms), max_look_delay_periods * period_ms);
    if (!is_done && can_go_on_soon && (was_requested || is_sweep_requested_now))
    {
        scheduleRequestedRun(std::min(look_delay_ms, max_wait_of_request_ms));
    }
    else if (!scheduleRequestedSweep())
    {
        if (is_done)
            scheduleDistantRun();
        else
            scheduleRun(look_delay_ms, NextRun::AfterLookInVain);
    }
    std::lock_guard lock(mutex);
    if (!is_done && (!had_lease || can_go_on_soon))
        is_full_round_requested |= was_requested;
    if (!had_lease && !round_sweep)
        return;
    /// After a sweep that has refused to delete, the time goes on until one succeeds. That raises an alert.
    if (!round_error.empty() || has_sweep_failed)
    {
        if (!due)
            due.emplace();
        return;
    }
    /// A good round has removed all that could go. In a busy table something new waits always, but not for longer than since now.
    if (is_done && due_events == seen_events)
        due.reset();
    else
        due.emplace();
}

void SharedMergeTreeCleaner::rememberError(String message)
{
    if (round_error.empty())
        round_error = std::move(message);
}

void SharedMergeTreeCleaner::writeLastCleaning(const Joined & current) noexcept
{
    try
    {
        current.table->writeLastCleaning(
            *current.keeper, current.epoch, storage.zookeeper_info.replica_name, time(nullptr), round_error, round_sweep);
    }
    catch (...)
    {
        /// The round is over, and nothing depends on this record.
        tryLogCurrentException(log, "Cannot write the result of the last cleaning");
    }
}

void SharedMergeTreeCleaner::checkStopped() const
{
    if (isStopped())
        throw Exception(ErrorCodes::ABORTED, "The cleaning was stopped");
}

bool SharedMergeTreeCleaner::closeLostEpochs(const Joined & current)
{
    auto & keeper = *current.keeper;
    const auto & table = *current.table;
    const auto settings = storage.getSettings();
    const auto inactive = table.findInactiveEpochs(
        keeper, current.epoch, (*settings)[MergeTreeSetting::shared_merge_tree_max_log_entries]);

    /// What was seen in another session proves nothing: Keeper can have been away, and then the replicas need time to come back.
    const auto session_id = keeper.getClientID();
    std::erase_if(observed_epochs, [&](const auto & observed)
    {
        return observed.second.session_id != session_id
            || std::ranges::none_of(inactive, [&](const auto & epoch) { return observed.second.epoch.isUnusedUntil(epoch); });
    });

    const UInt64 cutoff_ms = 1000 * std::min<Int64>(
        (*settings)[MergeTreeSetting::shared_merge_tree_inactive_replica_cutoff_seconds].totalSeconds(), max_lifetime_seconds);
    for (const auto & epoch : inactive)
    {
        /// Without `active`, its process can still give signs of life.
        const UInt64 wait_ms = std::max(
            cutoff_ms, SharedMergeTreeKeeper::observationTimeoutMs(keeper.getNegotiatedSessionTimeoutMS(), epoch.session_timeout_ms));
        const auto [it, inserted] = observed_epochs.try_emplace(epoch.epoch, ObservedEpoch{epoch, session_id, wait_ms});
        it->second.wait_ms = wait_ms;
        if (inserted)
            LOG_INFO(log, "The replica {} has no session. Its epoch {} will be closed if it does not come back within {} ms",
                epoch.replica, epoch.epoch, wait_ms);
        const auto elapsed_ms = it->second.watch.elapsedMilliseconds();
        if (elapsed_ms < wait_ms)
            continue;

        checkStopped();
        SharedMergeTree::LogEntry close;
        close.type = "close epoch";
        close.epoch = current.epoch.epoch;
        close.id = storage.session->makeFence(current).toString();
        close.resolved = current.attempts->getResolved();
        close.replica = storage.zookeeper_info.replica_name;
        close.created = time(nullptr);
        close.closed = epoch.epoch;
        storage.recovery->lookBeforeCommit();
        bool is_closed = false;
        if (!tryWrite(current, [&]
            {
                is_closed = table.closeInactiveEpoch(keeper, current.epoch, it->second.epoch, close);
                return is_closed;
            }))
            return false;
        /// If somebody has used it, the time begins again with the next read.
        observed_epochs.erase(it);
        has_removed_something |= is_closed;
        if (is_closed)
            LOG_WARNING(log, "The replica {} had no session for {} ms, so its epoch {} was closed. It joins again when it comes back",
                epoch.replica, elapsed_ms, epoch.epoch);
    }

    compactClosedEpochs(current);
    return inactive.empty();
}

void SharedMergeTreeCleaner::compactClosedEpochs(const Joined & current)
{
    auto result = SharedMergeTreeKeeper::CompactResult::Nothing;
    if (!tryWrite(current, [&]
        {
            result = current.table->compactClosedEpochs(*current.keeper, current.epoch);
            return result == SharedMergeTreeKeeper::CompactResult::Moved;
        }))
        return;
    if (result == SharedMergeTreeKeeper::CompactResult::Full && !std::exchange(has_reported_full_list, true))
        LOG_WARNING(log, "The list of closed epochs is full, so each further start of a replica leaves a node in Keeper. "
            "The replicas of this table restart very often");
}

bool SharedMergeTreeCleaner::removeGarbage(const Joined & current, bool & has_seen_all)
{
    auto & keeper = *current.keeper;
    const auto & table = *current.table;

    checkStopped();
    /// Before anything is read, because the entries can be large, and one replica is enough for that.
    const auto lease = takeLease(current);
    if (!lease)
    {
        /// While Keeper is short of memory, nobody can take the lease. These requests only remove, so they help.
        if (SharedMergeTreeKeeperBackoff::get(keeper)->tryStart().remainingPauseMs())
        {
            holding.holds_all = true;
            table.removeEntries(keeper, current.epoch, table.findGarbage(keeper, current.epoch, entries_in_one_step, holding).empty_entries);
        }
        return false;
    }
    HeldLease held{*lease};
    SCOPE_EXIT({ giveUpLease(current, held.lease); });

    /// By the clock of Keeper alone, so the one of this server does not matter.
    const auto settings = storage.getSettings();
    const Int64 lifetime = std::min<Int64>((*settings)[MergeTreeSetting::old_parts_lifetime].totalSeconds(), max_lifetime_seconds);
    const Int64 dropped_lifetime
        = std::min<Int64>((*settings)[MergeTreeSetting::shared_merge_tree_dropped_parts_lifetime].totalSeconds(), max_lifetime_seconds);
    {
        std::lock_guard lock(mutex);
        setKeeperTime(lease->ctime);
    }
    holding.max_ctime = lease->ctime - 1000 * lifetime;
    holding.max_ctime_of_dropped = lease->ctime - 1000 * std::max(lifetime, dropped_lifetime);

    bool must_check = false;
    {
        std::lock_guard lock(mutex);
        must_check = std::exchange(must_check_references, false);
    }
    if (must_check || referenced_watch.elapsedMilliseconds() >= max_referenced_age_ms)
    {
        holding.referenced.clear();
        referenced_watch.restart();
    }

    const Stopwatch watch;
    size_t removed_entries = 0;
    size_t removed_parts = 0;
    SCOPE_EXIT({
        has_removed_something |= removed_entries > 0;
        if (removed_entries)
            LOG_DEBUG(log, "Removed {} entries of the log and {} parts", removed_entries, removed_parts);
    });
    while (true)
    {
        const std::string_view obstacle = findObstacle();
        holding.holds_all = !obstacle.empty();
        const auto found = table.findGarbage(keeper, current.epoch, entries_in_one_step, holding);
        /// Then they are read again and held back, like for each other obstacle.
        if (!found.garbage.empty() && !checkMarks(current))
            continue;
        {
            /// Now their age is known, also of the ones that are older than the epoch.
            std::lock_guard lock(mutex);
            for (const auto & [number, age] : holding.entries)
                waiting.insert_or_assign(number, WaitingEntry{age, /*has_removed_parts=*/ true});
            if (const auto newest = waiting.find(found.newest_entry); found.is_newest_empty && newest != waiting.end() && newest->second.is_unread)
                newest->second = WaitingEntry{};
        }
        if (holding.holds_all && found.newly_held)
        {
            /// This happens after each start of a server.
            if (isWaitingForMark())
                LOG_INFO(log, "{} entries of the log have to stay for now. {}", found.held, obstacle);
            else
                LOG_WARNING(log, "{}, so {} entries of the log have to stay", obstacle, found.held);
        }
        /// In each such round, so that nobody forgets it.
        if (holding.holds_all && found.held)
            rememberError(String(obstacle));
        if (found.garbage.empty() && found.empty_entries.empty())
        {
            /// There can be others behind them.
            if (found.newly_held && watch.elapsedMilliseconds() < max_round_ms)
            {
                checkStopped();
                continue;
            }
            if (found.is_newest_garbage)
            {
                appendEmptyEntry(current, found.newest_entry);
                has_removed_something = true;
            }
            has_seen_all = found.is_complete && !found.newly_held;
            return found.is_finished;
        }

        table.removeEntries(keeper, current.epoch, found.empty_entries);
        forgetEntries(found.empty_entries);
        removed_entries += found.empty_entries.size();

        bool has_failed = false;
        size_t end_of_failed_batch = 0;
        for (size_t position = 0; position < found.garbage.size();)
        {
            if (watch.elapsedMilliseconds() >= max_round_ms)
                return false;
            /// Only between two batches. If the limit stopped the deletion in the middle, a large entry would never be finished.
            if (!findObstacle().empty())
                break;
            const auto batch = takeBatch(Batch(found.garbage).subspan(position), /*goes_alone=*/ position < end_of_failed_batch);
            RemovedRecords removed;
            const auto outcome = removeBatch(current, held, batch, removed);
            if (outcome == Outcome::Stop)
            {
                if (const auto reason = findObstacle(); !reason.empty())
                    rememberError(String(reason));
                return false;
            }
            forgetEntries(removed.entries);
            removed_entries += removed.count;
            removed_parts += removed.parts;
            if (outcome == Outcome::Failed && !removed.count && batch.size() > 1)
            {
                /// An object can spoil the whole request, each time. So that it holds back no others, the same ones go again, one by one.
                end_of_failed_batch = position + batch.size();
                continue;
            }
            has_failed |= outcome == Outcome::Failed;
            position += batch.size();
            if (removed.count)
                FailPointInjection::pauseFailPoint(FailPoints::smt_cleaner_pause_after_entry);
        }
        checkStopped();
        if (has_failed || watch.elapsedMilliseconds() >= max_round_ms)
            return false;
    }
}

std::string_view SharedMergeTreeCleaner::findObstacle() const
{
    if (!SharedMergeTree::isObjectDeletionEnabled())
        return "The server setting `shared_merge_tree_delete_objects` has switched off the deletion of objects";
    if (has_lost_writes)
        return lost_writes_message;
    const UInt64 max_objects = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_deleted_objects_per_hour];
    if (max_objects && getObjectsDeletedInLastHour() >= max_objects)
        return "This replica has deleted `shared_merge_tree_max_deleted_objects_per_hour` objects in the last hour";
    if (marks_obstacle)
        return marks_obstacle->reason;
    return {};
}

bool SharedMergeTreeCleaner::checkMarks(const Joined & current)
{
    marks_obstacle = storage.findMarksObstacle(current);
    return !marks_obstacle;
}

void SharedMergeTreeCleaner::countDeletedObjects(UInt64 count)
{
    const UInt64 minute = deletion_watch.elapsedMilliseconds() / 60000;
    std::lock_guard lock(mutex);
    while (!deleted_objects.empty() && deleted_objects.front().minute + minutes_in_window <= minute)
        deleted_objects.pop_front();
    if (deleted_objects.empty() || deleted_objects.back().minute != minute)
        deleted_objects.push_back({minute, 0});
    deleted_objects.back().count += count;
}

UInt64 SharedMergeTreeCleaner::getObjectsDeletedInLastHour() const
{
    const UInt64 minute = deletion_watch.elapsedMilliseconds() / 60000;
    std::lock_guard lock(mutex);
    UInt64 result = 0;
    for (const auto & deleted : deleted_objects)
        if (deleted.minute + minutes_in_window > minute)
            result += deleted.count;
    return result;
}

bool SharedMergeTreeCleaner::keepLease(const Joined & current, HeldLease & held)
{
    if (held.watch.elapsedMilliseconds() < getPace().renew_lease_ms)
        return current.table->isLeaseHeld(*current.keeper, held.lease);

    std::optional<Lease> renewed;
    if (!tryWrite(current, [&]
        {
            renewed = current.table->renewLease(*current.keeper, current.epoch, held.lease);
            return renewed.has_value();
        }))
        /// Keeper is short of memory, so nobody else can take a lease either.
        return current.table->isLeaseHeld(*current.keeper, held.lease);
    if (!renewed)
        return false;
    held = HeldLease{*renewed};
    return true;
}

SharedMergeTreeCleaner::Batch SharedMergeTreeCleaner::takeBatch(Batch garbage, bool goes_alone) const
{
    const auto pace = getPace();
    size_t max_objects = pace.objects_in_one_step;
    /// The caller knows that it is not reached yet.
    if (const UInt64 limit = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_deleted_objects_per_hour])
        max_objects = std::min<UInt64>(max_objects, limit - std::min(limit, getObjectsDeletedInLastHour()));

    if (goes_alone || pace.has_one_record_in_batch)
        return garbage.first(1);
    size_t size = 0;
    size_t objects = 0;
    size_t operations = 0;
    for (; size < garbage.size(); ++size)
    {
        /// At most. A part with a reference keeps its objects, but nobody knows yet which ones have one.
        operations += 1 + garbage[size].parts.size();
        for (const auto & part : garbage[size].parts)
        {
            objects += part.own_blobs;
            operations += part.deps.size();
        }
        if (objects > max_objects || operations > max_operations_in_batch)
            break;
    }
    return garbage.first(std::max<size_t>(size, 1));
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::removeBatch(
    const Joined & current, HeldLease & held, Batch batch, RemovedRecords & removed)
{
    while (true)
    {
        checkStopped();
        if (!SharedMergeTree::isObjectDeletionEnabled())
            return Outcome::Stop;
        SharedMergeTreeKeeper::CleaningPlan plan;
        if (!tryWrite(current, [&]
            {
                plan = current.table->beginCleaning(*current.keeper, current.epoch, batch);
                return plan.has_changed_list;
            }))
            return Outcome::Stop;

        auto outcome = Outcome::Done;
        bool is_finished = true;
        if (!plan.records.empty())
        {
            FailPointInjection::pauseFailPoint(FailPoints::smt_cleaner_pause_before_deletion);
            outcome = deleteObjects(current, held, plan);
            if (outcome == Outcome::Stop)
                return Outcome::Stop;
        }
        if (!plan.records.empty())
        {
            /// Before the request, because its reply can get lost, and nothing reminds of these owners after that.
            for (const auto & record : plan.records)
                for (const auto & part : record.unreferenced)
                    for (const auto & dep : part.deps)
                        holding.referenced.erase(dep.uid);

            FailPointInjection::pauseFailPoint(FailPoints::smt_cleaner_pause_before_finish);
            if (!tryWrite(current, [&]
                {
                    is_finished = current.table->finishCleaning(*current.keeper, current.epoch, plan);
                    fiu_do_on(FailPoints::smt_finish_cleaning_zk_fail_after_op,
                    {
                        throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected failure after the cleaning is finished");
                    });
                    return is_finished;
                }))
                return Outcome::Stop;
        }
        /// Another cleaner has changed the list or finished a record. The parts are divided again, and to delete an object twice does no harm.
        if (!is_finished)
            continue;

        removed.entries = std::move(plan.finished_entries);
        removed.count = removed.entries.size() + plan.records.size();
        for (const auto & record : plan.records)
        {
            if (record.garbage.sequence)
                removed.entries.push_back(*record.garbage.sequence);
            removed.parts += record.garbage.parts.size();
        }
        return outcome;
    }
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::deleteStep(const Joined & current, HeldLease & held, StoredObjects & step)
{
    const auto pace = getPace();
    if (step.empty())
        return Outcome::Done;
    checkStopped();
    if (!SharedMergeTree::isObjectDeletionEnabled())
        return Outcome::Stop;
    /// Not for safety: whoever has taken the lease away does the same work.
    if (!keepLease(current, held))
        return Outcome::Stop;
    if (pace.pause_ms)
        sleepForMilliseconds(pace.pause_ms);
    StoredObjects removed;
    String error;
    try
    {
        fiu_do_on(FailPoints::smt_cleaner_request_for_many_objects_fails,
        {
            if (step.size() > 2)
                throw Exception(ErrorCodes::S3_ERROR, "Injected failure of a request for {} objects", step.size());
        });
        SharedMergeTree::removeObjects(storage.overlay_disk->getObjectStorage(), step, removed);
    }
    catch (...)
    {
        error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        tryLogCurrentException(log);
    }
    countDeletedObjects(removed.size());

    /// Compared one by one, because only what is confirmed may be forgotten.
    UnorderedSetWithMemoryTracking<std::string_view> confirmed;
    for (const auto & object : removed)
        confirmed.insert(object.remote_path);
    fiu_do_on(FailPoints::smt_cleaner_first_object_is_refused,
    {
        /// Not in the request for the last objects, otherwise an object of another record is refused there.
        if (step.front().remote_path.ends_with("/0"))
            confirmed.erase(step.front().remote_path);
    });
    /// Then the answer does not say which object is left.
    if (!error.empty() && confirmed.size() == step.size())
        confirmed.clear();
    const size_t sent = step.size();
    std::erase_if(step, [&](const auto & object) { return confirmed.contains(object.remote_path); });
    if (step.empty())
        return Outcome::Done;

    auto message = fmt::format("The object storage has deleted only {} of {} objects, will try again. The first one that is left is {}",
        sent - step.size(), sent, step.front().remote_path);
    LOG_WARNING(log, "{}", message);
    rememberError(error.empty() ? std::move(message) : std::move(error));
    return Outcome::Failed;
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::deleteObjects(
    const Joined & current, HeldLease & held, SharedMergeTreeKeeper::CleaningPlan & plan)
{
    const auto pace = getPace();
    const auto & marker = current.table->getMarker();
    storage.recovery->lookBeforeDeletion(current);

    /// If one object of a record is left, the record has to stay, and nothing more of it is deleted now.
    UnorderedSetWithMemoryTracking<size_t> failed;
    StoredObjects step;
    UnorderedMapWithMemoryTracking<String, size_t> records_of_step;
    auto delete_step = [&]
    {
        if (deleteStep(current, held, step) == Outcome::Stop)
            return false;
        for (const auto & object : step)
            failed.insert(records_of_step.at(object.remote_path));
        step.clear();
        records_of_step.clear();
        return true;
    };

    /// The object with the highest number can be the manifest, which names all others of its part. So it goes when they are gone.
    for (const bool is_last : {false, true})
    {
        if (is_last)
            FailPointInjection::pauseFailPoint(FailPoints::smt_cleaner_pause_before_last_objects);
        for (size_t i = 0; i < plan.records.size(); ++i)
        {
            for (const auto & part : plan.records[i].unreferenced)
            {
                if (!part.own_blobs)
                    continue;
                const auto id = SharedMergeTree::AttemptID::parse(part.uid);
                const UInt64 last = part.own_blobs - 1;
                for (UInt64 number = is_last ? last : 0; number < (is_last ? part.own_blobs : last) && !failed.contains(i); ++number)
                {
                    step.emplace_back(storage.getObjectPath(id.blobKey(marker.incarnation, marker.shards, number)));
                    records_of_step.emplace(step.back().remote_path, i);
                    if (step.size() >= pace.objects_in_one_step && !delete_step())
                        return Outcome::Stop;
                }
            }
        }
        if (!delete_step())
            return Outcome::Stop;
    }

    if (failed.empty())
        return Outcome::Done;
    VectorWithMemoryTracking<SharedMergeTreeKeeper::CleaningPlan::Record> finished;
    for (size_t i = 0; i < plan.records.size(); ++i)
        if (!failed.contains(i))
            finished.push_back(std::move(plan.records[i]));
    plan.records = std::move(finished);
    return Outcome::Failed;
}

void SharedMergeTreeCleaner::appendEmptyEntry(const Joined & current, Int64 newest_entry)
{
    SharedMergeTree::LogEntry entry;
    entry.type = "empty";
    entry.epoch = current.epoch.epoch;
    entry.id = storage.session->makeFence(current).toString();
    entry.resolved = current.attempts->getResolved();
    entry.replica = storage.zookeeper_info.replica_name;
    entry.created = time(nullptr);
    storage.recovery->lookBeforeCommit();
    tryWrite(current, [&]
    {
        current.table->appendEmptyEntry(*current.keeper, current.epoch, entry, newest_entry);
        return true;
    });
}

bool SharedMergeTreeCleaner::removeOldTokens(const Joined & current)
{
    UInt64 listed_generation = 0;
    bool must_list = false;
    {
        std::lock_guard lock(mutex);
        /// No insert since this epoch has begun. An idle table keeps its tokens, so they do not have to be read, unless somebody asks.
        if (tokens.empty() && !is_round_requested)
            return true;
        listed_generation = generation;
        must_list = !is_complete;
    }
    if (must_list)
    {
        const auto listed = current.table->listTokens(*current.keeper, [&](const String & hash)
        {
            std::lock_guard lock(mutex);
            return tokens.contains(hash);
        });
        std::lock_guard lock(mutex);
        if (generation != listed_generation)
            return false;
        for (const auto & node : listed)
            tokens.add(node);
        is_complete = true;
        is_round_requested = false;
        LOG_DEBUG(log, "Read {} deduplication tokens that were created before", listed.size());
    }

    const auto settings = storage.getSettings();
    TokenNodes old;
    {
        std::lock_guard lock(mutex);
        old = tokens.getOld(
            (*settings)[MergeTreeSetting::replicated_deduplication_window],
            (*settings)[MergeTreeSetting::replicated_deduplication_window_seconds]);
    }
    old = findExisting(current, std::move(old));
    if (old.empty())
        return true;

    checkStopped();
    const auto lease = takeLease(current);
    if (!lease)
        return false;
    SCOPE_EXIT({ giveUpLease(current, *lease); });

    const Stopwatch watch;
    for (size_t start = 0; start < old.size(); start += tokens_in_one_step)
    {
        if (watch.elapsedMilliseconds() >= max_round_ms)
            return false;
        const TokenNodes nodes(old.begin() + start, old.begin() + std::min(start + tokens_in_one_step, old.size()));
        if (!current.table->removeTokens(*current.keeper, current.epoch, *lease, nodes, [this] { checkStopped(); }))
            return false;
        std::lock_guard lock(mutex);
        for (const auto & node : nodes)
            tokens.remove(node);
    }
    has_removed_something = true;
    LOG_DEBUG(log, "Removed {} old deduplication tokens", old.size());
    return true;
}

bool SharedMergeTreeCleaner::hasUnusedPatches() const
{
    return storage.updater->getPatchesCount() && (*storage.getSettings())[MergeTreeSetting::remove_unused_patch_parts]
        && !storage.getUnusedPatches().empty();
}

bool SharedMergeTreeCleaner::removeUnusedPatches(const Joined & current)
{
    if (!hasUnusedPatches())
        return true;

    checkStopped();
    /// Only so that the replicas do not all try the same.
    const auto lease = takeLease(current);
    if (!lease)
        return false;
    SCOPE_EXIT({ giveUpLease(current, *lease); });
    return storage.removeUnusedPatches();
}

bool SharedMergeTreeCleaner::removeVoidRanges(const Joined & current)
{
    bool must_check = false;
    TokenNodes known;
    {
        std::lock_guard lock(mutex);
        must_check = must_check_ranges;
        known = range_tokens;
    }
    if (!must_check)
    {
        SharedMergeTreeKeeper::TokenHashes hashes;
        for (const auto & node : known)
            hashes.push_back(node.hash);
        const auto existing = current.table->readTokenNodes(*current.keeper, hashes);
        /// Whoever removes a token looks at the ranges afterwards, and so does the next round after any entry.
        if (std::ranges::equal(existing, known, {}, &SharedMergeTreeKeeper::TokenNode::czxid, &SharedMergeTreeKeeper::TokenNode::czxid))
            return true;
    }

    checkStopped();
    const auto lease = takeLease(current);
    if (!lease)
        return false;
    SCOPE_EXIT({ giveUpLease(current, *lease); });

    {
        std::lock_guard lock(mutex);
        /// Before the ranges are read, so that an entry that is applied meanwhile sets it again.
        must_check_ranges = false;
    }
    bool is_done = false;
    SCOPE_EXIT({
        if (is_done)
            return;
        std::lock_guard lock(mutex);
        must_check_ranges = true;
    });
    auto result = current.table->removeVoidRanges(*current.keeper, current.epoch, [this] { checkStopped(); });
    has_removed_something |= result.removed > 0;
    if (result.removed)
        LOG_DEBUG(log, "Removed {} void ranges, {} are left", result.removed, result.last_tokens.size());
    std::lock_guard lock(mutex);
    range_tokens = std::move(result.last_tokens);
    is_done = result.is_finished;
    return is_done;
}

SharedMergeTreeCleaner::TokenNodes SharedMergeTreeCleaner::findExisting(const Joined & current, TokenNodes nodes)
{
    if (nodes.empty())
        return nodes;

    SharedMergeTreeKeeper::TokenHashes hashes;
    hashes.reserve(nodes.size());
    for (const auto & node : nodes)
        hashes.push_back(node.hash);
    UnorderedMapWithMemoryTracking<String, SharedMergeTreeKeeper::TokenNode> existing;
    for (auto & node : current.table->readTokenNodes(*current.keeper, hashes))
        existing.emplace(node.hash, node);

    std::lock_guard lock(mutex);
    std::erase_if(nodes, [&](const auto & node)
    {
        const auto it = existing.find(node.hash);
        if (it != existing.end() && it->second.czxid == node.czxid)
            return false;
        tokens.remove(node);
        /// An insert has replaced it because its rows were removed.
        if (it != existing.end())
            tokens.add(it->second);
        return true;
    });
    return nodes;
}

bool SharedMergeTreeCleaner::tryWrite(const Joined & current, const std::function<bool()> & send)
{
    auto request = SharedMergeTreeKeeperBackoff::get(*current.keeper)->tryStart();
    if (request.remainingPauseMs())
        return false;
    request.run(send);
    return true;
}

void SharedMergeTreeCleaner::giveUpLease(const Joined & current, const Lease & lease) noexcept
{
    try
    {
        current.table->removeLease(*current.keeper, current.epoch, lease);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot give up the lease on cleaning");
    }
}

std::optional<SharedMergeTreeCleaner::Lease> SharedMergeTreeCleaner::takeLease(const Joined & current)
{
    std::optional<Lease> lease;
    tryWrite(current, [&]
    {
        lease = current.table->takeLease(*current.keeper, current.epoch);
        return lease && lease->is_own;
    });
    if (!lease)
        return {};
    if (lease->is_own)
    {
        had_lease = true;
        observed_lease.reset();
        return lease;
    }

    const auto session_id = current.keeper->getClientID();
    if (!observed_lease || observed_lease->czxid != lease->czxid || observed_lease->session_id != session_id)
        observed_lease = ObservedLease{lease->czxid, session_id};
    else if (observed_lease->watch.elapsedMilliseconds() >= getPace().max_lease_ms)
    {
        LOG_WARNING(log, "Another replica has held the lease on cleaning for {} ms, so it is taken away", observed_lease->watch.elapsedMilliseconds());
        current.table->removeLease(*current.keeper, current.epoch, *lease);
        observed_lease.reset();
    }
    return {};
}

}
