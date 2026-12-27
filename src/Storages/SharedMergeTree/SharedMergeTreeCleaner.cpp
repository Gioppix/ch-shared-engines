#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>

#include <Core/BackgroundSchedulePool.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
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
}

namespace FailPoints
{
    extern const char smt_slow_deletion_of_objects[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period_random_add;
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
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
/// So that the time in milliseconds cannot overflow.
constexpr Int64 max_lifetime_seconds = 100LL * 365 * 24 * 3600;
constexpr UInt64 minutes_in_window = 60;
/// Another replica can have released the last reference of a part and then died before it has deleted the part.
constexpr UInt64 max_referenced_age_ms = 3600 * 1000;

struct Pace
{
    /// The limit of S3 for one request.
    size_t objects_in_one_step = 1000;
    /// The deletion of the objects of one entry can take longer than `max_lease_ms`, so the lease is replaced in between.
    UInt64 renew_lease_ms = 60 * 1000;
    /// A holder that keeps the same lease for that long hangs.
    UInt64 max_lease_ms = 3 * 60 * 1000;
    UInt64 pause_ms = 0;
};

Pace getPace()
{
    Pace pace;
    fiu_do_on(FailPoints::smt_slow_deletion_of_objects,
    {
        pace.objects_in_one_step = 1;
        pace.renew_lease_ms = 500;
        pace.max_lease_ms = 1500;
        pace.pause_ms = 300;
    });
    return pace;
}

}

void SharedMergeTreeKnownTokens::add(const TokenNode & node)
{
    auto [it, inserted] = nodes.emplace(node.hash, node);
    if (!inserted && it->second.czxid < node.czxid)
        it->second = node;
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
}

SharedMergeTreeCleaner::~SharedMergeTreeCleaner()
{
    stop();
}

void SharedMergeTreeCleaner::start()
{
    stopped = false;
    task->activate();
    /// An idle table keeps its tokens, so nothing has to be read for it.
    std::lock_guard lock(mutex);
    if (!tokens.empty())
        scheduleNextRun();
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
        must_check_ranges = true;
    }
    task->schedule();
}

void SharedMergeTreeCleaner::onEntry(const SharedMergeTree::LogEntry & entry, Int64 czxid, Int64 ctime) noexcept
{
    try
    {
        /// First, because the entry itself has to go one day, too.
        scheduleNextRun();

        std::lock_guard lock(mutex);
        setDue();
        must_check_ranges |= !entry.void_ranges.empty();
        /// If memory is short, the next round reads them from Keeper.
        const bool was_complete = std::exchange(is_complete, false);
        for (const auto & hash : entry.tokens)
            tokens.add({hash, czxid, ctime});
        is_complete = was_complete;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remember new deduplication tokens");
    }
}

void SharedMergeTreeCleaner::onNewEpoch()
{
    std::lock_guard lock(mutex);
    tokens.clear();
    is_complete = false;
    ++generation;
    must_check_ranges = true;
    /// The table can have garbage that nobody has removed yet.
    setDue();
    scheduleNextRun();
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

void SharedMergeTreeCleaner::scheduleNextRun()
{
    const auto settings = storage.getSettings();
    const UInt64 max_random_ms = 1000 * (*settings)[MergeTreeSetting::cleanup_delay_period_random_add];
    const UInt64 delay_ms = 1000 * std::max<UInt64>(1, (*settings)[MergeTreeSetting::cleanup_delay_period])
        + std::uniform_int_distribution<UInt64>(0, max_random_ms)(thread_local_rng);
    std::lock_guard lock(schedule_mutex);
    task->scheduleAfter(delay_ms, /*overwrite=*/ std::exchange(is_waiting_for_age, false));
}

void SharedMergeTreeCleaner::scheduleRunForHeldEntries()
{
    std::optional<Int64> missing_age_ms;
    for (const auto & [_, entry] : holding.entries)
        missing_age_ms = std::min(missing_age_ms.value_or(std::numeric_limits<Int64>::max()), holding.getMissingAge(entry));
    if (!missing_age_ms)
        return;
    std::lock_guard lock(schedule_mutex);
    /// Not if a new entry has scheduled a round already.
    if (task->scheduleAfter(std::max<Int64>(1000, *missing_age_ms), /*overwrite=*/ false))
        is_waiting_for_age = true;
}

void SharedMergeTreeCleaner::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeCleaner::run");
    {
        std::lock_guard lock(schedule_mutex);
        is_waiting_for_age = false;
    }
    /// `wakeup` starts it again.
    if (isStopped())
        return;

    const auto current = storage.session->tryGetJoined();
    bool is_done = current != nullptr;
    had_lease = false;
    round_error.clear();
    UInt64 seen_events = 0;
    {
        std::lock_guard lock(mutex);
        seen_events = due_events;
    }
    auto run_step = [&](const char * what, auto && step)
    {
        if (!current || isStopped())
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
    run_step("remove old deduplication tokens", [&] { return removeOldTokens(*current); });
    /// Afterwards, because a range goes when its last token is gone.
    run_step("remove void ranges", [&] { return removeVoidRanges(*current); });
    run_step("remove unused parts", [&] { return removeGarbage(*current); });
    if (isStopped())
        return;
    if (had_lease)
        writeLastCleaning(*current);
    if (!is_done)
        scheduleNextRun();
    if (!had_lease || !round_error.empty())
        return;
    /// A good round has removed all that could go. In a busy table something new waits always, but not for longer than since now.
    std::lock_guard lock(mutex);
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
            *current.keeper, current.epoch, storage.zookeeper_info.replica_name, time(nullptr), round_error);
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
        const auto [it, inserted] = observed_epochs.try_emplace(epoch.epoch, ObservedEpoch{epoch, session_id});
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
        bool is_closed = false;
        if (!tryWrite(current, [&]
            {
                is_closed = table.closeInactiveEpoch(keeper, current.epoch, it->second.epoch, close);
                return is_closed;
            }))
            return false;
        /// If somebody has used it, the time begins again with the next read.
        observed_epochs.erase(it);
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

bool SharedMergeTreeCleaner::removeGarbage(const Joined & current)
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
    holding.max_ctime = lease->ctime - 1000 * lifetime;
    holding.max_ctime_of_dropped = lease->ctime - 1000 * std::max(lifetime, dropped_lifetime);

    if (referenced_watch.elapsedMilliseconds() >= max_referenced_age_ms)
    {
        holding.referenced.clear();
        referenced_watch.restart();
    }

    const Stopwatch watch;
    size_t removed_entries = 0;
    size_t removed_parts = 0;
    SCOPE_EXIT({
        if (removed_entries)
            LOG_DEBUG(log, "Removed {} entries of the log and {} parts", removed_entries, removed_parts);
    });
    while (true)
    {
        const std::string_view obstacle = findObstacle();
        holding.holds_all = !obstacle.empty();
        const auto found = table.findGarbage(keeper, current.epoch, entries_in_one_step, holding);
        if (holding.holds_all && found.newly_held)
            LOG_WARNING(log, "{}, so {} entries of the log have to stay", obstacle, found.held);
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
                appendEmptyEntry(current, found.newest_entry);
            if (found.is_finished)
                scheduleRunForHeldEntries();
            return found.is_finished;
        }

        table.removeEntries(keeper, current.epoch, found.empty_entries);
        removed_entries += found.empty_entries.size();

        bool has_failed = false;
        for (const auto & garbage : found.garbage)
        {
            if (watch.elapsedMilliseconds() >= max_round_ms)
                return false;
            /// Only between two entries. If the limit stopped the deletion in the middle, a large entry would never be finished.
            if (!findObstacle().empty())
                break;
            const auto outcome = removeGarbage(current, held, garbage);
            if (outcome == Outcome::Stop)
            {
                if (const auto reason = findObstacle(); !reason.empty())
                    rememberError(String(reason));
                return false;
            }
            if (outcome == Outcome::Failed)
            {
                has_failed = true;
                continue;
            }
            ++removed_entries;
            removed_parts += garbage.parts.size();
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
    const UInt64 max_objects = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_deleted_objects_per_hour];
    if (max_objects && getObjectsDeletedInLastHour() >= max_objects)
        return "This replica has deleted `shared_merge_tree_max_deleted_objects_per_hour` objects in the last hour";
    return {};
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

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::removeGarbage(const Joined & current, HeldLease & held, const Garbage & garbage)
{
    while (true)
    {
        checkStopped();
        if (!SharedMergeTree::isObjectDeletionEnabled())
            return Outcome::Stop;
        std::optional<SharedMergeTreeKeeper::CleaningPlan> plan;
        if (!tryWrite(current, [&]
            {
                plan = current.table->beginCleaning(*current.keeper, current.epoch, garbage);
                return plan && plan->has_changed_list;
            }))
            return Outcome::Stop;
        /// Another cleaner has finished it.
        if (!plan)
            return Outcome::Done;

        if (const auto outcome = deleteObjects(current, held, plan->unreferenced); outcome != Outcome::Done)
            return outcome;

        bool is_finished = false;
        if (!tryWrite(current, [&]
            {
                is_finished = current.table->finishCleaning(*current.keeper, current.epoch, *plan);
                return is_finished;
            }))
            return Outcome::Stop;
        if (is_finished)
        {
            for (const auto & part : plan->unreferenced)
                for (const auto & dep : part.deps)
                    holding.referenced.erase(dep.uid);
            return Outcome::Done;
        }
        /// Another cleaner has changed the list. The parts are divided again, and to delete an object twice does no harm.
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
    try
    {
        const auto removed = SharedMergeTree::removeObjects(storage.overlay_disk->getObjectStorage(), step);
        countDeletedObjects(removed.size());
        if (removed.size() != step.size())
        {
            auto message = fmt::format("The object storage has deleted only {} of {} objects, will try again. The first one of them is {}",
                removed.size(), step.size(), step.front().remote_path);
            LOG_WARNING(log, "{}", message);
            rememberError(std::move(message));
            return Outcome::Failed;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot delete {} objects, will try again. The first one of them is {}",
            step.size(), step.front().remote_path));
        rememberError(getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        return Outcome::Failed;
    }
    step.clear();
    return Outcome::Done;
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::deleteObjects(const Joined & current, HeldLease & held, const RemovedParts & parts)
{
    const auto pace = getPace();
    const auto & marker = current.table->getMarker();
    StoredObjects objects;
    /// The object with the highest number can be the manifest, which names all others of its part. So it goes when they are gone.
    StoredObjects last_objects;

    auto delete_step = [&](StoredObjects & step) { return deleteStep(current, held, step); };

    for (const auto & part : parts)
    {
        const auto id = SharedMergeTree::AttemptID::parse(part.uid);
        for (UInt64 number = 0; number < part.own_blobs; ++number)
        {
            auto & target = number + 1 == part.own_blobs ? last_objects : objects;
            target.emplace_back(storage.getObjectPath(id.blobKey(marker.incarnation, marker.shards, number)));
            if (objects.size() < pace.objects_in_one_step)
                continue;
            if (const auto outcome = delete_step(objects); outcome != Outcome::Done)
                return outcome;
        }
    }
    if (const auto outcome = delete_step(objects); outcome != Outcome::Done)
        return outcome;

    for (size_t start = 0; start < last_objects.size(); start += pace.objects_in_one_step)
    {
        StoredObjects step(
            last_objects.begin() + start, last_objects.begin() + std::min(start + pace.objects_in_one_step, last_objects.size()));
        if (const auto outcome = delete_step(step); outcome != Outcome::Done)
            return outcome;
    }
    return Outcome::Done;
}

bool SharedMergeTreeCleaner::sweep(const JoinedPtr & joined)
{
    const auto settings = storage.getSettings();
    const Int64 period = std::min<Int64>((*settings)[MergeTreeSetting::shared_merge_tree_sweep_period].totalSeconds(), max_lifetime_seconds);
    if (!period || !findObstacle().empty() || sweep_watch.elapsedMilliseconds() < sweep_wait_ms)
        return true;

    auto & keeper = *joined->keeper;
    const auto & table = *joined->table;
    checkStopped();
    const auto lease = takeLease(*joined);
    if (!lease)
        return false;
    HeldLease held{*lease};
    SCOPE_EXIT({ giveUpLease(*joined, held.lease); });

    /// By the clock of Keeper, so that the replicas agree.
    const Int64 now = lease->ctime / 1000;
    auto wait = [&](Int64 seconds)
    {
        sweep_wait_ms = 1000 * std::clamp<Int64>(seconds, 1, period);
        sweep_watch.restart();
    };
    const auto times = table.readSweepTimes(keeper, joined->epoch);
    if (times.swept && *times.swept + period > now)
    {
        wait(*times.swept + period - now);
        return true;
    }
    if (times.swept && *times.swept > times.last_change + quiet_period_seconds)
    {
        wait(period);
        return true;
    }

    auto get_live = [&]
    {
        if (!storage.updater->waitForHead(joined, [&] { checkStopped(); }, max_round_ms))
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Cannot apply the log of the table within {} ms", max_round_ms);
        SharedMergeTreeKeeper::UIDs result;
        for (const auto & part : storage.updater->getSnapshot().parts)
            result.insert(part.record->uid);
        return result;
    };
    auto finish = [&](String error)
    {
        if (!error.empty())
            LOG_ERROR(log, "The sweep has deleted nothing. {}", error);
        round_sweep = SharedMergeTreeKeeper::Sweep{now, std::move(error)};
        wait(period);
        return true;
    };

    /// A cache lists nothing.
    auto object_storage = storage.overlay_disk->getObjectStorage();
    while (auto underlying = object_storage->getUnderlying())
        object_storage = std::move(underlying);
    const auto & marker = table.getMarker();
    const auto prefix = storage.getObjectPath("");
    size_t listed = 0;
    auto list = [&](const String & path, const auto & add)
    {
        for (auto it = object_storage->iterate(path, /*max_keys=*/ 0, /*with_tags=*/ false, /*start_after=*/ {}); it->isValid(); it->next())
        {
            if (++listed % listed_objects_in_one_step == 0)
            {
                checkStopped();
                if (!keepLease(*joined, held))
                    return false;
            }
            add(*it->current());
        }
        return true;
    };

    /// Only a hint, to keep the list short: it is older than the objects. The proof comes later.
    const auto live = get_live();
    const Int64 max_modification_time = now - std::min<Int64>(
        (*settings)[MergeTreeSetting::shared_merge_tree_orphaned_objects_lifetime].totalSeconds(), max_lifetime_seconds);
    MapWithMemoryTracking<String, bool> is_old_by_uid;
    size_t foreign_objects = 0;
    for (UInt64 shard = 0; shard < marker.shards; ++shard)
    {
        const bool is_complete_list = list(fmt::format("{}{:02x}/{}/", prefix, shard, marker.incarnation), [&](const RelativePathWithMetadata & object)
        {
            const auto uid = SharedMergeTree::AttemptID::tryParseBlobKey(
                std::string_view(object.relative_path).substr(prefix.size()), marker.incarnation, marker.shards);
            if (!uid)
            {
                if (!foreign_objects++)
                    LOG_WARNING(log, "The object {} has a name that no object of this table can have, so it stays", object.relative_path);
                return;
            }
            if (live.contains(*uid))
                return;
            const bool is_old = object.metadata && object.metadata->is_last_modified_known
                && object.metadata->last_modified.epochTime() <= max_modification_time;
            /// One object that is young or whose age is not known protects all of its part.
            is_old_by_uid.try_emplace(*uid, true).first->second &= is_old;
        });
        if (!is_complete_list)
            return false;
    }

    /// Everything is counted before the first deletion: if a defect made live parts look like orphans, each one would be too many.
    VectorWithMemoryTracking<String> candidates;
    for (const auto & [uid, is_old] : is_old_by_uid)
        if (is_old)
            candidates.push_back(uid);
    auto find_orphans = [&](size_t start, size_t count)
    {
        const auto first = candidates.begin() + start;
        return table.findOrphans(keeper, joined->epoch, {first, first + std::min(count, candidates.size() - start)}, get_live);
    };
    if (candidates.empty())
        return finish({});
    const auto found = find_orphans(0, candidates.size());
    auto check_epochs = [&](const SharedMergeTreeKeeper::Orphans & orphans)
    {
        if (orphans.unknown.empty())
            return true;
        /// From now on this replica deletes nothing of the table any more.
        has_lost_writes = true;
        return false;
    };
    if (!check_epochs(found))
        return finish(fmt::format("Keeper knows nothing about the epoch of {} parts that have objects, so it has lost writes. One of them is {}",
            found.unknown.size(), *found.unknown.begin()));
    const UInt64 max_orphans = (*settings)[MergeTreeSetting::shared_merge_tree_max_orphaned_parts_in_sweep];
    if (max_orphans && found.uids.size() > max_orphans)
        return finish(fmt::format("The objects of {} parts belong to nobody, which is more than the setting "
            "`shared_merge_tree_max_orphaned_parts_in_sweep` ({}) allows. One of them is {}", found.uids.size(), max_orphans, *found.uids.begin()));

    candidates.assign(found.uids.begin(), found.uids.end());
    size_t deleted_parts = 0;
    for (size_t start = 0; start < candidates.size(); start += orphans_in_one_step)
    {
        /// The proof again, now after the list of exactly the objects that go.
        UnorderedMapWithMemoryTracking<String, StoredObjects> objects;
        for (size_t i = start; i < std::min(start + orphans_in_one_step, candidates.size()); ++i)
        {
            auto directory = SharedMergeTree::AttemptID::parse(candidates[i]).blobKey(marker.incarnation, marker.shards, 0);
            directory.pop_back();
            if (!list(prefix + directory, [&](const RelativePathWithMetadata & object) { objects[candidates[i]].emplace_back(object.relative_path); }))
                return false;
        }
        const auto orphans = find_orphans(start, orphans_in_one_step);
        if (!check_epochs(orphans))
            return finish("Keeper has lost writes during the sweep");
        StoredObjects step;
        const auto pace = getPace();
        for (const auto & uid : orphans.uids)
        {
            for (auto & object : objects[uid])
            {
                step.push_back(std::move(object));
                if (step.size() < pace.objects_in_one_step)
                    continue;
                if (deleteStep(*joined, held, step) != Outcome::Done)
                    return false;
            }
            ++deleted_parts;
        }
        if (deleteStep(*joined, held, step) != Outcome::Done)
            return false;
    }
    LOG_INFO(log, "The sweep has deleted the objects of {} parts that belonged to nobody", deleted_parts);
    return finish({});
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
    LOG_DEBUG(log, "Removed {} old deduplication tokens", old.size());
    return true;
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
