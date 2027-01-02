#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>

#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <random>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace FailPoints
{
    extern const char smt_orphans_have_no_lifetime[];
    extern const char smt_sweep_pause_after_list[];
    extern const char smt_sweep_pause_before_delete[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds shared_merge_tree_orphaned_objects_lifetime;
    extern const MergeTreeSettingsSeconds shared_merge_tree_sweep_period;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_orphaned_parts_in_sweep;
}

namespace
{

/// Then the next round goes on, so that a large table does not hold back the rest of the cleaning.
constexpr UInt64 max_slice_ms = 10 * 1000;
constexpr size_t objects_between_checks = 1000;
constexpr size_t orphans_in_one_step = 100;
/// After an error, a refused deletion, or while the deletion is held back.
constexpr Int64 retry_seconds = 3600;
/// The same for a sweep that somebody has asked for. Each further try waits twice as long, because it lists the whole table again.
constexpr Int64 min_retry_seconds = 30;
/// The servers write the next mark after so much time.
constexpr Int64 wait_for_mark_seconds = 30;
/// The quiet period: an upload that was given up can arrive so many periods after the last write. A later one has to wait for a write.
constexpr Int64 idle_periods = 7;
/// The age of an object counts from the newest mark, which is some seconds old itself. So an object looks younger than it is.
constexpr Int64 max_age_of_mark_seconds = 4 * wait_for_mark_seconds;

}

struct SharedMergeTreeCleaner::Sweep
{
    /// Behind all caches, because a cache lists nothing.
    ObjectStoragePtr object_storage;
    String prefix;
    /// When the sweep began, by the clock of Keeper in seconds.
    Int64 started = 0;
    Int64 max_modification_time = 0;

    /// The first step: what is old and was not live when the sweep began. That only chooses what to look at.
    UInt64 shard = 0;
    ObjectStorageIteratorPtr iterator;
    SharedMergeTreeKeeper::UIDs live;
    SharedMergeTreeKeeper::UIDs candidates;
    size_t foreign_objects = 0;

    /// The second step: no record names them. But a cleaner can have deleted the objects and then the record since they were listed.
    bool is_listed = false;
    VectorWithMemoryTracking<String> unowned;
    /// The last step: they still have objects. All are counted before the first one goes.
    VectorWithMemoryTracking<String> orphans;
    bool is_counted = false;
    /// The session in which the log was compared with the object storage after that. A new session can belong to a Keeper with older data.
    std::weak_ptr<zkutil::ZooKeeper> compared_in;
    size_t deleted_parts = 0;
};

Int64 SharedMergeTreeCleaner::getSweepPeriod() const
{
    return std::min<Int64>((*storage.getSettings())[MergeTreeSetting::shared_merge_tree_sweep_period].totalSeconds(), max_lifetime_seconds);
}

std::optional<UInt64> SharedMergeTreeCleaner::getSweepDelayMs() const
{
    if (!getSweepPeriod())
        return {};
    const UInt64 elapsed_ms = sweep_watch.elapsedMilliseconds();
    return sweep_wait_ms - std::min(sweep_wait_ms, elapsed_ms);
}

void SharedMergeTreeCleaner::delaySweep(Int64 seconds)
{
    sweep_wait_ms = 1000 * std::max<Int64>(1, seconds);
    sweep_watch.restart();
}

void SharedMergeTreeCleaner::delaySweepAfterError()
{
    Int64 seconds = std::min(retry_seconds, getSweepPeriod());
    if (is_sweep_requested_now)
    {
        seconds = std::min(seconds, next_retry_seconds);
        next_retry_seconds = std::min(2 * next_retry_seconds, retry_seconds);
        /// The request can have been for all tables of the server, and then an error of the object storage was for all of them, too.
        seconds += std::uniform_int_distribution<Int64>(0, seconds / 2)(thread_local_rng);
    }
    delaySweep(seconds);
}

void SharedMergeTreeCleaner::acceptSweepRequest()
{
    is_sweep_requested_now = true;
    /// What `current_sweep` has listed can be older than the reason for the request.
    must_sweep_again = current_sweep != nullptr;
    sweep_wait_ms = 0;
    next_retry_seconds = min_retry_seconds;
}

bool SharedMergeTreeCleaner::scheduleRequestedSweep()
{
    const auto delay_ms = getSweepDelayMs();
    /// Without a wait, the sweep only goes on in the next round.
    if (!is_sweep_requested_now || !sweep_wait_ms || !delay_ms || *delay_ms >= getPeriodMs())
        return false;
    /// A new entry of the log can have scheduled a run already, after the whole period, which can be long.
    scheduleRequestedRun(*delay_ms);
    return true;
}

bool SharedMergeTreeCleaner::sweep(const JoinedPtr & joined)
{
    if (!getSweepPeriod())
    {
        current_sweep.reset();
        return true;
    }
    /// The setting can become 0 at any time. Then there is no delay, and nothing to do.
    if (getSweepDelayMs() != UInt64{0})
        return true;

    /// If something throws, the next try begins from the start, and not in the next round already.
    const Int64 present_retry_seconds = next_retry_seconds;
    delaySweepAfterError();
    auto sweep = std::exchange(current_sweep, {});
    auto wait_for_mark = [&]
    {
        next_retry_seconds = present_retry_seconds;
        delaySweep(wait_for_mark_seconds);
        current_sweep = std::move(sweep);
        return false;
    };
    if (isWaitingForMark())
        return wait_for_mark();
    if (!findObstacle().empty())
        return true;
    if (!sweep)
    {
        sweep = beginSweep(joined);
        if (isWaitingForMark())
            return wait_for_mark();
        if (!sweep)
        {
            if (getSweepDelayMs() != UInt64{0})
                return true;
            next_retry_seconds = present_retry_seconds;
            return false;
        }
    }
    auto go_on_later = [&]
    {
        next_retry_seconds = present_retry_seconds;
        sweep_wait_ms = 0;
        current_sweep = std::move(sweep);
        return false;
    };

    const Stopwatch watch;
    if (!sweep->is_listed)
    {
        if (!listCandidates(*joined, *sweep, watch))
            return go_on_later();
        FailPointInjection::pauseFailPoint(FailPoints::smt_sweep_pause_after_list);
        auto found = findOrphans(joined, sweep->candidates, /*were_orphans=*/ false);
        if (!found)
            return true;
        sweep->unowned.assign(found->begin(), found->end());
        sweep->candidates.clear();
        sweep->live.clear();
    }
    for (; !sweep->unowned.empty(); sweep->unowned.pop_back())
    {
        checkStopped();
        if (watch.elapsedMilliseconds() >= max_slice_ms)
            return go_on_later();
        if (!listOldObjects(*joined, *sweep, sweep->unowned.back()).empty())
            sweep->orphans.push_back(sweep->unowned.back());
    }
    if (!sweep->is_counted)
    {
        /// Not only the ones above the limit stay: if a defect made parts that are needed look like orphans, each one would be too many.
        const UInt64 max_orphans = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_orphaned_parts_in_sweep];
        if (max_orphans && sweep->orphans.size() > max_orphans)
        {
            finishSweep(sweep->started, fmt::format("The objects of {} parts belong to nobody, which is more than the setting "
                "`shared_merge_tree_max_orphaned_parts_in_sweep` ({}) allows, so none of them was deleted. One of them is {}",
                sweep->orphans.size(), max_orphans, sweep->orphans.front()));
            return true;
        }
        sweep->is_counted = true;
    }
    if (!sweep->orphans.empty())
    {
        /// Before the checks, because an error of a round is written to Keeper only if the round had the lease.
        const auto lease = takeLease(*joined);
        if (!lease)
            return go_on_later();
        HeldLease held{*lease};
        SCOPE_EXIT({ giveUpLease(*joined, held.lease); });
        /// The sweep can have begun some rounds ago, in another session.
        if (!checkMarks(*joined))
        {
            rememberError(marks_obstacle->reason);
            if (isWaitingForMark())
                return wait_for_mark();
            current_sweep = std::move(sweep);
            return true;
        }
        /// Once in a session is enough, because no delta is under way for as long as an orphan is old.
        if (sweep->compared_in.lock() != joined->keeper)
        {
            storage.recovery->compareBeforeSweep(*joined);
            sweep->compared_in = joined->keeper;
        }
        switch (deleteOrphans(joined, held, *sweep))
        {
            case Outcome::Done:
                break;
            case Outcome::Stop:
                return go_on_later();
            case Outcome::Failed:
                /// After the delay from above.
                current_sweep = std::move(sweep);
                return true;
        }
        if (has_lost_writes)
            return true;
    }
    if (sweep->deleted_parts)
        LOG_INFO(log, "The sweep has deleted the objects of {} parts that belonged to nobody", sweep->deleted_parts);
    finishSweep(sweep->started, {});
    return true;
}

std::shared_ptr<SharedMergeTreeCleaner::Sweep> SharedMergeTreeCleaner::beginSweep(const JoinedPtr & joined)
{
    checkStopped();
    /// Only for the clock of Keeper, so that all replicas agree about the time. The list needs no lease.
    const auto lease = takeLease(*joined);
    if (!lease)
    {
        sweep_wait_ms = 0;
        return {};
    }
    const Int64 now = lease->ctime / 1000;
    giveUpLease(*joined, *lease);

    const Int64 period = getSweepPeriod();
    if (!period)
        return {};
    Int64 lifetime = std::min<Int64>(
        (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_orphaned_objects_lifetime].totalSeconds(), max_lifetime_seconds);
    /// The setting can come from the configuration of the server, or from an `ATTACH` with a definition, and nobody has checked it then.
    if (joined->table->hasRecovery())
        lifetime = std::max(lifetime, SharedMergeTreeRecovery::min_orphans_lifetime_seconds);
    fiu_do_on(FailPoints::smt_orphans_have_no_lifetime, { lifetime = 0; });
    const auto times = joined->table->readSweepTimes(*joined->keeper, joined->epoch);
    if (times.feature_without_sweep)
    {
        finishSweep(now, fmt::format(
            "Nobody looks for objects that belong to nobody, because the table has the feature `{}`", *times.feature_without_sweep));
        return {};
    }
    /// Another replica can have made the last sweep, and only its result counts.
    has_sweep_failed = times.has_error;
    /// A time in the future is damaged, or the clock of Keeper went back. This sweep replaces it.
    if (times.swept && *times.swept <= now && !is_sweep_requested_now)
    {
        std::optional<Int64> wait;
        if (*times.swept + period > now)
            wait = *times.swept + period - now;
        /// An object that arrived at the end of the quiet period has to become old before the last sweep.
        else if (*times.swept > times.last_change + idle_periods * period + lifetime + max_age_of_mark_seconds)
            wait = period;
        if (wait)
        {
            /// With a random part, so that not all replicas begin at the same time.
            delaySweep(*wait + std::uniform_int_distribution<Int64>(0, *wait / 10)(thread_local_rng));
            return {};
        }
    }

    /// Before the list, because the newest mark tells the age of the objects.
    if (!checkMarks(*joined))
    {
        rememberError(marks_obstacle->reason);
        return {};
    }
    /// Both times are by the clock of the object storage then. The one of Keeper can be wrong by days if it has started from a copy of its data on
    /// another machine, and the objects of inserts that this copy lacks would look old at once.
    Int64 max_modification_time = storage.getTimeOfNewestMark(*joined).value_or(now) - lifetime;
    fiu_do_on(FailPoints::smt_orphans_have_no_lifetime, { max_modification_time = now; });

    auto sweep = std::make_shared<Sweep>();
    sweep->object_storage = storage.overlay_disk->getObjectStorage();
    while (auto underlying = sweep->object_storage->getUnderlying())
        sweep->object_storage = std::move(underlying);
    sweep->prefix = storage.getObjectPath("");
    sweep->started = now;
    sweep->max_modification_time = max_modification_time;
    for (const auto & part : storage.updater->getSnapshot().parts)
        sweep->live.insert(part.record->uid);
    /// This one begins after all requests so far.
    must_sweep_again = false;
    return sweep;
}

bool SharedMergeTreeCleaner::isOldObject(const Sweep & sweep, const RelativePathWithMetadata & object)
{
    return object.metadata && object.metadata->is_last_modified_known
        && object.metadata->last_modified.epochTime() <= sweep.max_modification_time;
}

std::optional<String> SharedMergeTreeCleaner::tryGetUID(const Joined & current, const Sweep & sweep, const String & path)
{
    if (!path.starts_with(sweep.prefix))
        return {};
    const auto & marker = current.table->getMarker();
    const auto id = SharedMergeTree::AttemptID::tryParseBlobKey(
        std::string_view(path).substr(sweep.prefix.size()), marker.incarnation, marker.shards);
    if (!id)
        return {};
    return id->toString();
}

bool SharedMergeTreeCleaner::listCandidates(const Joined & current, Sweep & sweep, const Stopwatch & watch)
{
    const auto & marker = current.table->getMarker();
    for (; sweep.shard < marker.shards; ++sweep.shard, sweep.iterator.reset())
    {
        if (!sweep.iterator)
        {
            checkStopped();
            if (watch.elapsedMilliseconds() >= max_slice_ms)
                return false;
            sweep.iterator = sweep.object_storage->iterate(
                fmt::format("{}{:02x}/{}/", sweep.prefix, sweep.shard, marker.incarnation),
                /*max_keys=*/ 0, /*with_tags=*/ false, /*start_after=*/ {});
        }
        for (size_t i = 1; sweep.iterator->isValid(); sweep.iterator->next(), ++i)
        {
            if (i % objects_between_checks == 0)
            {
                checkStopped();
                /// The iterator stays at this object.
                if (watch.elapsedMilliseconds() >= max_slice_ms)
                    return false;
            }
            const auto object = sweep.iterator->current();
            const auto uid = tryGetUID(current, sweep, object->relative_path);
            if (!uid)
            {
                if (!sweep.foreign_objects++)
                    LOG_WARNING(log, "The object {} has a name that no object of this table can have, so it stays", object->relative_path);
                continue;
            }
            /// Whether its other objects are old, too, is checked later.
            if (isOldObject(sweep, *object) && !sweep.live.contains(*uid))
                sweep.candidates.insert(*uid);
        }
    }
    sweep.is_listed = true;
    return true;
}

StoredObjects SharedMergeTreeCleaner::listOldObjects(const Joined & current, const Sweep & sweep, const String & uid)
{
    const auto & marker = current.table->getMarker();
    auto directory = SharedMergeTree::AttemptID::parse(uid).blobKey(marker.incarnation, marker.shards, 0);
    directory.pop_back();
    StoredObjects result;
    for (auto it = sweep.object_storage->iterate(
             sweep.prefix + directory, /*max_keys=*/ 0, /*with_tags=*/ false, /*start_after=*/ {});
         it->isValid(); it->next())
    {
        const auto object = it->current();
        if (tryGetUID(current, sweep, object->relative_path) != uid)
            continue;
        if (!isOldObject(sweep, *object))
            return {};
        result.emplace_back(object->relative_path);
    }
    return result;
}

std::optional<SharedMergeTreeKeeper::UIDs> SharedMergeTreeCleaner::findOrphans(
    const JoinedPtr & joined, const SharedMergeTreeKeeper::UIDs & candidates, bool were_orphans)
{
    if (candidates.empty())
        return SharedMergeTreeKeeper::UIDs{};

    auto get_live = [&]
    {
        /// Not `waitForHead`: the task that applies the log can be waiting for a thread of the same pool. The parts are read below.
        storage.updater->applyToHeadInBackground(joined, /*partition_ids=*/ {});
        checkStopped();
        SharedMergeTreeKeeper::UIDs live;
        for (const auto & part : storage.updater->getSnapshot().parts)
        {
            /// Nobody can get a uid after it had no owner once.
            if (were_orphans && candidates.contains(part.record->uid))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The part {} is live, but its uid {} belonged to nobody before",
                    part.info.getPartNameForLogs(), part.record->uid);
            live.insert(part.record->uid);
        }
        return live;
    };
    auto found = joined->table->findOrphans(*joined->keeper, joined->epoch, candidates, get_live);
    if (found.unknown.empty())
        return std::move(found.uids);

    /// The time of the last sweep stays as it is. So the next sweep is due at once for all other replicas, and they stop, too.
    has_lost_writes = true;
    auto message = fmt::format("Keeper knows nothing about the epochs of {} parts that have objects, so it has lost writes. "
        "This replica deletes nothing of the table any more. One of the parts is {}", found.unknown.size(), *found.unknown.begin());
    LOG_ERROR(log, "{}", message);
    rememberError(std::move(message));
    return {};
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::deleteOrphans(const JoinedPtr & joined, HeldLease & held, Sweep & sweep)
{
    const Stopwatch watch;
    while (!sweep.orphans.empty())
    {
        /// The proof again, now after a list of exactly the objects that go.
        MapWithMemoryTracking<String, StoredObjects> objects;
        SharedMergeTreeKeeper::UIDs uids;
        const size_t count = std::min(orphans_in_one_step, sweep.orphans.size());
        for (size_t i = sweep.orphans.size() - count; i < sweep.orphans.size(); ++i)
        {
            checkStopped();
            if (!keepLease(*joined, held))
                return Outcome::Stop;
            auto listed = listOldObjects(*joined, sweep, sweep.orphans[i]);
            if (listed.empty())
                continue;
            uids.insert(sweep.orphans[i]);
            objects.emplace(sweep.orphans[i], std::move(listed));
        }
        const auto proven = findOrphans(joined, uids, /*were_orphans=*/ true);
        if (!proven)
            return Outcome::Done;
        FailPointInjection::pauseFailPoint(FailPoints::smt_sweep_pause_before_delete);
        /// A pause after this does no harm: a recovery that begins later takes only what the log in the object storage names, and copies
        /// uncertain inserts before it offers them.
        if (!proven->empty())
            storage.recovery->lookBeforeDeletion(*joined);

        for (size_t i = 0; i < count; ++i, sweep.orphans.pop_back())
        {
            /// Not before the first one, otherwise slow lists could stop every round before it has deleted anything.
            if (i && watch.elapsedMilliseconds() >= max_slice_ms)
                return Outcome::Stop;
            if (const auto obstacle = findObstacle(); !obstacle.empty())
            {
                rememberError(String(obstacle));
                return Outcome::Failed;
            }
            const auto & uid = sweep.orphans.back();
            /// Its epoch can have been closed between two reads. Then the next sweep finds it again.
            if (!proven->contains(uid))
                continue;
            const auto & to_delete = objects.at(uid);
            LOG_INFO(log, "Deleting {} objects that belong to nobody. The first one of them is {}", to_delete.size(), to_delete.front().remote_path);
            const size_t objects_in_one_step = getPace().objects_in_one_step;
            for (size_t start = 0; start < to_delete.size(); start += objects_in_one_step)
            {
                StoredObjects step(to_delete.begin() + start, to_delete.begin() + std::min(start + objects_in_one_step, to_delete.size()));
                if (const auto outcome = deleteStep(*joined, held, step); outcome != Outcome::Done)
                    return outcome;
            }
            ++sweep.deleted_parts;
        }
    }
    return Outcome::Done;
}

void SharedMergeTreeCleaner::finishSweep(Int64 started, String error)
{
    if (!error.empty())
        LOG_ERROR(log, "{}", error);
    has_sweep_failed = !error.empty();
    round_sweep = SharedMergeTreeKeeper::Sweep{started, std::move(error)};
    delaySweep(getSweepPeriod());
    is_sweep_requested_now = std::exchange(must_sweep_again, false);
    /// With a wait, see `scheduleRequestedSweep`. Otherwise it would begin with the next round, and a new entry can have scheduled that one for a
    /// whole period later.
    if (is_sweep_requested_now)
        delaySweep(1);
}

}
