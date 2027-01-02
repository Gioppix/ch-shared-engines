#include <Storages/StorageSharedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/thread_local_rng.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <ranges>

#include <boost/noncopyable.hpp>


namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
    extern const Metric OptimizeFinalThreads;
    extern const Metric OptimizeFinalThreadsActive;
    extern const Metric OptimizeFinalThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event SharedMergeTreeMergeMutationAssignmentAttempt;
    extern const Event SharedMergeTreeMergeMutationAssignmentFailedWithConflict;
    extern const Event SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo;
    extern const Event SharedMergeTreeMergeMutationAssignmentSuccessful;
}

/// How `StorageSharedMergeTree` selects, assigns and runs merges.

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool apply_patches_on_merge;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsSeconds empty_parts_lifetime;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsBool remove_empty_parts;
    extern const MergeTreeSettingsBool shared_merge_tree_disable_merges_and_mutations_assignment;
}

namespace ActionLocks
{
    extern const StorageActionBlockType Cleanup;
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsTTLMerge;
}

namespace FailPoints
{
    extern const char smt_assign_job_conflict[];
    extern const char smt_assignment_pause_before_slot[];
    extern const char smt_merge_predicate_pause_before_log[];
    extern const char smt_merges_long_idle[];
    extern const char smt_merges_no_memory[];
    extern const char smt_merge_selecting_task_reach_memory_limit[];
}

namespace Setting
{
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsBool optimize_throw_if_noop;
}

using namespace SharedMergeTree;

namespace
{

/// Each one costs requests to Keeper, although memory says that there is something to merge.
constexpr size_t max_partitions_in_round = 3;

/// How long a table with work waits at most until it looks again whether there are free slots, or memory for a merge, or whether Keeper takes
/// requests. Such a look reads only the memory of this server.
constexpr double max_wait_seconds = 10;

/// The same after every other round that has neither started its work nor found that there is none, for example because of an open insert, the
/// job of another replica, or an error. Nobody says when that is over. The next look can ask Keeper again, so it comes less often.
constexpr double max_wait_after_refusal_seconds = 30;

/// A merge takes its slot of the pool only when its job exists in Keeper. Until then the assignment holds a place here, for all tables of the
/// server. Otherwise many tables would see the same free slot, and all but one would give up the jobs that they have just created.
class PlaceForAssignment : private boost::noncopyable
{
public:
    explicit PlaceForAssignment(size_t max_tasks)
    {
        auto taken = in_progress.load();
        /// The slots are read after the places. An assignment gives back its place after it has taken a slot, so it is not missed in between.
        while (taken + CurrentMetrics::get(CurrentMetrics::BackgroundMergesAndMutationsPoolTask) < static_cast<CurrentMetrics::Value>(max_tasks))
            if (in_progress.compare_exchange_weak(taken, taken + 1))
            {
                has_place = true;
                return;
            }
    }

    ~PlaceForAssignment()
    {
        if (has_place)
            --in_progress;
    }

    explicit operator bool() const { return has_place; }

private:
    static inline std::atomic<CurrentMetrics::Value> in_progress = 0;
    bool has_place = false;
};

/// Whether a merge that begins at this moment would remove rows or values by a TTL. A merge writes the bounds of the rows that it
/// keeps, so they say what it has left, no matter when and on which server it began.
bool hasExpiredData(const IMergeTreeDataPart & part, const StorageMetadataPtr & metadata_snapshot, time_t time)
{
    if (part.storage.isTTLHeldBack(part.info, *metadata_snapshot))
        return false;
    /// Without all bounds nobody knows.
    if (!part.checkAllTTLCalculated(metadata_snapshot) || !part.storage.hasBoundsOfCurrentTTL(part, *metadata_snapshot, DataTTLKind::Rows)
        || !part.storage.hasBoundsOfCurrentTTL(part, *metadata_snapshot, DataTTLKind::Columns))
        return true;

    const auto & bounds = part.ttl_infos;
    const auto times = {
        bounds.getMinimalNonFinishedRowDeleteTTL(), bounds.getMinimalNonFinishedColumnTTL(), bounds.getMinimalNonFinishedGroupByTTL()};
    return std::ranges::any_of(times, [&](time_t expires) { return expires && expires <= time; });
}

/// Why the parts of a partition cannot be merged together before a mutation goes on: one of them is being mutated, or only some of
/// them have the mutation behind them, or a patch that the merge has to apply is newer than the mutation. Empty if there is no such mutation.
std::optional<PreformattedMessage> getBlockingMutation(
    const String & partition_id, const SharedMergeTreePartsUpdater::Snapshot & snapshot, const SharedMergeTreeMutations & mutations,
    const SharedMergeTreeJobs::PartitionState * state, Int64 required_patch_version)
{
    const auto by_partition = mutations.getByPartition().find(partition_id);
    if (by_partition == mutations.getByPartition().end() || snapshot.parts.empty())
        return {};

    UnorderedSetWithMemoryTracking<String> mutated;
    if (state)
        for (const auto & listed : state->jobs)
            if (listed.job.type == "mutate")
                mutated.insert(listed.job.inputs.begin(), listed.job.inputs.end());

    const auto get_version = [&](const auto & part) { return mutations.getCurrentMutationVersion(partition_id, part.info.getDataVersion()); };
    const auto newest = std::ranges::max(snapshot.parts | std::views::transform(get_version));
    for (const auto & part : snapshot.parts)
    {
        const auto next = by_partition->second.upper_bound(part.info.getDataVersion());
        if (next == by_partition->second.end())
            continue;
        if (get_version(part) != newest || mutated.contains(part.record->name) || next->first < required_patch_version)
            return PreformattedMessage::create(
                "The mutation {} is not finished for the part {}", next->second->znode_name, part.record->name);
    }
    return {};
}

/// For a look at the parts in memory, before Keeper is asked.
class LocalMergePredicate final : public IMergePredicate
{
public:
    std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override
    {
        if (left.info.getPartitionId() != right.info.getPartitionId())
            return std::unexpected(PreformattedMessage::create("Parts {} and {} belong to different partitions", left.name, right.name));
        /// That does not go away by itself, so the table would ask Keeper again and again.
        if (left.projection_names != right.projection_names)
            return std::unexpected(PreformattedMessage::create("Parts {} and {} have different projections", left.name, right.name));
        return {};
    }
    PartsRange getPatchesToApplyOnMerge(const PartsRange &) const override { return {}; }
};

/// With the limits for the size and the memory of a merge. Returns nothing if no merge is allowed at all: for the selector, 0 bytes
/// would mean that there is no limit. With `as_with_free_pool`, the merges that run now do not count.
std::optional<MergeSelectorApplier> tryMakeMergeSelector(const MergeTreeData & storage, bool aggressive, bool as_with_free_pool = false)
{
    /// With few free slots in the pool, only small merges are allowed.
    const auto max_bytes = as_with_free_pool
        ? CompactionStatistics::getMaxSourcePartsBytesForMerge(
            storage, storage.getContext()->getMergeMutateExecutor()->getMaxTasksCount(), /*scheduled_tasks_count=*/ 0)
        : CompactionStatistics::getMaxSourcePartsBytesForMerge(storage);
    if (!max_bytes)
        return {};
    return std::make_optional<MergeSelectorApplier>(
        std::vector<MergeConstraint>{
            {max_bytes, CompactionStatistics::getMaxResultPartRowsCount(storage), CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(storage)}},
        /*merge_with_ttl_allowed_=*/ (as_with_free_pool ? 0 : storage.getTotalMergesWithTTLInMergeList())
            < (*storage.getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool],
        aggressive,
        /*range_filter_=*/ nullptr,
        storage.getStorageID());
}

/// A mutation can delete all rows of a part, but its log entry always adds a part. As `MergeTreeData::clearEmptyParts`.
bool shouldRemoveEmptyPart(const IMergeTreeDataPart & part, const MergeTreeSettings & settings, time_t now)
{
    if (part.rows_count || !settings[MergeTreeSetting::remove_empty_parts])
        return false;
    const Int64 lifetime = settings[MergeTreeSetting::empty_parts_lifetime].totalSeconds();
    return lifetime <= 0 || now - part.modification_time >= lifetime;
}

std::expected<void, PreformattedMessage> checkNotPostponed(const SharedMergeTreeMergeHints & hints, const String & part_name, UInt64 now)
{
    if (hints.isPostponed(part_name, now))
        return std::unexpected(PreformattedMessage::create("The part {} is in another merge, or its last merge has failed", part_name));
    return {};
}

}

StorageSharedMergeTree::MergeCandidates StorageSharedMergeTree::readMergeCandidates(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled,
    bool in_schedule_pool, bool for_mutations) const
{
    while (true)
    {
        auto res = tryReadMergeCandidates(joined, partition_id, check_cancelled, in_schedule_pool, for_mutations);
        /// An `ALTER` can have come after the predicate has got its mutations. The updater publishes the mutation before the structure, so
        /// nothing of it is missing here. Without the mutation, the predicate would not know that the parts have to wait for it.
        if (updater->getMutations()->getAltered() == res.predicate->getMutations().getAltered())
            return res;
        check_cancelled();
    }
}

StorageSharedMergeTree::MergeCandidates StorageSharedMergeTree::tryReadMergeCandidates(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled,
    bool in_schedule_pool, bool for_mutations) const
{
    const bool merges_patches = isPatchPartitionId(partition_id);
    const auto original_partition_id = merges_patches ? getOriginalPartitionIdOfPatch(partition_id) : partition_id;
    auto to_state = [&](const SharedMergeTreePartsUpdater::Snapshot & snapshot)
    {
        SharedMergeTreeMergePredicate::State res{{}, snapshot.mutations};
        for (const auto & part : snapshot.parts)
            res.parts.add(part.info, part.record->name);
        for (const auto & patch : snapshot.patches)
        {
            res.patches.push_back(patch.info);
            if (patch.info.getPartitionId() != partition_id)
                continue;
            res.parts.add(patch.info, patch.record->name);
            res.metadata_versions_of_patches.emplace(patch.record->name, patch.record->metadata_version);
        }
        return res;
    };

    MergeCandidates res;
    res.read_time = time(nullptr);
    res.joined = joined;

    /// This session has seen all entries that these parts come from, so what is read in it from now on is newer. A join reads the
    /// parts in the new session. If a new session goes on with the epoch, `SharedMergeTreePartsUpdater::resume` has checked that its
    /// log reaches as far as the parts. If the session changes now, `applyToHead` throws.
    const NameSet partition_ids{original_partition_id};
    auto before = to_state(updater->getSnapshot(partition_ids));
    auto apply_log = [&](zkutil::ZooKeeper &, const Strings &)
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_merge_predicate_pause_before_log);
        auto now = std::make_shared<SharedMergeTreePartsUpdater::Snapshot>(in_schedule_pool
            ? updater->applyToHeadInBackground(joined, partition_ids)
            : updater->applyToHead(joined, partition_ids, check_cancelled));
        auto state = to_state(*now);
        if (merges_patches)
        {
            /// From here on they are the parts to merge.
            now->parts = std::exchange(now->patches, {});
            std::erase_if(now->parts, [&](const auto & patch) { return patch.info.getPartitionId() != partition_id; });
        }
        res.snapshot = now;
        return state;
    };
    res.predicate = std::make_shared<SharedMergeTreeMergePredicate>(
        *joined->keeper, SharedMergeTreeJobs(joined->table), std::move(before), apply_log,
        merges_patches ? Strings{partition_id, original_partition_id} : Strings{partition_id}, for_mutations);
    /// After the log was applied, so that no source is newer than the structure of the merge.
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    res.metadata_snapshot = metadata_snapshot;
    return res;
}

std::unique_ptr<SharedMergeTreeJobs::Assignment> StorageSharedMergeTree::tryAssign(
    const MergeCandidates & candidates, const String & partition_id, const Job & job) const
{
    const auto & joined = *candidates.joined;
    fiu_do_on(FailPoints::smt_assign_job_conflict, { joined.keeper->set(joined.table->jobsPath(partition_id), "", -1); });
    return SharedMergeTreeJobs(joined.table).tryAssign(
        joined.keeper, joined.epoch, candidates.predicate->getPartition(partition_id), session->makeFence(joined), job);
}

std::expected<MergeTreeData::DataPartsVector, PreformattedMessage> StorageSharedMergeTree::choosePatchesForMerge(
    const MergeCandidates & candidates, const PartsRange & range, Int64 required_version) const
{
    const auto & patches = candidates.snapshot->patches;
    if (patches.empty())
        return DataPartsVector{};

    auto get_version = [](const auto & part) { return part.info.getDataVersion(); };
    const Int64 lowest = std::ranges::min(range | std::views::transform(get_version));
    /// Of the result. The block number of a source without a mutation does not raise it.
    Int64 version = std::max(lowest, required_version);
    for (const auto & part : range)
        version = std::max(version, part.info.mutation);

    UnorderedSetWithMemoryTracking<String> chosen;
    for (const auto & patch : candidates.predicate->getPatchesToApplyOnMerge(range))
    {
        /// The result has at least the version of its newest mutation, so the other sources need all patches up to it in any case. And so does a
        /// merge that removes rows because of their values.
        if (get_version(patch) > version && !(*getSettings())[MergeTreeSetting::apply_patches_on_merge])
            continue;
        chosen.insert(patch.name);
    }
    for (const auto & patch : patches)
        if (chosen.contains(patch.record->name))
            version = std::max(version, get_version(patch));

    DataPartsVector res;
    for (const auto & patch : patches)
    {
        if (get_version(patch) <= lowest || get_version(patch) > version)
            continue;
        /// Whoever reads the result takes this patch for applied, because it has a lower version. This happens if one of the sources has a
        /// mutation that was killed before it has reached the others, or if the patch is required.
        if (!chosen.contains(patch.record->name))
            return std::unexpected(PreformattedMessage::create(
                "The patch part {} has to be applied, but an operation with a lower block number is not finished yet", patch.record->name));
        if (!patch.part)
            return std::unexpected(PreformattedMessage::create("The patch part {} is not open yet", patch.record->name));
        res.push_back(patch.part);
    }
    return res;
}

std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> StorageSharedMergeTree::selectMerge(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const ChooseParts & choose_parts,
    const CheckCancelled & check_cancelled, bool in_schedule_pool, const GetRequiredPatchVersion & get_required_patch_version)
{
    if (merger_mutator.merges_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

    SharedMergeTreeMergeTask::Selected res;
    res.table_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled, in_schedule_pool);
    res.metadata_snapshot = candidates.metadata_snapshot;
    res.read_time = candidates.read_time;

    auto choices = choose_parts(candidates);
    if (!choices)
        return std::unexpected(std::move(choices.error()));
    const auto & range = choices->front().range;

    /// Exactly the parts that the predicate has seen, and not those with the same names at a later moment.
    DataPartsVector parts;
    size_t bytes = 0;
    for (const auto & state : candidates.snapshot->parts)
    {
        if (parts.size() == range.size() || state.info != range[parts.size()].info)
            continue;
        parts.push_back(state.part);
        bytes += state.record->bytes;
        res.job.inputs.push_back(state.record->name);
        res.removed.push_back({state.record->uid, state.record->name, state.record->own_blobs, state.record->own_bytes, state.record->deps});
    }
    if (parts.size() != range.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Selected {} parts to merge, but only {} of them are candidates", range.size(), parts.size());

    res.future_part = std::make_shared<FutureMergedMutatedPart>();
    res.future_part->merge_type = choices->front().merge_type;
    if (isTTLMergeType(res.future_part->merge_type))
    {
        res.ttl_merge_slot = MergeList::TTLMergeSlot(getContext()->getMergeList());
        res.ttl_merge_time = [this, partition_id, type = res.future_part->merge_type] { merger_mutator.rollbackTTLMergeTime(partition_id, type); };
    }
    res.future_part->final = choices->front().merge_coverage == MergeCoverage::FullPartition;
    const auto required_patch_version = get_required_patch_version ? get_required_patch_version(candidates, res.future_part->final) : 0;
    auto patches = choosePatchesForMerge(candidates, range, required_patch_version);
    if (!patches)
        return std::unexpected(SelectMergeFailure{SelectMergeFailure::Reason::CANNOT_SELECT, std::move(patches.error())});
    res.future_part->assign(std::move(parts), std::move(*patches), /*projection=*/ nullptr);
    res.reserved_space = reserveSpace(bytes);
    res.future_part->updatePath(*this, res.reserved_space.get());

    /// Another query can select the same parts before either of them has a job. And a merge that has lost its job, for example
    /// because the session has ended, needs a moment to stop.
    res.attempt = tryStartPart(joined, 'm', {"tmp_merge_" + res.future_part->name});
    if (!res.attempt)
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create(
                "Another merge into the part {} has not ended on this server yet", res.future_part->name)});

    res.job.type = "merge";
    res.job.uid = res.attempt->uid();
    res.job.target = res.future_part->name;
    res.job.created = time(nullptr);
    try
    {
        res.assignment = tryAssign(candidates, partition_id, res.job);
    }
    catch (Exception & e)
    {
        /// Otherwise the background would select the same parts again and again.
        merge_hints.onFailed(res.job, SharedMergeTreeMergeHints::getTime());
        e.addMessage("while the merge of {} into {} ({}) was assigned", fmt::join(res.job.inputs, ", "), res.job.target, res.job.uid);
        throw;
    }
    return res;
}

bool StorageSharedMergeTree::tryAssignAgain(
    SharedMergeTreeMergeTask::Selected & selected, const SharedMergeTreeSession::JoinedPtr & joined, const CheckCancelled & check_cancelled) const
{
    const auto partition_id = selected.future_part->part_info.getPartitionId();
    while (true)
    {
        const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled, /*in_schedule_pool=*/ false);

        MergeTreeDataPartsVector parts;
        for (const auto & state : candidates.snapshot->parts)
        {
            if (parts.size() == selected.removed.size() || state.record->uid != selected.removed[parts.size()].uid)
                continue;
            if (!state.part || !candidates.predicate->canUsePartInMerges(state.record->name, state.info))
                return false;
            parts.push_back(state.part);
        }
        if (parts.size() != selected.removed.size())
            return false;

        const auto ranges = constructPartsRanges({std::move(parts)}, candidates.metadata_snapshot, getStoragePolicy(), time(nullptr));
        const auto & range = ranges.at(0);
        for (size_t i = 1; i < range.size(); ++i)
            if (!candidates.predicate->canMergeParts(range[i - 1], range[i]))
                return false;

        selected.assignment = tryAssign(candidates, partition_id, selected.job);
        if (selected.assignment)
            return true;

        /// Another job was assigned in the partition at the same moment. That does not mean that it has taken these sources, so look
        /// again and do not throw the finished part away.
        check_cancelled();
    }
}

void StorageSharedMergeTree::stopMerges(const std::function<bool(const SharedMergeTreeMergeTask &)> & predicate) noexcept
{
    std::lock_guard lock(merges_mutex);
    for (auto * merge : running_merges)
        if (predicate(*merge))
            merge->stop();
}

scope_guard StorageSharedMergeTree::registerMerge(SharedMergeTreeMergeTask & merge)
{
    scope_guard res = [this, &merge]
    {
        if (merge.isCommitted())
            merge_hints.onCommitted(merge.getJob(), SharedMergeTreeMergeHints::getTime());
        else if (!merge.hasFailed())
            merge_hints.onStopped(merge.getJob());

        std::lock_guard unregister_lock(merges_mutex);
        running_merges.erase(&merge);
        merge_ended.notify_all();
    };

    merge_hints.onStarted(merge.getJob());
    {
        std::lock_guard lock(merges_mutex);
        running_merges.insert(&merge);
    }

    /// Whatever was applied before the merge was in the list has not stopped it.
    const auto joined = session->tryGetJoined();
    size_t live_inputs = 0;
    updater->getSnapshot({merge.getOriginalPartitionId()}).forEachPart([&](const auto & part) { live_inputs += merge.hasInput(part.record->uid); });
    /// One of them can have been killed.
    const auto mutations = updater->getMutations();
    const bool has_all_mutations = std::ranges::all_of(merge.getMutationIDs(), [&](const auto & id) { return mutations->getEntries().contains(id); });
    if (shutdown_called || !joined || !merge.isOf(*joined) || live_inputs != merge.getJob().inputs.size() || !has_all_mutations)
        merge.stop();
    return res;
}

void StorageSharedMergeTree::onApplied(const LogEntry & entry) noexcept
{
    if (!entry.forget_mutations.empty())
        stopMerges([&](const auto & merge)
        {
            return std::ranges::any_of(entry.forget_mutations, [&](const auto & id) { return merge.hasMutation(id); });
        });
    if (entry.mutation || !entry.forget_mutations.empty() || (!entry.removed.empty() && !updater->getMutations()->empty()))
        mutations_task->schedule();
    if (!entry.removed.empty())
        stopMerges([&](const auto & merge)
        {
            /// Its own commit removes its inputs too.
            return merge.getJob().uid != entry.id
                && std::ranges::any_of(entry.removed, [&](const auto & part) { return merge.hasInput(part.uid); });
        });

    if (entry.added.empty() && !entry.mutation)
        return;
    /// Before `startup` and after `shutdown` this does nothing.
    background_operations_assignee.trigger();
}

void StorageSharedMergeTree::onJoined(const SharedMergeTreeSession::JoinedPtr & joined) noexcept
{
    stopMerges([&](const auto & merge) { return !merge.isOf(*joined); });
}

ActionLock StorageSharedMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();
    if (action_type == ActionLocks::PartsTTLMerge)
        return merger_mutator.ttl_merges_blocker.cancel();
    if (action_type == ActionLocks::Cleanup)
        return cleaner->getCleanupLock();
    return {};
}

void StorageSharedMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge || action_type == ActionLocks::PartsTTLMerge)
        background_operations_assignee.trigger();
    else if (action_type == ActionLocks::Cleanup)
        cleaner->wakeup();
}

void StorageSharedMergeTree::optimizeDryRun(const Names &, const StorageMetadataPtr &, bool, const Names &, bool, ContextPtr)
{
    /// The merge would write its files outside of the directories of new parts, so nobody would give them a name.
    throwNotImplemented("OPTIMIZE DRY RUN");
}

std::expected<void, SelectMergeFailure> StorageSharedMergeTree::optimizePartition(
    const String & partition_id, const OptimizeOptions & options, const MergeSelectorApplier * selector)
{
    auto check_cancelled = [&]
    {
        if (options.query_status)
            options.query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    /// A merge of a query runs in its own threads, but it counts for the limit of the pool. There is no slot while it waits.
    const auto executor = getContext()->getMergeMutateExecutor();
    size_t slots = 0;
    auto release_slot = [&] { executor->releaseTaskSlots(std::exchange(slots, 0)); };
    SCOPE_EXIT({ release_slot(); });

    /// For `FINAL`: what the partition was like at the first look. Under steady inserts its newest parts are never free, so only the
    /// parts up to `max_block` are merged. All inserts that were acknowledged before the query are in them.
    struct FirstLook
    {
        Int64 max_block = 0;
        UInt32 max_level = 0;
        Int32 metadata_version = 0;
        /// Of the newest patch part.
        Int64 patch_version = 0;
        VectorWithMemoryTracking<MergeTreePartInfo> patches;
        time_t time = 0;
    };
    std::optional<FirstLook> first;

    Int64 position = 0;
    bool is_busy = false;
    bool is_done = false;
    bool needs_slot = false;
    bool has_newer_parts = false;

    /// Of the updates that were there when the query began. The later ones can come after this merge, and otherwise it would never begin under
    /// steady updates.
    const GetRequiredPatchVersion get_required_patch_version = [&](const MergeCandidates & candidates, bool is_final)
    {
        Int64 version = 0;
        if (!options.deduplicate && !(options.cleanup && is_final))
            return version;
        for (const auto & patch : candidates.snapshot->patches)
            /// It can have been merged with others since then.
            if (!first || std::ranges::any_of(first->patches, [&](const auto & info) { return patch.info.contains(info); }))
                version = std::max(version, patch.info.getDataVersion());
        return version;
    };

    auto choose_parts = [&](const MergeCandidates & candidates) -> std::expected<MergeSelectorChoices, SelectMergeFailure>
    {
        auto cannot_select = [](PreformattedMessage reason)
        {
            return std::unexpected(SelectMergeFailure{SelectMergeFailure::Reason::CANNOT_SELECT, std::move(reason)});
        };

        /// They are still those of the last look.
        is_busy = false;
        is_done = false;
        needs_slot = false;
        has_newer_parts = false;

        if (options.deduplicate
            && (candidates.metadata_snapshot->getColumns() != options.deduplicate_metadata_snapshot->getColumns()
                || candidates.metadata_snapshot->getProjections() != options.deduplicate_metadata_snapshot->getProjections()))
            return cannot_select(PreformattedMessage::create("The table columns or projections changed while OPTIMIZE with DEDUPLICATE was running"));

        auto snapshot = candidates.snapshot;
        if (options.final)
        {
            if (!first)
            {
                first.emplace();
                first->metadata_version = candidates.metadata_snapshot->getMetadataVersion();
                first->time = time(nullptr);
                for (const auto & part : snapshot->parts)
                {
                    first->max_block = std::max(first->max_block, part.info.max_block);
                    first->max_level = std::max(first->max_level, part.info.level);
                }
                for (const auto & patch : snapshot->patches)
                {
                    first->patch_version = std::max(first->patch_version, patch.info.getDataVersion());
                    first->patches.push_back(patch.info);
                }
            }

            auto old_parts = std::make_shared<SharedMergeTreePartsUpdater::Snapshot>();
            old_parts->position = snapshot->position;
            for (const auto & part : snapshot->parts)
                if (part.info.min_block <= first->max_block)
                    old_parts->parts.push_back(part);
            snapshot = old_parts;

            /// Only a merge raises the level. So somebody else has merged all of these parts in the meantime, for example the same
            /// query on another replica. The log does not say whether that was with `DEDUPLICATE` or `CLEANUP`. With a TTL, that merge can
            /// have begun before rows expired that have expired by now. That is visible as soon as the part is open.
            is_done = !options.deduplicate && !options.cleanup && snapshot->parts.size() == 1
                && snapshot->parts.front().info.level > first->max_level
                && snapshot->parts.front().record->metadata_version >= first->metadata_version
                && (snapshot->parts.front().info.getDataVersion() >= first->patch_version || candidates.snapshot->patches.empty())
                && (!candidates.metadata_snapshot->hasAnyTTL()
                    || (snapshot->parts.front().part
                        && !hasExpiredData(*snapshot->parts.front().part, candidates.metadata_snapshot, first->time)));
            if (is_done)
                return cannot_select(PreformattedMessage::create("Another merge has merged the partition"));

            /// They were committed while the predicate was read: an insert at the first look, and later only merges of others, because
            /// inserts have higher blocks.
            has_newer_parts = std::ranges::any_of(
                snapshot->parts, [&](const auto & part) { return !candidates.predicate->isKnownFromBefore(part.info); });

            position = snapshot->position;
            /// A partition without any insert so far has nothing to wait for.
            const auto * partition = candidates.predicate->tryGetPartition(partition_id);
            /// A mutation can take hours, so nobody waits for it, as in `ReplicatedMergeTree`.
            if (auto reason = getBlockingMutation(
                    partition_id, *snapshot, *candidates.snapshot->mutations, partition, get_required_patch_version(candidates, /*is_final=*/ true)))
                return cannot_select(std::move(*reason));
            is_busy = partition
                && (std::ranges::any_of(snapshot->parts, [](const auto & part) { return !part.part; })
                    || std::ranges::any_of(partition->committing_blocks, [&](const auto & block) { return block.number <= first->max_block; })
                    || std::ranges::any_of(partition->jobs, [&](const auto & listed)
                    {
                        return std::ranges::any_of(listed.job.inputs, [&](const auto & input)
                        {
                            return MergeTreePartInfo::fromPartName(input, format_version).min_block <= first->max_block;
                        });
                    }));
        }

        const auto collector = std::make_shared<SharedMergeTreePartsCollector>(
            snapshot, [&](const auto & name, const auto & info) { return candidates.predicate->canUsePartInMerges(name, info); });
        auto choices = selector
            ? merger_mutator.selectPartsToMerge(collector, candidates.predicate, *selector, PartitionIdsHint{partition_id})
            : merger_mutator.selectAllPartsToMergeWithinPartition(
                candidates.metadata_snapshot, collector, candidates.predicate, partition_id, options.final, options.skip_merged_partitions);
        if (!choices)
            return choices;

        /// If this merge is refused later, an earlier one into the same part has not ended on this server yet.
        is_busy = options.final;
        if (!slots)
            slots = executor->tryReserveTaskSlots(1);
        needs_slot = !slots;
        if (needs_slot)
        {
            if (const auto type = choices->front().merge_type; isTTLMergeType(type))
                merger_mutator.rollbackTTLMergeTime(partition_id, type);
            return cannot_select(PreformattedMessage::create("All threads for merges are busy"));
        }
        return choices;
    };

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::optimizePartition");
    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    while (true)
    {
        check_cancelled();
        /// A part that is not open yet cannot be merged.
        updater->getOpenedParts(check_cancelled, partition_id);

        /// What was selected before still has the directory of the new part, so it goes first.
        selected = SharedMergeTreeMergeTask::Selected{};
        selected = selectMerge(
            session->getJoined(), partition_id, choose_parts, check_cancelled, /*in_schedule_pool=*/ false, get_required_patch_version);
        if (selected && selected->assignment)
            break;
        /// Another job was assigned in the partition at the same moment. If it has taken these parts, the next look says so.
        if (selected)
            continue;

        if (is_done)
            return {};
        if (needs_slot)
        {
            slots = executor->reserveTaskSlots(1);
            if (!slots)
                throw Exception(ErrorCodes::ABORTED, "The threads for merges are shutting down");
            needs_slot = false;
            continue;
        }
        if (has_newer_parts)
            continue;
        if (!is_busy || selected.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
            return std::unexpected(std::move(selected.error()));

        /// The log does not say that a job was given up, so it also looks from time to time.
        LOG_TRACE(log, "OPTIMIZE FINAL waits in the partition {}: {}", partition_id, selected.error().explanation.text);
        release_slot();
        updater->tryWaitForEntry(position + 1, /*timeout_ms=*/ 1000);
    }

    selected->deduplicate = options.deduplicate;
    selected->deduplicate_by_columns = options.deduplicate_by_columns;
    selected->cleanup = options.cleanup;
    const auto merge = std::make_shared<SharedMergeTreeMergeTask>(
        *this, std::move(*selected), [](bool) {}, CurrentThread::getGroup(), options.query_status);

    try
    {
        while (merge->executeStep())
            check_cancelled();
    }
    catch (...)
    {
        merge->cancel();
        throw;
    }

    /// The merge is committed, and the object storage has its entry if the table has recovery, so from here on nothing may turn it into an
    /// error. Usually the query returns when this server has applied it, so that it is visible in `system.parts`. Queries of the table wait
    /// for it in any case.
    try
    {
        updater->waitForEntry(merge->getEntry(), check_cancelled);
    }
    catch (...)
    {
        tryLogCurrentException(log, "A merge is committed, but the query does not wait until this server has applied it", LogsLevel::information);
    }
    return {};
}

std::expected<void, SelectMergeFailure> StorageSharedMergeTree::optimizeAllPartitions(const OptimizeOptions & options)
{
    struct State
    {
        Strings partition_ids;
        std::atomic<size_t> next = 0;
        std::mutex mutex;
        std::optional<SelectMergeFailure> failure;
    };
    const auto state = std::make_shared<State>();
    NameSet partition_ids;
    for (const auto & part : updater->getSnapshot().parts)
        partition_ids.insert(part.info.getPartitionId());
    state->partition_ids.assign(partition_ids.begin(), partition_ids.end());
    if (state->partition_ids.empty())
        return {};

    /// Each one waits for a slot of its own before it merges. More threads than slots would only wait.
    const auto executor = getContext()->getMergeMutateExecutor();
    const size_t max_threads = std::min(
        state->partition_ids.size(), std::max<size_t>(1, std::min(executor->getMaxTasksCount(), executor->getMaxThreads())));
    ThreadPool pool(
        CurrentMetrics::OptimizeFinalThreads, CurrentMetrics::OptimizeFinalThreadsActive, CurrentMetrics::OptimizeFinalThreadsScheduled, max_threads);
    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGE_MUTATE);
    for (size_t i = 0; i < max_threads; ++i)
    {
        /// Everything by value, because the runner can outlive the variables above if a thread cannot be started.
        runner.enqueueAndKeepTrack([this, state, options]
        {
            try
            {
                for (size_t index = state->next++; index < state->partition_ids.size(); index = state->next++)
                {
                    const auto & partition_id = state->partition_ids[index];
                    auto result = optimizePartition(partition_id, options, /*selector=*/ nullptr);
                    if (result || result.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
                        continue;
                    /// For example, all of its rows have expired in the meantime.
                    if (updater->getSnapshot(NameSet{partition_id}).parts.empty())
                        continue;
                    std::lock_guard lock(state->mutex);
                    if (!state->failure)
                        state->failure = std::move(result.error());
                }
            }
            catch (...)
            {
                /// The query fails, so nobody begins with another partition.
                state->next = state->partition_ids.size();
                throw;
            }
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    if (state->failure)
        return std::unexpected(std::move(*state->failure));
    return {};
}

std::expected<void, SelectMergeFailure> StorageSharedMergeTree::optimizeAnyPartition(const OptimizeOptions & options)
{
    auto cannot_select = [](PreformattedMessage reason)
    {
        return std::unexpected(SelectMergeFailure{SelectMergeFailure::Reason::CANNOT_SELECT, std::move(reason)});
    };

    const auto selector = tryMakeMergeSelector(*this, /*aggressive=*/ true);
    if (!selector)
        return cannot_select(PreformattedMessage::create("No merge is allowed now, because the limit for its size is 0 bytes"));

    const auto snapshot = std::make_shared<const SharedMergeTreePartsUpdater::Snapshot>(updater->getSnapshot());
    const auto may_be_merged = merger_mutator.getPartitionsThatMayBeMerged(
        std::make_shared<SharedMergeTreePartsCollector>(
            snapshot, [](const auto &, const auto &) { return std::expected<void, PreformattedMessage>{}; }),
        std::make_shared<LocalMergePredicate>(),
        *selector);

    MapWithMemoryTracking<String, size_t> counts;
    for (const auto & part : snapshot->parts)
        if (may_be_merged.contains(part.info.getPartitionId()))
            ++counts[part.info.getPartitionId()];
    VectorWithMemoryTracking<std::pair<size_t, String>> partitions;
    for (const auto & [partition_id, count] : counts)
        partitions.emplace_back(count, partition_id);
    std::ranges::sort(partitions, std::greater{});

    /// The one with the most parts goes first. If others merge its parts already, the next one is tried.
    std::expected<void, SelectMergeFailure> result = cannot_select(PreformattedMessage::create("There is nothing to merge"));
    for (const auto & [_, partition_id] : partitions)
    {
        result = optimizePartition(partition_id, options, &*selector);
        if (result)
            break;
    }
    return result;
}

bool StorageSharedMergeTree::optimize(
    const ASTPtr &,
    const StorageMetadataPtr & query_metadata_snapshot,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr query_context)
{
    stopDelayingMergesAfterStartup();

    if (cleanup)
    {
        if (merging_params.mode != MergingParams::Mode::Replacing)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE with CLEANUP table: only ReplacingMergeTree can be CLEANUP");
        if (!(*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");
    }
    if (deduplicate && query_metadata_snapshot->hasProjections())
    {
        const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
        if (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
                "Please drop all projections manually before running the query, "
                "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
                getStorageID().getTableName());
    }

    const auto & query_settings = query_context->getSettingsRef();
    const OptimizeOptions options{
        .query_status = query_context->getProcessListElementSafe(),
        .final = final,
        .skip_merged_partitions = query_settings[Setting::optimize_skip_merged_partitions],
        .deduplicate = deduplicate,
        .deduplicate_by_columns = deduplicate_by_columns,
        .deduplicate_metadata_snapshot = query_metadata_snapshot,
        .cleanup = cleanup};
    auto check_cancelled = [&]
    {
        if (options.query_status)
            options.query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    /// So that all inserts are merged that another server has acknowledged before this query.
    updater->waitForHead(session->getJoined(), check_cancelled);

    std::expected<void, SelectMergeFailure> result;
    if (partition)
    {
        result = optimizePartition(getPartitionIDFromQuery(partition, query_context), options, /*selector=*/ nullptr);
    }
    else if (final)
    {
        result = optimizeAllPartitions(options);
    }
    else
    {
        /// The limits of merges in the background apply, because many small parts can need more memory than the server has. Whoever
        /// names a partition wants all of its parts to be merged, as in `MergeTree`.
        updater->getOpenedParts(check_cancelled);
        result = optimizeAnyPartition(options);
    }

    /// Unlike a merge in the background, one with `DEDUPLICATE` would not run again after a recovery.
    waitForRecovery(updater->getNewestEntry());

    /// Nothing is left to do.
    if (result || result.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
        return true;

    const auto & reason = result.error().explanation.text;
    LOG_INFO(log, "Cannot OPTIMIZE table: {}", reason);
    if (query_settings[Setting::optimize_throw_if_noop])
        throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE table: {}", reason);
    return false;
}

StorageSharedMergeTree::PartitionsToMerge StorageSharedMergeTree::getPartitionsToMerge(const MergeSelectorApplier & selector)
{
    const auto now = SharedMergeTreeMergeHints::getTime();
    merge_hints.removeExpired(now);
    const auto snapshot = std::make_shared<SharedMergeTreePartsUpdater::Snapshot>(updater->getSnapshot());
    /// Patch parts are merged in partitions of their own.
    std::ranges::move(std::exchange(snapshot->patches, {}), std::back_inserter(snapshot->parts));
    const auto may_be_merged = merger_mutator.getPartitionsThatMayBeMerged(
        std::make_shared<SharedMergeTreePartsCollector>(
            snapshot, [&](const auto & name, const auto &) { return checkNotPostponed(merge_hints, name, now); }),
        std::make_shared<LocalMergePredicate>(),
        selector);

    using Work = SharedMergeTreeMergeHints::Work;
    PartitionsToMerge res;
    for (const auto & partition_id : may_be_merged)
        if (!merge_hints.isPartitionPostponed(partition_id, now, Work::Merge))
            res.to_merge.push_back(partition_id);

    const auto settings = getSettings();
    const auto current_time = time(nullptr);
    NameSet with_empty_parts;
    for (const auto & part : snapshot->parts)
        if (part.part && shouldRemoveEmptyPart(*part.part, *settings, current_time) && !merge_hints.isPostponed(part.record->name, now)
            && !merge_hints.isPartitionPostponed(part.info.getPartitionId(), now, Work::RemovalOfEmptyPart))
            with_empty_parts.insert(part.info.getPartitionId());
    res.with_empty_parts.assign(with_empty_parts.begin(), with_empty_parts.end());
    res.has_unopened_parts = std::ranges::any_of(snapshot->parts, [](const auto & part) { return !part.part; });

    /// Each commit wakes all replicas, and they should not all begin with the same partition.
    std::ranges::shuffle(res.to_merge, thread_local_rng);
    std::ranges::shuffle(res.with_empty_parts, thread_local_rng);
    return res;
}

std::expected<MergeSelectorChoices, SelectMergeFailure> StorageSharedMergeTree::selectEmptyPart(
    const MergeCandidates & candidates, const SharedMergeTreePartsCollector::CanUsePart & can_use_part) const
{
    const auto settings = getSettings();
    const auto current_time = time(nullptr);
    for (const auto & part : candidates.snapshot->parts)
    {
        if (!part.part || !shouldRemoveEmptyPart(*part.part, *settings, current_time) || !can_use_part(part.record->name, part.info))
            continue;
        /// A merge of this part alone. It leaves no rows, so its log entry adds nothing.
        return MergeSelectorChoices{MergeSelectorChoice{
            .range = {buildPartProperties(part.part, candidates.metadata_snapshot, getStoragePolicy(), current_time)},
            .range_patches = {},
            .merge_type = MergeType::Regular}};
    }
    return std::unexpected(SelectMergeFailure{
        SelectMergeFailure::Reason::NOTHING_TO_MERGE, PreformattedMessage::create("There is no part without rows that can be removed")});
}

bool StorageSharedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    /// As if the table had found no work for days.
    fiu_do_on(FailPoints::smt_merges_long_idle,
    {
        for (size_t i = 0; i < 1000; ++i)
            assignee.postpone();
    });
    if (shutdown_called || merger_mutator.merges_blocker.isCancelled() || areMergesDelayedAfterStartup()
        || (*getSettings())[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment])
        return false;
    const auto joined = session->tryGetJoined();
    if (!joined)
        return false;

    /// After `return false`, a table waits longer each time, up to 10 minutes, as if it had no work. After a long load it would let the free
    /// slots wait for about a tenth of the time that the load took. So every other end of the round limits the pause, also an exception.
    std::optional<double> max_wait = max_wait_after_refusal_seconds;
    SCOPE_EXIT_SAFE({
        if (max_wait)
            assignee.postpone(/*refused_by_executor=*/ false, max_wait);
    });
    auto look_again_soon = [&]
    {
        max_wait = max_wait_seconds;
        return true;
    };

    /// The merge would be refused by the memory limit, and then its parts would have to wait.
    bool has_memory = canEnqueueBackgroundTask();
    fiu_do_on(FailPoints::smt_merges_no_memory, { has_memory = false; });
    if (!has_memory)
        return look_again_soon();
    /// Without a free slot the merge could not be started, and until its job is given up, no other replica could take the parts.
    if (CurrentMetrics::get(CurrentMetrics::BackgroundMergesAndMutationsPoolTask)
        >= static_cast<CurrentMetrics::Value>(getContext()->getMergeMutateExecutor()->getMaxTasksCount()))
        return look_again_soon();

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::scheduleDataProcessingJob");
    fiu_do_on(FailPoints::smt_merge_selecting_task_reach_memory_limit, { CurrentMemoryTracker::injectFault(); });
    const auto selector = tryMakeMergeSelector(*this, /*aggressive=*/ false);
    const auto partitions = selector ? getPartitionsToMerge(*selector) : PartitionsToMerge{};
    /// A merge comes first: it makes fewer parts to mutate.
    const auto max_bytes_to_mutate = CompactionStatistics::getMaxSourcePartBytesForMutation(*this);
    const auto partitions_with_mutations = getPartitionsWithMutations(max_bytes_to_mutate);
    /// If other tables use many slots, only small merges are allowed, and no mutation. Nothing wakes this table when they have ended.
    auto waits_for_slots = [&]
    {
        if (!max_bytes_to_mutate && !getPartitionsWithMutations(std::numeric_limits<UInt64>::max()).empty())
            return true;
        const auto free_selector = tryMakeMergeSelector(*this, /*aggressive=*/ false, /*as_with_free_pool=*/ true);
        if (!free_selector)
            return false;
        /// Usually the limits are the same. Each log entry with a new part leads to a round, so it must not look at all parts twice then.
        if (selector && selector->merge_with_ttl_allowed == free_selector->merge_with_ttl_allowed
            && selector->merge_constraints.front().max_size_bytes == free_selector->merge_constraints.front().max_size_bytes)
            return false;
        return std::ranges::any_of(getPartitionsToMerge(*free_selector).to_merge, [&](const auto & partition_id)
        {
            return !std::ranges::contains(partitions.to_merge, partition_id);
        });
    };
    if (partitions.to_merge.empty() && partitions.with_empty_parts.empty() && partitions_with_mutations.empty())
    {
        if (waits_for_slots())
            return look_again_soon();
        /// Some work can be left out only because its parts are not open yet, or because it was refused a moment ago.
        if (partitions.has_unopened_parts || merge_hints.hasPostponed(SharedMergeTreeMergeHints::getTime()))
            return true;
        max_wait.reset();
        return false;
    }

    /// Only now, or tables without work would take the places. It is given back when the merge has its slot, or if there is none.
    const PlaceForAssignment place(getContext()->getMergeMutateExecutor()->getMaxTasksCount());
    if (!place)
        return look_again_soon();

    /// If Keeper is short of memory, inserts and signs of life are more important than jobs.
    auto permit = SharedMergeTreeKeeperBackoff::get(*joined->keeper)->tryStart();
    if (permit.remainingPauseMs())
        return look_again_soon();

    auto check_cancelled = [this]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    const auto settings = getSettings();
    const bool can_clean_up = merging_params.mode == MergingParams::Mode::Replacing
        && (*settings)[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
        && (*settings)[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
        && (*settings)[MergeTreeSetting::min_age_to_force_merge_seconds]
        && (*settings)[MergeTreeSetting::min_age_to_force_merge_on_partition_only];
    const GetRequiredPatchVersion get_required_patch_version = [&](const MergeCandidates & candidates, bool is_final)
    {
        Int64 version = 0;
        if (can_clean_up && is_final)
            for (const auto & patch : candidates.snapshot->patches)
                version = std::max(version, patch.info.getDataVersion());
        return version;
    };

    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    using Work = SharedMergeTreeMergeHints::Work;
    auto try_select = [&](const String & partition_id, Work work)
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt);
        selected = selectMerge(
            joined,
            partition_id,
            [&](const MergeCandidates & candidates) -> std::expected<MergeSelectorChoices, SelectMergeFailure>
            {
                const auto now = SharedMergeTreeMergeHints::getTime();
                for (const auto & listed : candidates.predicate->getPartition(partition_id).jobs)
                    merge_hints.onListedJob(listed.job, now);
                auto can_use_part = [&](const auto & name, const auto & info)
                {
                    auto res = candidates.predicate->canUsePartInMerges(name, info);
                    return res ? checkNotPostponed(merge_hints, name, now) : res;
                };
                if (work == Work::RemovalOfEmptyPart)
                    return selectEmptyPart(candidates, can_use_part);
                return merger_mutator.selectPartsToMerge(
                    std::make_shared<SharedMergeTreePartsCollector>(candidates.snapshot, can_use_part),
                    candidates.predicate,
                    *selector,
                    PartitionIdsHint{partition_id});
            }, check_cancelled, /*in_schedule_pool=*/ true, get_required_patch_version);

        if (selected && selected->assignment)
            return true;
        if (selected)
        {
            /// Another replica was faster. Its commit wakes this one, so there is no need to try again now.
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithConflict);
            return false;
        }
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo);
        merge_hints.onNothingSelected(partition_id, SharedMergeTreeMergeHints::getTime(), work);
        LOG_TRACE(log, "Nothing to merge in the partition {}: {}", partition_id, selected.error().explanation.text);
        return false;
    };

    const bool is_assigned = permit.run([&]
    {
        for (const auto & partition_id : partitions.to_merge | std::views::take(max_partitions_in_round))
            if (try_select(partition_id, Work::Merge))
                return true;
        /// Before the mutations: they would only rewrite these parts, and they would be empty again.
        for (const auto & partition_id : partitions.with_empty_parts | std::views::take(max_partitions_in_round))
            if (try_select(partition_id, Work::RemovalOfEmptyPart))
                return true;

        for (const auto & partition_id : partitions_with_mutations | std::views::take(max_partitions_in_round))
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt);
            auto mutation = selectMutation(joined, partition_id, max_bytes_to_mutate, check_cancelled);
            if (!mutation)
                mutation = selectMergeAfterMissedAlter(joined, partition_id, max_bytes_to_mutate, check_cancelled);
            if (mutation && mutation->assignment)
            {
                selected = std::move(*mutation);
                return true;
            }
            if (mutation)
            {
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithConflict);
                continue;
            }
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo);
            merge_hints.onNothingSelected(partition_id, SharedMergeTreeMergeHints::getTime(), Work::Mutation);
        }
        return false;
    });
    if (!is_assigned)
        return true;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentSuccessful);
    FailPointInjection::pauseFailPoint(FailPoints::smt_assignment_pause_before_slot);

    selected->cleanup = can_clean_up && selected->future_part->final;

    /// Its thread is free now. The commit itself triggers the next round too, but usually before that.
    auto on_completed = [this](bool) { background_operations_assignee.trigger(); };
    /// Another engine can have taken the slot in the meantime. Then the job is given up.
    if (!getContext()->getMergeMutateExecutor()->trySchedule(std::make_shared<SharedMergeTreeMergeTask>(
            *this, std::move(*selected), on_completed, /*query_thread_group=*/ nullptr, /*query_status_=*/ nullptr)))
        return look_again_soon();
    max_wait.reset();
    assignee.trigger();
    return true;
}

}
