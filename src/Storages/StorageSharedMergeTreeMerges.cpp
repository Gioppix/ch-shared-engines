#include <Storages/StorageSharedMergeTree.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsCollector.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/thread_local_rng.h>

#include <algorithm>
#include <ranges>


namespace CurrentMetrics
{
    extern const Metric BackgroundMergesAndMutationsPoolTask;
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
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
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
}

namespace Setting
{
    extern const SettingsBool optimize_throw_if_noop;
}

using namespace SharedMergeTree;

namespace
{

/// Each one costs requests to Keeper, although memory says that there is something to merge.
constexpr size_t max_partitions_in_round = 3;

/// For a look at the parts in memory, before Keeper is asked.
class LocalMergePredicate final : public IMergePredicate
{
public:
    std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override
    {
        if (left.info.getPartitionId() != right.info.getPartitionId())
            return std::unexpected(PreformattedMessage::create("Parts {} and {} belong to different partitions", left.name, right.name));
        return {};
    }
    PartsRange getPatchesToApplyOnMerge(const PartsRange &) const override { return {}; }
};

/// With the limits for the size and the memory of a merge. Returns nothing if no merge is allowed at all: for the selector, 0 bytes
/// would mean that there is no limit.
std::optional<MergeSelectorApplier> tryMakeMergeSelector(const MergeTreeData & storage, bool aggressive)
{
    /// With few free slots in the pool, only small merges are allowed.
    const auto max_bytes = CompactionStatistics::getMaxSourcePartsBytesForMerge(storage);
    if (!max_bytes)
        return {};
    return std::make_optional<MergeSelectorApplier>(
        std::vector<MergeConstraint>{
            {max_bytes, CompactionStatistics::getMaxResultPartRowsCount(storage), CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(storage)}},
        /*merge_with_ttl_allowed_=*/ storage.getTotalMergesWithTTLInMergeList() < (*storage.getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool],
        aggressive,
        /*range_filter_=*/ nullptr,
        storage.getStorageID());
}

std::expected<void, PreformattedMessage> checkNotPostponed(const SharedMergeTreeMergeHints & hints, const String & part_name, UInt64 now)
{
    if (hints.isPostponed(part_name, now))
        return std::unexpected(PreformattedMessage::create("The part {} is in another merge, or its last merge has failed", part_name));
    return {};
}

}

StorageSharedMergeTree::MergeCandidates StorageSharedMergeTree::readMergeCandidates(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled) const
{
    auto to_set = [](const SharedMergeTreePartsUpdater::Snapshot & snapshot)
    {
        ActiveDataPartSet res;
        for (const auto & part : snapshot.parts)
            res.add(part.info, part.record->name);
        return res;
    };

    MergeCandidates res;
    res.joined = joined;

    /// This session has seen all entries that these parts come from, so what is read in it from now on is newer. A join reads the
    /// parts in the new session. If a new session goes on with the epoch, `SharedMergeTreePartsUpdater::resume` has checked that its
    /// log reaches as far as the parts. If the session changes now, `applyToHead` throws.
    const NameSet partition_ids{partition_id};
    auto before = to_set(updater->getSnapshot(partition_ids));
    auto apply_log = [&](zkutil::ZooKeeper &, const Strings &)
    {
        auto now = std::make_shared<SharedMergeTreePartsUpdater::Snapshot>(updater->applyToHead(joined, partition_ids, check_cancelled));
        res.snapshot = now;
        return to_set(*now);
    };
    res.predicate = std::make_shared<SharedMergeTreeMergePredicate>(
        *joined->keeper, SharedMergeTreeJobs(joined->table), std::move(before), apply_log, Strings{partition_id});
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

std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> StorageSharedMergeTree::selectMerge(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const ChooseParts & choose_parts,
    const CheckCancelled & check_cancelled)
{
    if (merger_mutator.merges_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

    SharedMergeTreeMergeTask::Selected res;
    res.table_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled);
    res.metadata_snapshot = candidates.metadata_snapshot;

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
    res.future_part->assign(std::move(parts), /*patch_parts_=*/ {}, /*projection=*/ nullptr);
    res.reserved_space = reserveSpace(bytes);
    res.future_part->updatePath(*this, res.reserved_space.get());

    /// Another query can select the same parts before either of them has a job. And a merge that has lost its job, for example
    /// because the session has ended, needs a moment to stop.
    res.attempt = tryStartPart(joined, 'm', "tmp_merge_" + res.future_part->name);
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
        const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled);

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
    for (const auto & part : updater->getSnapshot({merge.getPartitionId()}).parts)
        live_inputs += merge.hasInput(part.record->uid);
    if (shutdown_called || !joined || !merge.isOf(*joined) || live_inputs != merge.getJob().inputs.size())
        merge.stop();
    return res;
}

void StorageSharedMergeTree::onApplied(const LogEntry & entry) noexcept
{
    if (!entry.removed.empty())
        stopMerges([&](const auto & merge)
        {
            /// Its own commit removes its inputs too.
            return merge.getJob().uid != entry.id
                && std::ranges::any_of(entry.removed, [&](const auto & part) { return merge.hasInput(part.uid); });
        });

    if (entry.added.empty())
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

bool StorageSharedMergeTree::optimize(
    const ASTPtr &,
    const StorageMetadataPtr &,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names &,
    bool cleanup,
    ContextPtr query_context)
{
    if (final)
        throwNotImplemented("OPTIMIZE FINAL");
    if (deduplicate)
        throwNotImplemented("OPTIMIZE DEDUPLICATE");
    if (cleanup)
        throwNotImplemented("OPTIMIZE CLEANUP");

    const auto query_status = query_context->getProcessListElementSafe();
    auto check_cancelled = [&]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    auto cannot_optimize = [&](const String & reason)
    {
        LOG_INFO(log, "Cannot OPTIMIZE table: {}", reason);
        if (query_context->getSettingsRef()[Setting::optimize_throw_if_noop])
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE table: {}", reason);
        return false;
    };

    /// As in `MergeTree`: whoever names a partition wants all of its parts to be merged. Otherwise the limits of merges in the
    /// background apply, because many small parts can need more memory than the server has.
    const std::optional<MergeSelectorApplier> selector = partition ? std::nullopt : tryMakeMergeSelector(*this, /*aggressive=*/ true);
    String partition_id;
    /// A part that is not open yet cannot be merged, so this waits for all that matter.
    if (partition)
    {
        partition_id = getPartitionIDFromQuery(partition, query_context);
        updater->getOpenedParts(check_cancelled, partition_id);
    }
    else
    {
        if (!selector)
            return cannot_optimize("No merge is allowed now, because the limit for its size is 0 bytes");
        updater->getOpenedParts(check_cancelled);

        /// The one with the most parts, but only if there is something to merge.
        const auto snapshot = std::make_shared<const SharedMergeTreePartsUpdater::Snapshot>(updater->getSnapshot());
        const auto may_be_merged = merger_mutator.getPartitionsThatMayBeMerged(
            std::make_shared<SharedMergeTreePartsCollector>(
                snapshot, [](const auto &, const auto &) { return std::expected<void, PreformattedMessage>{}; }),
            std::make_shared<LocalMergePredicate>(),
            *selector);
        std::map<String, size_t> counts;
        for (const auto & part : snapshot->parts)
            if (may_be_merged.contains(part.info.getPartitionId()))
                ++counts[part.info.getPartitionId()];
        if (counts.empty())
            return cannot_optimize("There is nothing to merge");
        partition_id = std::ranges::max_element(counts, {}, [](const auto & count) { return count.second; })->first;
    }

    auto choose_parts = [&](const MergeCandidates & candidates)
    {
        const auto collector = std::make_shared<SharedMergeTreePartsCollector>(
            candidates.snapshot,
            [&](const auto & name, const auto & info) { return candidates.predicate->canUsePartInMerges(name, info); });
        if (selector)
            return merger_mutator.selectPartsToMerge(collector, candidates.predicate, *selector, PartitionIdsHint{partition_id});
        return merger_mutator.selectAllPartsToMergeWithinPartition(
            candidates.metadata_snapshot,
            collector,
            candidates.predicate,
            partition_id,
            /*force_full_partition_merge=*/ false,
            /*skip_merged_partition=*/ false);
    };

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::optimize");
    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    do
    {
        check_cancelled();
        /// Without an assignment, another job was assigned in the partition at the same moment. If it has taken these parts, the
        /// next look says so. What was selected before still has the directory of the new part, so it goes first.
        selected = SharedMergeTreeMergeTask::Selected{};
        selected = selectMerge(session->getJoined(), partition_id, choose_parts, check_cancelled);
    } while (selected && !selected->assignment);
    if (!selected)
        return cannot_optimize(selected.error().explanation.text);

    const auto merge = std::make_shared<SharedMergeTreeMergeTask>(
        *this, std::move(*selected), [](bool) {}, CurrentThread::getGroup(), query_status);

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

    /// The merge is committed, so nothing may turn it into an error any more. Usually the query returns when this server has applied
    /// it, so that it is visible in `system.parts`. Queries of the table wait for it in any case.
    try
    {
        updater->waitForEntry(merge->getEntry(), check_cancelled);
    }
    catch (...)
    {
        tryLogCurrentException(log, "A merge is committed, but the query does not wait until this server has applied it", LogsLevel::information);
    }
    return true;
}

Strings StorageSharedMergeTree::getPartitionsToMerge(const MergeSelectorApplier & selector)
{
    const auto now = SharedMergeTreeMergeHints::getTime();
    merge_hints.removeExpired(now);
    const auto snapshot = std::make_shared<const SharedMergeTreePartsUpdater::Snapshot>(updater->getSnapshot());
    const auto may_be_merged = merger_mutator.getPartitionsThatMayBeMerged(
        std::make_shared<SharedMergeTreePartsCollector>(
            snapshot, [&](const auto & name, const auto &) { return checkNotPostponed(merge_hints, name, now); }),
        std::make_shared<LocalMergePredicate>(),
        selector);

    Strings res;
    for (const auto & partition_id : may_be_merged)
        if (!merge_hints.isPartitionPostponed(partition_id, now))
            res.push_back(partition_id);
    /// Each commit wakes all replicas, and they should not all begin with the same partition.
    std::ranges::shuffle(res, thread_local_rng);
    return res;
}

bool StorageSharedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    if (shutdown_called || merger_mutator.merges_blocker.isCancelled() || areMergesDelayedAfterStartup()
        || (*getSettings())[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment])
        return false;
    /// The merge would be refused by the memory limit, and then its parts would have to wait.
    if (!canEnqueueBackgroundTask())
        return false;
    /// Without a free slot the merge could not be started, and until its job is given up, no other replica could take the parts.
    if (CurrentMetrics::get(CurrentMetrics::BackgroundMergesAndMutationsPoolTask)
        >= static_cast<CurrentMetrics::Value>(getContext()->getMergeMutateExecutor()->getMaxTasksCount()))
        return false;
    const auto joined = session->tryGetJoined();
    if (!joined)
        return false;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::scheduleDataProcessingJob");
    const auto selector = tryMakeMergeSelector(*this, /*aggressive=*/ false);
    if (!selector)
        return false;
    const auto partitions = getPartitionsToMerge(*selector);
    if (partitions.empty())
        return false;

    /// If Keeper is short of memory, inserts and signs of life are more important than jobs.
    auto permit = SharedMergeTreeKeeperBackoff::get(*joined->keeper)->tryStart();
    if (permit.remainingPauseMs())
        return false;

    auto check_cancelled = [this]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    const bool is_assigned = permit.run([&]
    {
        for (const auto & partition_id : partitions | std::views::take(max_partitions_in_round))
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt);
            selected = selectMerge(joined, partition_id, [&](const MergeCandidates & candidates)
            {
                const auto now = SharedMergeTreeMergeHints::getTime();
                for (const auto & listed : candidates.predicate->getPartition(partition_id).jobs)
                    merge_hints.onListedJob(listed.job, now);
                auto can_use_part = [&](const auto & name, const auto & info)
                {
                    auto res = candidates.predicate->canUsePartInMerges(name, info);
                    return res ? checkNotPostponed(merge_hints, name, now) : res;
                };
                return merger_mutator.selectPartsToMerge(
                    std::make_shared<SharedMergeTreePartsCollector>(candidates.snapshot, can_use_part),
                    candidates.predicate,
                    *selector,
                    PartitionIdsHint{partition_id});
            }, check_cancelled);

            if (selected && selected->assignment)
                return true;
            if (selected)
            {
                /// Another replica was faster. Its commit wakes this one, so there is no need to try again now.
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithConflict);
                continue;
            }
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo);
            merge_hints.onNothingSelected(partition_id, SharedMergeTreeMergeHints::getTime());
            LOG_TRACE(log, "Nothing to merge in the partition {}: {}", partition_id, selected.error().explanation.text);
        }
        return false;
    });
    if (!is_assigned)
        return false;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentSuccessful);

    /// Its thread is free now. The commit itself triggers the next round too, but usually before that.
    auto on_completed = [this](bool) { background_operations_assignee.trigger(); };
    return assignee.scheduleMergeMutateTask(std::make_shared<SharedMergeTreeMergeTask>(
        *this, std::move(*selected), on_completed, /*query_thread_group=*/ nullptr, /*query_status_=*/ nullptr));
}

}
