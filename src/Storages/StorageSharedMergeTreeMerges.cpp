#include <Storages/StorageSharedMergeTree.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsCollector.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>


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
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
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

std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> StorageSharedMergeTree::selectPartitionMerge(
    const String & partition_id, const CheckCancelled & check_cancelled)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::selectPartitionMerge");
    if (merger_mutator.merges_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

    SharedMergeTreeMergeTask::Selected res;
    res.table_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    const auto joined = session->getJoined();
    const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled);
    res.metadata_snapshot = candidates.metadata_snapshot;

    auto choices = merger_mutator.selectAllPartsToMergeWithinPartition(
        candidates.metadata_snapshot,
        std::make_shared<SharedMergeTreePartsCollector>(candidates.snapshot, candidates.predicate),
        candidates.predicate,
        partition_id,
        /*force_full_partition_merge=*/ false,
        /*skip_merged_partition=*/ false);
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
    res.assignment = tryAssign(candidates, partition_id, res.job);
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
    std::lock_guard lock(merges_mutex);
    running_merges.insert(&merge);
    return [this, &merge]
    {
        std::lock_guard unregister_lock(merges_mutex);
        running_merges.erase(&merge);
        merge_ended.notify_all();
    };
}

void StorageSharedMergeTree::onApplied(const SharedMergeTreePartsUpdater::AppliedEntry & entry) noexcept
{
    if (entry.removed.empty())
        return;
    stopMerges([&](const auto & merge)
    {
        /// Its own commit removes its inputs too.
        return merge.getJob().uid != entry.id && std::ranges::any_of(entry.removed, [&](const auto & uid) { return merge.hasInput(uid); });
    });
}

void StorageSharedMergeTree::onJoined(const SharedMergeTreeSession::JoinedPtr & joined) noexcept
{
    stopMerges([&](const auto & merge) { return !merge.isOf(*joined); });
}

ActionLock StorageSharedMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();
    return {};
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

    String partition_id;
    if (partition)
    {
        partition_id = getPartitionIDFromQuery(partition, query_context);
    }
    else
    {
        /// There is no selector yet, so take the partition with the most parts.
        std::map<String, size_t> counts;
        for (const auto & part : updater->getSnapshot().parts)
            ++counts[part.info.getPartitionId()];
        if (counts.empty())
            return cannot_optimize("There are no parts");
        partition_id = std::ranges::max_element(counts, {}, [](const auto & count) { return count.second; })->first;
    }

    /// A part that is not open yet cannot be merged.
    updater->getOpenedParts(check_cancelled, partition_id);

    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    do
    {
        check_cancelled();
        /// Without an assignment, another job was assigned in the partition at the same moment. If it has taken these parts, the
        /// next look says so. What was selected before still has the directory of the new part, so it goes first.
        selected = SharedMergeTreeMergeTask::Selected{};
        selected = selectPartitionMerge(partition_id, check_cancelled);
    } while (selected && !selected->assignment);
    if (!selected)
        return cannot_optimize(selected.error().explanation.text);

    const auto merge = std::make_shared<SharedMergeTreeMergeTask>(
        *this, std::move(*selected), [](bool) {}, CurrentThread::getGroup(), query_status);
    const auto registration = registerMerge(*merge);
    /// Whatever was applied before the merge was in the list has not stopped it.
    const auto joined = session->tryGetJoined();
    size_t live_inputs = 0;
    for (const auto & part : updater->getSnapshot({partition_id}).parts)
        live_inputs += merge->hasInput(part.record->uid);
    if (shutdown_called || !joined || !merge->isOf(*joined) || live_inputs != merge->getJob().inputs.size())
        merge->stop();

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

}
