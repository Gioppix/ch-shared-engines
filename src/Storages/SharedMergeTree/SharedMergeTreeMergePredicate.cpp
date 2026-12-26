#include <Storages/SharedMergeTree/SharedMergeTreeMergePredicate.h>

#include <Common/Exception.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

void SharedMergeTreeVirtualParts::addJob(const SharedMergeTree::Job & job)
{
    for (const auto & input : job.inputs)
        targets.emplace(MergeTreePartInfo::fromPartName(input, parts.getFormatVersion()), job.target);
}

String SharedMergeTreeVirtualParts::getContainingPart(const MergeTreePartInfo & info) const
{
    if (auto it = targets.find(info); it != targets.end())
        return it->second;
    return parts.getContainingPart(info);
}

SharedMergeTreeMergePredicate::SharedMergeTreeMergePredicate(
    zkutil::ZooKeeper & keeper,
    const SharedMergeTreeJobs & jobs,
    ActiveDataPartSet before_,
    const ApplyLog & apply_log,
    const Strings & partitions)
    : DistributedMergePredicate(PartitionIdsHint{})
    , before(std::move(before_))
{
    /// Order of actions is important, DO NOT CHANGE.
    /// A block below a part of `before` got its number before that part was committed. So when the open blocks are read,
    /// it is either still open, or it has ended and its part is in `now`, unless that part was removed again.
    /// In the same way, a job that ended before its content was read has its result in `now`, or its inputs are free.
    states = jobs.read(keeper, partitions);
    now = SharedMergeTreeVirtualParts(apply_log(keeper, partitions));

    for (const auto & state : states)
    {
        partition_ids_hint->insert(state.partition);
        committing_blocks.emplace(state.partition, state.committing_blocks);
        for (const auto & listed : state.jobs)
            now.addJob(listed.job);
    }

    /// The first insert into a partition creates its nodes, and nothing removes them.
    for (const auto & partition : partitions)
        if (!partition_ids_hint->contains(partition) && before.getLiveParts().hasPartitionId(partition))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Partition {} has parts, but no block numbers", partition);

    prev_virtual_parts_ptr = &before;
    virtual_parts_ptr = &now;
    committing_blocks_ptr = &committing_blocks;
    mutations_state_ptr = &mutations;
}

const SharedMergeTreeJobs::PartitionState & SharedMergeTreeMergePredicate::getPartition(const String & partition) const
{
    auto it = std::ranges::find(states, partition, &SharedMergeTreeJobs::PartitionState::partition);
    if (it == states.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Partition {} was not read for merges", partition);
    return *it;
}

}
