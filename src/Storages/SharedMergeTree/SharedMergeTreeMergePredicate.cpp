#include <Storages/SharedMergeTree/SharedMergeTreeMergePredicate.h>

#include <Common/Exception.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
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
    State before_,
    const ApplyLog & apply_log,
    const Strings & partitions,
    bool for_mutations_)
    : DistributedMergePredicate(PartitionIdsHint{})
    , before(std::move(before_.parts))
    , before_mutations(std::move(before_.mutations))
    , for_mutations(for_mutations_)
{
    /// Patch parts need two more things that are not read here: the open blocks of their original partition, and the data
    /// versions of its parts. Without them, the base class silently skips its checks for patch parts.
    for (const auto & partition : partitions)
        if (MergeTreePartInfo::getKind(partition) == MergeTreePartInfo::Kind::Patch)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Merges of patch parts in partition {} are not supported yet", partition);

    /// Order of actions is important, DO NOT CHANGE.
    /// A block below a part of `before` got its number before that part was committed. So when the open blocks are read,
    /// it is either still open, or it has ended and its part is in `now`, unless that part was removed again.
    /// In the same way, a job that ended before its content was read has its result in `now`, or its inputs are free.
    /// The same holds for the block of a lightweight update that ended before its operation was read.
    states = jobs.read(keeper, partitions, for_mutations);
    auto [parts, mutations] = apply_log(keeper, partitions);
    now = SharedMergeTreeVirtualParts(std::move(parts));
    now_mutations = std::move(mutations);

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
    /// Not the ones of `before`: a part that is mutated already must not be merged with one that is not, or the rows of the second one
    /// would get the version of a mutation that they have never seen.
    mutations_state_ptr = now_mutations.get();
}

std::optional<Int64> SharedMergeTreeMergePredicate::chooseMutationVersion(
    const String & name, const MergeTreePartInfo & info, SetWithMemoryTracking<Int64> patches, size_t max_mutations) const
{
    if (!for_mutations)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The operations of open blocks were not read for the part {}", name);
    if (!canUsePartInMerges(name, info))
        return {};

    SharedMergeTreeMutations::Limits limits{.before = *before_mutations, .first_open_update = {}, .patches = std::move(patches), .max_mutations = max_mutations};
    /// From the first block of the part and not from its data version, as in the design. An open update cannot be between the two, because
    /// the last mutation of the part would have waited for it. So this only makes a difference if something is wrong, and then it waits.
    if (const auto it = committing_blocks.find(info.getPartitionId()); it != committing_blocks.end())
        for (const auto & block : it->second)
            if ((block.op == CommittingBlock::Op::Update || block.op == CommittingBlock::Op::Unknown) && block.number > info.min_block
                && (!limits.first_open_update || block.number < *limits.first_open_update))
                limits.first_open_update = block.number;
    return now_mutations->chooseVersion(info, limits);
}

const SharedMergeTreeJobs::PartitionState & SharedMergeTreeMergePredicate::getPartition(const String & partition) const
{
    if (const auto * state = tryGetPartition(partition))
        return *state;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Partition {} was not read for merges", partition);
}

const SharedMergeTreeJobs::PartitionState * SharedMergeTreeMergePredicate::tryGetPartition(const String & partition) const
{
    auto it = std::ranges::find(states, partition, &SharedMergeTreeJobs::PartitionState::partition);
    return it == states.end() ? nullptr : &*it;
}

}
