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
    State before_,
    const ApplyLog & apply_log,
    const Strings & partitions,
    bool for_mutations_)
    : DistributedMergePredicate(PartitionIdsHint{})
    , before(std::move(before_.parts))
    , before_mutations(std::move(before_.mutations))
    , for_mutations(for_mutations_)
{
    UnorderedMapWithMemoryTracking<String, Int64> last_patches_before;
    for (const auto & patch : before_.patches)
    {
        auto & last = last_patches_before[patch.getOriginalPartitionId()];
        last = std::max(last, patch.getDataVersion());
    }
    /// Patch parts need two more things: the open blocks of their original partition with their operations, and the data versions of its parts.
    /// Without them, the base class silently skips its checks for patch parts.
    bool for_patches = false;
    for (const auto & partition : partitions)
        if (isPatchPartitionId(partition))
        {
            for_patches = true;
            if (!std::ranges::contains(partitions, getOriginalPartitionIdOfPatch(partition)))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot merge patch parts in {} without their original partition", partition);
        }

    /// Order of actions is important, DO NOT CHANGE.
    /// A block below a part of `before` got its number before that part was committed. So when the open blocks are read,
    /// it is either still open, or it has ended and its part is in `now`, unless that part was removed again.
    /// In the same way, a job that ended before its content was read has its result in `now`, or its inputs are free.
    /// The same holds for the block of a lightweight update that ended before its operation was read.
    states = jobs.read(keeper, partitions, /*read_operations=*/ for_mutations || for_patches);
    auto state_now = apply_log(keeper, partitions);
    if (for_patches)
    {
        auto infos = state_now.parts.getPartInfos();
        /// Not needed for correctness, because a running job can be given up. But usually its result comes soon.
        for (const auto & state : states)
            for (const auto & listed : state.jobs)
                infos.push_back(MergeTreePartInfo::fromPartName(listed.job.target, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING));
        data_versions_by_partition = getDataVersionsByPartition(infos);
        metadata_versions_of_patches = std::move(state_now.metadata_versions_of_patches);
    }
    now = SharedMergeTreeVirtualParts(std::move(state_now.parts));
    now_mutations = std::move(state_now.mutations);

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

    /// The result of a merge gets the version of the newest patch that it applies, and an older one that comes later would be skipped. So a merge
    /// takes a patch only if no block below it is open. This is known up to the last patch of `before`: every `UPDATE` with a lower number
    /// got it before the open blocks were read, so it was still open then, or its patches are in `now`, or they will never exist. After that,
    /// two updates can both have begun later, and the second one can be committed first.
    /// The patches have to be the ones of `now`. An update that was committed just before the open blocks were read is not open any more, and
    /// if this replica lags, it is missing in `before`.
    std::vector<MergeTreePartInfo> patches;
    for (const auto & patch : state_now.patches)
        if (const auto last = last_patches_before.find(patch.getOriginalPartitionId());
            last != last_patches_before.end() && patch.getDataVersion() <= last->second)
            patches.push_back(patch);
    patches_by_partition = getPatchPartsByPartition(patches, committing_blocks);

    prev_virtual_parts_ptr = &before;
    virtual_parts_ptr = &now;
    committing_blocks_ptr = &committing_blocks;
    /// Not the ones of `before`: a part that is mutated already must not be merged with one that is not, or the rows of the second one
    /// would get the version of a mutation that they have never seen.
    mutations_state_ptr = now_mutations.get();
}

std::expected<void, PreformattedMessage> SharedMergeTreeMergePredicate::canMergeParts(const PartProperties & left, const PartProperties & right) const
{
    if (auto result = DistributedMergePredicate::canMergeParts(left, right); !result || !left.info.isPatch())
        return result;

    /// The rows of a patch keep their versions when it is merged, so readers skip those that a part has already. But a mutation takes the patches
    /// below its own number and leaves the others, so it needs patches that are wholly on one side. The base class knows the mutations that are
    /// committed. The number of another one between the two patches was given out before the newer patch was committed. So its block was open when
    /// the open blocks were read, or it is committed by now, or it will never exist.
    const auto partition_id = left.info.getOriginalPartitionId();
    const auto [from, to] = std::minmax({left.info.getDataVersion(), right.info.getDataVersion()});
    if (const auto blocks = committing_blocks.find(partition_id); blocks != committing_blocks.end())
        if (const auto block = std::ranges::find_if(blocks->second, [&](const auto & open) { return open.number > from && open.number < to; });
            block != blocks->second.end())
            return std::unexpected(PreformattedMessage::create(
                "The block number {} of the partition {} is between the versions of the patch parts {} and {} and still open",
                block->number, partition_id, left.name, right.name));

    /// The columns of a patch have the names from its own time, and an `ALTER` can use an old name for another column.
    const auto left_version = metadata_versions_of_patches.at(left.name);
    const auto right_version = metadata_versions_of_patches.at(right.name);
    if (left_version != right_version)
        return std::unexpected(PreformattedMessage::create(
            "The patch parts {} and {} have different metadata versions: {} and {}", left.name, right.name, left_version, right_version));
    return {};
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
