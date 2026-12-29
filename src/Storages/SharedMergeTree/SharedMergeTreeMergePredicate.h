#pragma once

#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h>
#include <Storages/SharedMergeTree/SharedMergeTreeJobs.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>

#include <Common/MapWithMemoryTracking.h>

#include <functional>


namespace DB
{

/// Live parts and the inputs of listed jobs.
///
/// The targets of jobs are not added to the set of parts. A listed job can have ended meanwhile, and one of its inputs
/// can be in another merged part already. Then the target intersects a live part.
class SharedMergeTreeVirtualParts
{
public:
    SharedMergeTreeVirtualParts() = default;
    explicit SharedMergeTreeVirtualParts(ActiveDataPartSet parts_) : parts(std::move(parts_)) {}

    void addJob(const SharedMergeTree::Job & job);

    /// For an input of a job, this is the target of the job.
    String getContainingPart(const MergeTreePartInfo & info) const;
    Strings getPartsCoveredBy(const MergeTreePartInfo & info) const { return parts.getPartsCoveredBy(info); }

    const ActiveDataPartSet & getLiveParts() const { return parts; }

private:
    ActiveDataPartSet parts;
    MapWithMemoryTracking<MergeTreePartInfo, String> targets;
};

/// Decides which parts can be merged, and to which version a part can be mutated. The proof for merges is in
/// `DistributedMergePredicate`.
class SharedMergeTreeMergePredicate final : public DistributedMergePredicate<SharedMergeTreeVirtualParts, SharedMergeTreeMutations>
{
public:
    /// The table at one position of its log.
    struct State
    {
        /// The live parts of the partitions. Parts that are not opened yet have to be included, because they fill gaps.
        ActiveDataPartSet parts;
        SharedMergeTreeMutationsPtr mutations;
        /// The patch parts for the rows of these partitions.
        std::vector<MergeTreePartInfo> patches = {};
        /// Only for merges of patch parts: the metadata versions of these, by name.
        UnorderedMapWithMemoryTracking<String, Int32> metadata_versions_of_patches = {};
    };

    /// Applies the log up to its end, as this session sees it, and returns the state at that position.
    using ApplyLog = std::function<State(zkutil::ZooKeeper & keeper, const Strings & partitions)>;

    /// To merge patch parts, `partitions` also has to contain their original partition, and `State::parts` both kinds of parts.
    /// `before_` is the state at any position that this session is known to have reached. It is not enough that the
    /// replica has them: after a reconnect, the Keeper node can lag behind, and the open blocks would be older than
    /// `before_`. So `keeper` has to be the session of a joined replica, which has written in it, and never a new one.
    SharedMergeTreeMergePredicate(
        zkutil::ZooKeeper & keeper,
        const SharedMergeTreeJobs & jobs,
        State before_,
        const ApplyLog & apply_log,
        const Strings & partitions,
        bool for_mutations = false);

    /// The base class has pointers to the members below.
    SharedMergeTreeMergePredicate(const SharedMergeTreeMergePredicate &) = delete;
    SharedMergeTreeMergePredicate & operator=(const SharedMergeTreeMergePredicate &) = delete;

    [[nodiscard]] std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override;

    /// For the assignment of a job. Throws if the partition was not read.
    const SharedMergeTreeJobs::PartitionState & getPartition(const String & partition) const;
    /// Returns nullptr also if nothing was ever inserted into the partition.
    const SharedMergeTreeJobs::PartitionState * tryGetPartition(const String & partition) const;

    /// The version that a part gets from its next mutation, see section 9 of the design. `patches` are the versions of the patch parts
    /// for its partition. Returns nothing if there is no mutation for it, if the part has a job, or if an open lightweight update
    /// comes first. Only if the predicate was made for mutations.
    std::optional<Int64> chooseMutationVersion(
        const String & name, const MergeTreePartInfo & info, SetWithMemoryTracking<Int64> patches, size_t max_mutations) const;

    /// The mutations that belong to `getLiveParts`.
    const SharedMergeTreeMutations & getMutations() const { return *now_mutations; }

    /// Whether the part was there when the predicate began to read. A newer one cannot be merged, but the next predicate allows it.
    bool isKnownFromBefore(const MergeTreePartInfo & info) const { return !before.getContainingPart(info).empty(); }
    /// The parts that candidates have to be taken from.
    const ActiveDataPartSet & getLiveParts() const { return now.getLiveParts(); }

private:
    SharedMergeTreeVirtualParts before;
    VectorWithMemoryTracking<SharedMergeTreeJobs::PartitionState> states;
    SharedMergeTreeVirtualParts now;
    CommittingBlocks committing_blocks;
    SharedMergeTreeMutationsPtr before_mutations;
    SharedMergeTreeMutationsPtr now_mutations;
    UnorderedMapWithMemoryTracking<String, Int32> metadata_versions_of_patches;
    const bool for_mutations;
};

}
