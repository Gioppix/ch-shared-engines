#pragma once

#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/Compaction/MergePredicates/DistributedMergePredicate.h>
#include <Storages/SharedMergeTree/SharedMergeTreeJobs.h>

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

/// The engine has no mutations yet, so all parts have the same version. This has to be replaced before the first mutation.
struct SharedMergeTreeMutationsState
{
    Int64 getCurrentMutationVersion(const String & /*partition_id*/, Int64 /*data_version*/) const { return 0; }
    Int64 getNextMutationVersion(const String & /*partition_id*/, Int64 /*data_version*/) const { return 0; }
};

/// Decides which parts can be merged. The proof is in `DistributedMergePredicate`.
class SharedMergeTreeMergePredicate final : public DistributedMergePredicate<SharedMergeTreeVirtualParts, SharedMergeTreeMutationsState>
{
public:
    /// Applies the log up to its end, as this session sees it, and returns the live parts of the partitions at that
    /// position. Parts that are not opened yet have to be included, because they fill gaps.
    using ApplyLog = std::function<ActiveDataPartSet(zkutil::ZooKeeper & keeper, const Strings & partitions)>;

    /// `before_` are the live parts at any position that this session is known to have reached. It is not enough that the
    /// replica has them: after a reconnect, the Keeper node can lag behind, and the open blocks would be older than
    /// `before_`. So `keeper` has to be the session of a joined replica, which has written in it, and never a new one.
    SharedMergeTreeMergePredicate(
        zkutil::ZooKeeper & keeper,
        const SharedMergeTreeJobs & jobs,
        ActiveDataPartSet before_,
        const ApplyLog & apply_log,
        const Strings & partitions);

    /// The base class has pointers to the members below.
    SharedMergeTreeMergePredicate(const SharedMergeTreeMergePredicate &) = delete;
    SharedMergeTreeMergePredicate & operator=(const SharedMergeTreeMergePredicate &) = delete;

    /// For the assignment of a job. Throws if the partition was not read.
    const SharedMergeTreeJobs::PartitionState & getPartition(const String & partition) const;
    /// Returns nullptr also if nothing was ever inserted into the partition.
    const SharedMergeTreeJobs::PartitionState * tryGetPartition(const String & partition) const;

    /// Whether the part was there when the predicate began to read. A newer one cannot be merged, but the next predicate allows it.
    bool isKnownFromBefore(const MergeTreePartInfo & info) const { return !before.getContainingPart(info).empty(); }

    /// The parts that candidates have to be taken from.
    const ActiveDataPartSet & getLiveParts() const { return now.getLiveParts(); }

private:
    SharedMergeTreeVirtualParts before;
    VectorWithMemoryTracking<SharedMergeTreeJobs::PartitionState> states;
    SharedMergeTreeVirtualParts now;
    CommittingBlocks committing_blocks;
    SharedMergeTreeMutationsState mutations;
};

}
