#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <memory>

namespace DB
{

/// The merges and part mutations that replicas have assigned to themselves.
///
/// A job is an ephemeral node under `jobs/<partition>`. It is also the fence of the commit that ends it. Jobs only
/// keep two replicas from doing the same work. The data is protected by the commit, which removes its exact inputs,
/// and by `SharedMergeTreeMergePredicate`, which proves that no block can appear inside a merged range.
class SharedMergeTreeJobs
{
public:
    struct ListedJob
    {
        String fence_id;
        SharedMergeTree::Job job;
    };

    /// One partition at one moment, except that a job which ended right after that moment is left out.
    struct PartitionState
    {
        String partition;
        /// Each assignment raises it, so an assignment that is based on an older state fails.
        Int32 version = 0;
        VectorWithMemoryTracking<ListedJob> jobs;
        /// Merges only need the numbers. If the operations are not read, all of them are `Unknown`.
        CommittingBlocksSet committing_blocks;
    };

    /// An assigned job. The destructor gives it up, unless a commit has taken it over. If that fails, it ends the session,
    /// because the inputs would stay taken as long as the session lives.
    class Assignment
    {
    public:
        Assignment(const Assignment &) = delete;
        Assignment & operator=(const Assignment &) = delete;
        ~Assignment() noexcept;

        const String & fencePath() const { return fence; }
        /// The session that owns the node. A commit of this job has to use the same one.
        const std::shared_ptr<zkutil::ZooKeeper> & getSession() const { return session; }

        /// From now on the caller is responsible for the node, usually as the fence of a commit.
        String handOver();

    private:
        friend class SharedMergeTreeJobs;
        Assignment(std::shared_ptr<zkutil::ZooKeeper> session_, String fence_, Coordination::Requests release_);

        const std::shared_ptr<zkutil::ZooKeeper> session;
        const String fence;
        const Coordination::Requests release;
        bool owned = false;
    };

    explicit SharedMergeTreeJobs(std::shared_ptr<const SharedMergeTreeKeeper> table_);

    /// Partitions without any block number are left out. A job that cannot be parsed is an exception and never
    /// counts as absent, because its inputs would look free. With `read_operations`, an open block that ends right after that moment
    /// is left out too: its part is in the log by then, or it will never exist.
    VectorWithMemoryTracking<PartitionState> read(zkutil::ZooKeeper & keeper, const Strings & partitions, bool read_operations = false) const;

    /// The inputs of the job are exactly the parts that the commit removes, in the order of their blocks, and the target is the part
    /// that it adds.
    ///
    /// Returns nullptr if another job was assigned in the partition after `state` was read. After an exception
    /// nothing stays assigned: the node is removed by its name, or its session ends.
    ///
    /// Takes the session itself and not `ZooKeeperWithFaultInjection`. That one remembers ephemeral nodes and removes them
    /// after an injected fault by their path alone, which can belong to another table by then.
    std::unique_ptr<Assignment> tryAssign(
        std::shared_ptr<zkutil::ZooKeeper> session,
        const SharedMergeTreeKeeper::JoinedEpoch & joined,
        const PartitionState & state,
        const SharedMergeTree::AttemptID & fence,
        const SharedMergeTree::Job & job) const;

private:
    const std::shared_ptr<const SharedMergeTreeKeeper> table;
};

}
