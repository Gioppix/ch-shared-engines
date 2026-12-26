#pragma once

#include <Core/Types_fwd.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <mutex>


namespace DB
{

/** What a replica remembers between two looks for a merge in the background, so that it asks Keeper only if that is worth it.
  *
  * Each commit wakes all replicas, and usually one of them is enough for the merge that it makes possible. Nothing here protects the
  * data, and everything can be out of date: which parts can be merged is decided by `SharedMergeTreeMergePredicate` alone.
  *
  * All times are milliseconds of a monotonic clock.
  */
class SharedMergeTreeMergeHints
{
public:
    explicit SharedMergeTreeMergeHints(String replica_) : replica(std::move(replica_)) {}

    static UInt64 getTime();

    /// The names of the replicas that can assign merges now, with this one. They only change the order in which the replicas try, so
    /// they can be old. But not too old, because replicas that are gone would keep the first places.
    bool needsReplicas(UInt64 now) const;
    void setReplicas(const String & incarnation_, Strings replicas_, UInt64 now);

    /// Of the partitions in which something can be merged, given with their highest block, those in which this replica may try it
    /// now. The first `max_replicas` replicas in the order for a partition try it one after the other. All others wait longer.
    /// With 0 nobody waits.
    ///
    /// The wait begins when the first merge is possible, and neither inserts nor merges of others start it again. Otherwise a
    /// replica could never help one that is busy all the time. If this replica has assigned a merge, nobody before it wanted the
    /// parts, so it does not wait for the next one either. But it does if others are before it in a new order.
    ///
    /// `only_small_merges` says that this replica is busy, so that a merge can be possible in more partitions than in the given ones.
    Strings choosePartitions(
        const MapWithMemoryTracking<String, Int64> & partitions, bool only_small_merges, UInt64 max_replicas, UInt64 now);

    /// Whether a merge of this part would probably be refused or fail again.
    bool isPostponed(const String & part_name, UInt64 now) const;

    /// Somebody has a job for these parts. For a foreign one nobody says when it ends without a result, so it is asked again later.
    void onListedJob(const SharedMergeTree::Job & job, UInt64 now);
    void onStarted(const SharedMergeTree::Job & job);
    /// This server has possibly not applied the log entry yet, so for a moment the parts still look as if they could be merged.
    void onCommitted(const SharedMergeTree::Job & job, UInt64 now);
    /// It has ended without a result, and nothing is wrong with the parts.
    void onStopped(const SharedMergeTree::Job & job);
    /// A merge that fails is tried again after a pause, which gets longer each time.
    void onFailed(const SharedMergeTree::Job & job, UInt64 now);
    /// According to Keeper nothing can be merged there, for example because an insert has not ended yet. Asks again a bit later.
    void onNothingSelected(const String & partition_id, UInt64 now);
    /// Another replica was faster, so the ones before this one do their work. It waits again.
    void onConflict(const String & partition_id);
    /// This replica was away, and others have probably done its work. It waits like all others.
    void onJoined();

private:
    struct Wait
    {
        UInt64 since = 0;
        size_t rank = 0;
    };

    struct Failure
    {
        size_t count = 0;
        UInt64 time = 0;
    };

    size_t getRank(const String & partition_id, Int64 max_block) const;
    void postpone(const SharedMergeTree::Job & job, UInt64 until);

    const String replica;

    mutable std::mutex mutex;
    String incarnation;
    Strings replicas;
    UInt64 replicas_time = 0;
    /// By partition. How long this replica has waited for the ones before it.
    MapWithMemoryTracking<String, Wait> waits;
    MapWithMemoryTracking<String, UInt64> postponed_partitions;
    MapWithMemoryTracking<String, UInt64> postponed_parts;
    /// By the name of the part that the merge would have made.
    MapWithMemoryTracking<String, Failure> failures;
};

}
