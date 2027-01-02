#pragma once

#include <Core/Types_fwd.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Common/MapWithMemoryTracking.h>

#include <array>
#include <mutex>


namespace DB
{

/** What a replica remembers between two looks for a merge in the background, so that it asks Keeper only if that is worth it.
  *
  * Nothing here protects the data, and everything can be out of date: which parts can be merged is decided by
  * `SharedMergeTreeMergePredicate` alone.
  *
  * All times are milliseconds of a monotonic clock.
  */
class SharedMergeTreeMergeHints
{
public:
    /// Often a partition has nothing to do for one of them, but a lot for another one. So each has pauses of its own.
    enum class Work : uint8_t
    {
        Merge,
        RemovalOfEmptyPart,
        Mutation,
    };

    static UInt64 getTime();

    /// Whether a merge of this part would probably be refused or fail again.
    bool isPostponed(const String & part_name, UInt64 now) const;
    /// Whether Keeper has said a moment ago that nothing of this kind can be done there.
    bool isPartitionPostponed(const String & partition_id, UInt64 now, Work work) const;
    /// Whether anything is held back now. That includes the parts of own merges: nobody wakes the table when an `OPTIMIZE` was cancelled, and a
    /// merge in the background wakes it a moment before its parts are free again.
    bool hasPostponed(UInt64 now) const;
    void removeExpired(UInt64 now);

    /// Somebody has a job for these parts. For a foreign one nobody says when it ends without a result, so it is asked again later.
    void onListedJob(const SharedMergeTree::Job & job, UInt64 now);
    void onStarted(const SharedMergeTree::Job & job);
    /// This server has possibly not applied the log entry yet, so for a moment the parts still look as if they could be merged.
    void onCommitted(const SharedMergeTree::Job & job, UInt64 now);
    /// It has ended without a result, and nothing is wrong with the parts.
    void onStopped(const SharedMergeTree::Job & job);
    /// A merge that fails is tried again after a pause, which gets longer each time.
    void onFailed(const SharedMergeTree::Job & job, UInt64 now);
    /// According to Keeper nothing can be done there, for example because an insert has not ended yet. Asks again a bit later.
    void onNothingSelected(const String & partition_id, UInt64 now, Work work);

private:
    struct Failure
    {
        size_t count = 0;
        UInt64 time = 0;
    };

    void postpone(const SharedMergeTree::Job & job, UInt64 until);

    mutable std::mutex mutex;
    /// By `Work`.
    std::array<MapWithMemoryTracking<String, UInt64>, 3> postponed_partitions;
    MapWithMemoryTracking<String, UInt64> postponed_parts;
    /// By the name of the part that the merge would have made.
    MapWithMemoryTracking<String, Failure> failures;
};

}
