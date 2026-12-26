#pragma once

#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>


namespace DB
{

class StorageSharedMergeTree;
struct MergeTreeTemporaryPart;
using MergeTreeTemporaryPartPtr = std::unique_ptr<MergeTreeTemporaryPart>;

/// Uploads the parts of an insert and commits each of them with one transaction in Keeper. The parts of one insert in
/// several partitions, or of several blocks, become visible one after the other, as for `MergeTree`.
class SharedMergeTreeSink final : public SinkToStorage
{
public:
    SharedMergeTreeSink(
        StorageSharedMergeTree & storage_, StorageMetadataPtr metadata_snapshot_, size_t max_parts_per_block_, ContextPtr context_);
    ~SharedMergeTreeSink() override;

    String getName() const override { return "SharedMergeTreeSink"; }

private:
    struct NewPart
    {
        /// Declared first: it deletes the objects, so it must outlive the part and its uploads.
        SharedMergeTreePartAttemptPtr attempt;
        BlockWithPartition block;
        MergeTreeTemporaryPartPtr temp_part;
        UInt64 elapsed_ns = 0;
        ProfileEvents::Counters counters;
    };

    void onStart() override;
    void consume(Chunk & chunk) override;
    void onFinish() override;

    /// Object storage writes in the background, so the parts of one block are finished while the next one is prepared.
    void finishDelayedParts();
    /// Returns the number of the log entry.
    Int64 commit(NewPart & new_part);
    /// Sends the part once, with a new block number, and returns the number of its log entry. Throws if it was not inserted, and also
    /// if nobody knows. In that case `insert` has to be resolved before anything else is sent. Returns nothing if the table was altered
    /// since the part was written, but the part is still good: then it can be sent again.
    std::optional<Int64> send(
        NewPart & new_part, const SharedMergeTreeSession::JoinedPtr & joined, SharedMergeTree::PartRecord & record,
        const std::optional<String> & small_files, std::unique_ptr<SharedMergeTreeKeeper::Insert> & insert);
    /// Returns nothing if the request was not committed and never will be. Throws if this is still unknown.
    static std::optional<Int64> resolve(SharedMergeTreeKeeper::Insert & insert, zkutil::ZooKeeper & keeper);

    /// With the settings for `ReplicatedMergeTree` and the time limit of the query.
    ZooKeeperRetriesControl createRetries(const char * name) const;
    /// If the replica is readonly for a moment only, it returns nothing, and `retries` tries again. Throws if somebody has to act.
    SharedMergeTreeSession::JoinedPtr tryGetJoined(ZooKeeperRetriesControl & retries) const;
    SharedMergeTreeSession::JoinedPtr waitUntilJoined() const;
    [[noreturn]] void throwEpochClosed(const SharedMergeTreeSession::Joined & joined, const String & part_name) const;

    StorageSharedMergeTree & storage;
    const StorageMetadataPtr metadata_snapshot;
    const size_t max_parts_per_block;
    const ContextPtr context;
    /// Gets the session before each request. One for all parts, so that a seed gives the same faults again.
    const std::shared_ptr<ZooKeeperWithFaultInjection> fault_injection;
    /// Evaluated on the thread of the query, and thrown when the sink starts.
    std::exception_ptr too_many_parts_exception;
    bool has_consumed = false;
    /// If the table was altered since the query has begun: the newest version for which the parts of this query were found good.
    std::optional<Int32> checked_metadata_version;
    std::vector<NewPart> delayed_parts;
};

}
