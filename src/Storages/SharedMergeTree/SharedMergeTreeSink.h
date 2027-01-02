#pragma once

#include <Processors/Sinks/SinkToStorage.h>
#include <Interpreters/InsertDeduplication.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MutationCommands.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

#include <variant>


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
    void setHasDependentMaterializedViews(bool has_dependent_views) override;

private:
    struct NewPart
    {
        /// Declared first: it deletes the objects, so it must outlive the part and its uploads.
        SharedMergeTreePartAttemptPtr attempt;
        /// With the structure of `metadata_snapshot`, also if the part has another one.
        BlockWithPartition block;
        /// Its tokens belong to the rows of `block`: one for a normal insert, and one for each query of an async insert.
        DeduplicationInfo::Ptr deduplication_info;
        /// The structure of `temp_part`.
        StorageMetadataPtr metadata;
        MergeTreeTemporaryPartPtr temp_part;
        UInt64 elapsed_ns = 0;
        ProfileEvents::Counters counters;
    };

    void onStart() override;
    void consume(Chunk & chunk) override;
    void onFinish() override;

    using TokenHashes = SharedMergeTreeKeeper::TokenHashes;
    using TokenView = SharedMergeTreeKeeper::TokenView;

    /// Object storage writes in the background, so the parts of one block are finished while the next one is prepared.
    void finishDelayedParts();
    /// Writes the rows with the structure `target_metadata`, also once more if there is a part already. Returns false if no row is left, which
    /// can happen with `optimize_on_insert`.
    bool upload(NewPart & new_part);
    /// An `ALTER` has changed the columns since the part was written, and `target_metadata` is the structure that it needs now.
    struct Altered {};
    /// Returns the number of the log entry. If the rows of some tokens are already in the table, it inserts nothing and returns
    /// these tokens. Then the part is gone, and the other rows need a new one. After `Altered`, all rows need a new one.
    std::variant<Int64, Strings, Altered> commit(NewPart & new_part);
    enum class Refusal
    {
        /// This proves no duplicate.
        Token,
        /// `DROP PARTITION` has taken the block number away. With the next one, the part comes after the drop.
        BlockNumber,
        /// The table was altered since the part was written, but the part is still good.
        Metadata,
        /// The same, but the part cannot be used any more.
        Columns,
    };
    /// Sends the part once, with a new block number, and returns the number of its log entry, or why it can be sent again. Throws if
    /// it was not inserted for another reason, and also if nobody knows. In that case `insert` has to be resolved before anything
    /// else is sent.
    std::variant<Int64, Refusal> send(
        NewPart & new_part, const SharedMergeTreeSession::JoinedPtr & joined, SharedMergeTree::PartRecord & record,
        const std::optional<String> & small_files, const TokenHashes & tokens, const TokenView & view,
        std::unique_ptr<SharedMergeTreeKeeper::Insert> & insert);
    /// Returns nothing if the request was not committed and never will be. Throws if this is still unknown.
    static std::optional<Int64> resolve(SharedMergeTreeKeeper::Insert & insert, zkutil::ZooKeeper & keeper);

    /// With the settings for `ReplicatedMergeTree` and the time limit of the query.
    ZooKeeperRetriesControl createRetries(const char * name) const;
    /// If the replica is readonly for a moment only, it returns nothing, and `retries` tries again. Throws if somebody has to act.
    SharedMergeTreeSession::JoinedPtr tryGetJoined(ZooKeeperRetriesControl & retries) const;
    SharedMergeTreeSession::JoinedPtr waitUntilJoined() const;
    /// Before anything is uploaded or holds back the log.
    void delayOrThrowIfLogIsTooLong(bool allow_throw) const;

    TokenHashes getTokens(const NewPart & new_part) const;
    /// Saves the upload if the rows are already in the table, usually because a client repeats an insert.
    void removeKnownDuplicates(std::vector<NewPart> & new_parts) const;
    /// Only this decides what is a duplicate, and only together with `waitForDuplicates` after it. Returns nothing if the epoch was
    /// closed, and then `retries` tries again.
    std::optional<TokenView> readTokens(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const TokenHashes & tokens, const String & uid,
        ZooKeeperRetriesControl & retries) const;
    /// Waits until this replica has applied the entries with the rows of all duplicates that were read before, so that the next query
    /// sees them. Returns false if the session or the epoch has changed, and then `retries` tries again.
    bool waitForDuplicates(const SharedMergeTreeSession::JoinedPtr & joined, ZooKeeperRetriesControl & retries) const;
    /// Removes the rows of these tokens from the block. Returns false if none is left.
    bool removeDuplicates(NewPart & new_part, const Strings & duplicates) const;

    [[noreturn]] void throwEpochClosed(const SharedMergeTreeSession::Joined & joined, const String & part_name) const;

    StorageSharedMergeTree & storage;
    /// The structure of all blocks of this insert.
    const StorageMetadataPtr metadata_snapshot;
    const size_t max_parts_per_block;
    const ContextPtr context;
    /// Of the table. An insert can switch it off as well.
    const bool deduplicate;
    /// Not only when the next block comes: that can take long in a stream, and a view of this block can read the table.
    bool commits_each_block;
    /// Gets the session before each request. One for all parts, so that a seed gives the same faults again.
    const std::shared_ptr<ZooKeeperWithFaultInjection> fault_injection;
    /// Evaluated on the thread of the query, and thrown when the sink starts.
    std::exception_ptr too_many_parts_exception;
    bool has_consumed = false;
    /// The structure for the parts. It differs from `metadata_snapshot` only if the table was altered since the insert has begun, in a way that
    /// older parts need a mutation or get another TTL.
    StorageMetadataPtr target_metadata;
    /// What these `ALTER`s do to the columns of a block.
    MutationCommands alters;
    /// If the table was altered since `target_metadata`: the newest version for which parts with this structure were found good.
    std::optional<Int32> checked_metadata_version;
    std::vector<NewPart> delayed_parts;
    /// The log entry of the last part that this insert has added.
    std::optional<Int64> last_entry;
};

}
