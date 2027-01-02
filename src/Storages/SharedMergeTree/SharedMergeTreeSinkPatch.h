#pragma once

#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MutationCommands.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <list>


namespace DB
{

class StorageSharedMergeTree;
class IMergeTreeDataPart;

/// What one try of a lightweight `UPDATE` holds in Keeper, see `StorageSharedMergeTree::tryStartLightweightUpdate`.
struct SharedMergeTreeUpdateHolder
{
    /// Declared first, because the others use its session until they are destroyed.
    SharedMergeTreeSession::JoinedPtr joined;
    /// Updates of the same columns wait for each other.
    zkutil::EphemeralNodeHolderPtr lock;
    /// Of the log entry.
    String id;
    std::unique_ptr<SharedMergeTreeKeeper::Update> update;
    /// The structure of the table that the rows are read with.
    StorageMetadataPtr metadata_snapshot;

    void release();
};

/// Uploads the patch parts of a lightweight `UPDATE`, and commits all of them together at the end.
class SharedMergeTreeSinkPatch final : public SinkToStorage
{
public:
    /// If the rows that were read are going away, or the session has ended, `begin_again` executes the whole statement again.
    SharedMergeTreeSinkPatch(
        StorageSharedMergeTree & storage_, PatchPartMetadata patch_metadata_, SharedMergeTreeUpdateHolder holder_, ContextPtr context_,
        std::function<void()> begin_again_);

    ~SharedMergeTreeSinkPatch() override;

    String getName() const override { return "SharedMergeTreeSinkPatch"; }

private:
    struct NewPart
    {
        /// Declared first: it deletes the objects, so it must outlive the part.
        SharedMergeTreePartAttemptPtr attempt;
        std::shared_ptr<IMergeTreeDataPart> part;
        SharedMergeTree::PartRecord record;
        std::optional<String> small_files;
        UInt64 elapsed_ns = 0;
        ProfileEvents::Counters counters;
    };

    void consume(Chunk & chunk) override;
    void onFinish() override;

    void writePart(BlockWithPartition & block);
    /// Returns nothing if nothing was committed and the statement has to begin again.
    std::optional<Int64> commit();
    std::optional<Int64> send(SharedMergeTree::LogEntry & entry);
    void discardParts() noexcept;
    void checkCancelled() const;

    StorageSharedMergeTree & storage;
    const PatchPartMetadata patch_metadata;
    const ContextPtr context;
    const std::function<void()> begin_again;
    SharedMergeTreeUpdateHolder holder;
    /// Another session has decided that nothing was committed.
    bool is_reply_lost = false;
    /// `std::list`, because the counters cannot be moved.
    std::list<NewPart> new_parts;
    /// Of the records and small files, which the log entry repeats.
    size_t entry_bytes = 0;
};

}
