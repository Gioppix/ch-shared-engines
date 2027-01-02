#include <Storages/SharedMergeTree/SharedMergeTreeSinkPatch.h>

#include <Databases/ReplicatedDatabaseEntry.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_update_pause_before_commit[];
    extern const char smt_update_pause_before_resolve[];
}

using namespace SharedMergeTree;
using Refused = SharedMergeTreeKeeper::Refused;

namespace
{

/// With their small files in the log entry, other replicas open the parts without a request to the object storage. Not for updates with many
/// parts, because all replicas read the entry at once.
constexpr size_t max_bytes_with_small_files = 1 << 20;

}

void SharedMergeTreeUpdateHolder::release()
{
    /// The lock is removed with a request to Keeper.
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeUpdateHolder::release");
    update.reset();
    lock.reset();
}

SharedMergeTreeSinkPatch::SharedMergeTreeSinkPatch(
    StorageSharedMergeTree & storage_, PatchPartMetadata patch_metadata_, SharedMergeTreeUpdateHolder holder_, ContextPtr context_,
    std::function<void()> begin_again_)
    : SinkToStorage(std::make_shared<const Block>(patch_metadata_.metadata->getSampleBlock()))
    , storage(storage_)
    , patch_metadata(std::move(patch_metadata_))
    , context(std::move(context_))
    , begin_again(std::move(begin_again_))
    , holder(std::move(holder_))
{
}

SharedMergeTreeSinkPatch::~SharedMergeTreeSinkPatch()
{
    /// After an exception, or if the query was cancelled.
    holder.release();
}

void SharedMergeTreeSinkPatch::checkCancelled() const
{
    if (const auto query_status = context->getProcessListElement())
        query_status->checkTimeLimit(OverflowMode::THROW);
    if (storage.shutdown_called)
        throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
}

void SharedMergeTreeSinkPatch::consume(Chunk & chunk)
{
    auto blocks = MergeTreeDataWriter::splitBlockIntoParts(
        getHeader().cloneWithColumns(chunk.getColumns()), /*max_parts=*/ 0, patch_metadata.metadata, context);
    for (auto & block : blocks)
    {
        checkCancelled();
        writePart(block);
    }
}

void SharedMergeTreeSinkPatch::writePart(BlockWithPartition & block)
{
    static constexpr auto too_large = "The lightweight UPDATE changes too many rows at once: {}. Nothing was changed. "
        "Use ALTER TABLE ... UPDATE, or several updates with fewer rows";

    storage.throwLightweightUpdateIfNeeded(block.block->bytes());
    if (new_parts.size() == max_parts_of_update)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, too_large, fmt::format("it needs more than {} patch parts", max_parts_of_update));

    auto & new_part = new_parts.emplace_back();
    ProfileEventsScope counters_scope(&new_part.counters);
    Stopwatch watch;

    auto partition_id = getPartitionIdForPatch(block.partition);
    const auto & block_numbers = holder.update->blockNumbers();
    const auto block_number = block_numbers.find(getOriginalPartitionIdOfPatch(partition_id));
    if (block_number == block_numbers.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The update {} has no block number for the partition {}", holder.id, partition_id);
    auto patch_part_index = buildPatchPartIndex(*block.block, block_number->second, patch_metadata);

    bool is_finished = false;
    MergeTreeTemporaryPartPtr temp_part;
    SCOPE_EXIT({
        if (!is_finished && temp_part)
            temp_part->cancel();
    });
    temp_part = storage.writer.writeTempPatchPart(
        block, patch_metadata.metadata, std::move(partition_id), std::move(patch_part_index), context, /*may_have_leftover=*/ true,
        [&](const String & directory) { new_part.attempt = storage.startPart(holder.joined, 'u', directory); });

    auto & part = *temp_part->part;
    new_part.attempt->keepSmallFiles(part, storage.getMaxBytesOfSmallFiles());
    /// As for an insert: `setBlockNumber` changes the index, and `finalize` can drop it.
    const auto minmax_index = part.getMinMaxIndex();
    temp_part->finalize();
    part.setMinMaxIndex(minmax_index);
    part.getDataPartStorage().commitTransaction();
    is_finished = true;

    part.setTTLHashes(storage.getTTLHashes(*patch_metadata.metadata));
    new_part.record = new_part.attempt->makeRecord(part);
    new_part.small_files = new_part.attempt->takeSmallFiles();
    new_part.part = temp_part->part;
    new_part.elapsed_ns = watch.elapsed();

    entry_bytes += serializeRecord(new_part.record).size();
    if (entry_bytes > max_bytes_of_update)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, too_large,
            fmt::format("the records of its patch parts have more than {} bytes", max_bytes_of_update));
    if (new_part.small_files && entry_bytes + new_part.small_files->size() > max_bytes_with_small_files)
        new_part.small_files.reset();
    if (new_part.small_files)
        entry_bytes += new_part.small_files->size();
}

void SharedMergeTreeSinkPatch::discardParts() noexcept
{
    for (auto & new_part : new_parts)
    {
        if (new_part.part)
        {
            storage.updater->removeLocalPart(new_part.attempt->uid());
            storage.forgetPart(std::move(new_part.part));
        }
        if (new_part.attempt)
            new_part.attempt->discard();
    }
    new_parts.clear();
}

void SharedMergeTreeSinkPatch::onFinish()
{
    if (isCancelled())
        return;
    if (new_parts.empty())
    {
        SharedMergeTreeDatabaseEntry::markWithoutCommit(context->getOnClusterEntry(), *storage.session);
        holder.release();
        return;
    }

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSinkPatch::onFinish");
    const auto sequence = commit();
    /// Before the waits below, and before the next try, which takes the same lock.
    holder.release();
    if (!sequence)
    {
        try
        {
            begin_again();
        }
        catch (...)
        {
            if (!is_reply_lost || !storage.hasRecovery())
                throw;
            /// A session can only say what its Keeper knows. If that has started with an older copy of its data, a recovery can still find the
            /// first try in the object storage.
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Unknown whether the lightweight UPDATE was committed. The reply of Keeper was lost, and the next session did not find the UPDATE. "
                "It has changed nothing, unless Keeper has lost data and the table is recovered. So look at the rows before you repeat it. "
                "The next try has failed: {}", getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        }
        return;
    }
    try
    {
        /// Then the next statement on this server sees the update.
        storage.updater->waitForEntry(*sequence, [&] { checkCancelled(); });
        storage.waitForRecovery(*sequence);
    }
    catch (Exception & e)
    {
        /// With `UPDATE ... SET v = v + 1`, a client that repeats the statement would add 2.
        e.addMessage("The lightweight UPDATE was committed nevertheless, as the log entry {}", *sequence);
        throw;
    }
}

std::optional<Int64> SharedMergeTreeSinkPatch::commit()
{
    /// After a commit, or if its outcome is not known, there are none.
    SCOPE_EXIT({ discardParts(); });

    FailPointInjection::pauseFailPoint(FailPoints::smt_update_pause_before_commit);

    const auto & joined = *holder.joined;
    LogEntry entry;
    entry.type = "update";
    entry.epoch = joined.epoch.epoch;
    entry.id = holder.id;
    entry.replica = storage.session->getIdentity().replica;
    entry.created = time(nullptr);
    entry.resolved = joined.attempts->getResolved();
    std::optional<Int64> sequence;
    try
    {
        Strings partitions;
        for (const auto & new_part : new_parts)
            partitions.push_back(new_part.part->info.getPartitionId());
        joined.table->allocatePatches(*holder.update, std::move(partitions));

        size_t i = 0;
        for (auto & new_part : new_parts)
        {
            StorageSharedMergeTree::setBlockNumber(*new_part.part, holder.update->patchBlockNumbers()[i++]);
            StorageSharedMergeTree::moveToFinalDirectory(*new_part.part, new_part.attempt->uid());
            new_part.record.name = new_part.part->name;
            entry.added.push_back({new_part.record, new_part.small_files});
        }
        sequence = send(entry);
    }
    catch (const Coordination::Exception & e)
    {
        if (e.code != Coordination::Error::ZSESSIONEXPIRED && !joined.keeper->expired())
        {
            const auto * multi = dynamic_cast<const zkutil::KeeperMultiException *>(&e);
            if (!multi || multi->getPathForFirstFailedOp() != joined.table->epochPath(joined.epoch.epoch))
                throw;
            storage.updater->handleClosedEpoch(joined);
        }
        LOG_DEBUG(storage.log, "The update {} has lost its block numbers: {}", holder.id, e.message());
        return {};
    }
    if (!sequence)
        return {};

    /// Taken over first, so that nothing discards them after an exception: they are parts of the table now.
    auto committed_parts = std::exchange(new_parts, {});
    for (auto & new_part : committed_parts)
        new_part.attempt->setCommitted();
    /// `onFinish` waits for the object storage, without the lock.
    storage.updater->acknowledge(*sequence, entry.id, SharedMergeTreePartsUpdater::Durability::Keeper);
    LOG_DEBUG(storage.log, "The update {} is committed with the log entry {} and {} patch parts", entry.id, *sequence, committed_parts.size());
    for (auto & new_part : committed_parts)
    {
        auto counters = std::make_shared<ProfileEvents::Counters::Snapshot>(new_part.counters.getPartiallyAtomicSnapshot());
        PartLog::addNewPart(storage.getContext(), PartLog::PartLogEntry(new_part.part, new_part.elapsed_ns, counters), /*deduplication_block_ids=*/ {});
    }
    return sequence;
}

std::optional<Int64> SharedMergeTreeSinkPatch::send(LogEntry & entry)
{
    const auto & joined = *holder.joined;
    auto & update = *holder.update;
    Strings partitions;
    for (const auto & [partition_id, _] : update.blockNumbers())
        partitions.push_back(partition_id);
    Int32 metadata_version = holder.metadata_snapshot->getMetadataVersion();
    /// If another server has executed the statement in the meantime, Keeper refuses this one. The queue tries it again and finds that out.
    Coordination::Requests extra;
    if (const auto on_cluster_entry = context->getOnClusterEntry())
        extra = SharedMergeTreeDatabaseEntry::makeRequestsOnCluster(*on_cluster_entry, joined.table->getMarker().incarnation, /*is_last=*/ true);

    /// The entry can be applied before the reply arrives.
    for (auto & new_part : new_parts)
        storage.updater->addLocalPart(new_part.attempt->uid(), new_part.part);

    while (true)
    {
        checkCancelled();
        const auto view = joined.table->readPartitions(*joined.keeper, joined.epoch, partitions);
        for (auto & new_part : new_parts)
            new_part.attempt->setSent();
        /// As soon as a request is sent, only its outcome decides what the client is told.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        /// Throws only if nothing was sent.
        const auto result = update.send(entry, storage.updater->pinFloor(), view, metadata_version, extra);
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            return committed->sequence;

        if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
        {
            try
            {
                FailPointInjection::pauseFailPoint(FailPoints::smt_update_pause_before_resolve);
                auto resolve = [&](auto & keeper)
                {
                    if (!update.wasSentIn(keeper))
                    {
                        is_reply_lost = true;
                        for (auto & new_part : new_parts)
                            new_part.attempt->setReplyLost();
                    }
                    return update.resolve(keeper);
                };
                return storage.waitForOutcome(joined, entry.type, unknown->error, resolve, [&] { checkCancelled(); });
            }
            catch (...)
            {
                if (!update.mayBeCommitted())
                    throw;
                const auto reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
                /// Resolved in the background, like an insert. Until then nobody knows whether the objects are used.
                SharedMergeTreePartsUpdater::Unresolved::Attempts attempts;
                attempts.reserve(new_parts.size());
                for (auto & new_part : new_parts)
                    attempts.push_back(std::move(new_part.attempt));
                new_parts.clear();
                storage.updater->addUnresolved({std::move(holder.update), std::move(attempts)});
                throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                    "Unknown whether the lightweight UPDATE was committed, because the reply of Keeper was lost: {}. "
                    "Either all of its changes will be visible, or none of them", reason);
            }
        }

        const auto & refused = std::get<Refused>(result);
        switch (refused.reason)
        {
            case Refused::Reason::Partition:
                /// Rows were taken out of a partition, by a statement that has not seen this update. So it comes first.
                continue;
            case Refused::Reason::Fence:
                /// The rows that were read are going away, or the session has ended.
                return {};
            case Refused::Reason::Epoch:
                storage.updater->handleClosedEpoch(joined);
                return {};
            case Refused::Reason::Replaced:
                storage.recovery->throwReplaced();
            case Refused::Reason::Metadata:
            {
                StorageSharedMergeTree::ChangedStructure changed;
                try
                {
                    changed = storage.getChangedStructure(holder.joined, *holder.metadata_snapshot, [&] { checkCancelled(); });
                }
                catch (const Exception & e)
                {
                    /// The session was lost, or the epoch was closed. Keeper has refused the update, so it can begin again in the next session.
                    if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY)
                        throw;
                    LOG_DEBUG(storage.log, "Cannot look for the new structure of the table for the update {}: {}", holder.id, e.message());
                    return {};
                }
                /// Also if the list is empty, then only the TTL has changed. An insert converts its rows and writes them again. This sink does not:
                /// its patch parts keep the names of the old columns, and the UPDATE was checked with the old TTL.
                if (changed.alters)
                    throw Exception(ErrorCodes::METADATA_MISMATCH,
                        "Columns or the TTL of the table were changed while the lightweight UPDATE was running, so it has changed nothing. "
                        "Repeat the query");
                const auto refused_version = std::exchange(metadata_version, changed.metadata->getMetadataVersion());
                if (metadata_version != refused_version)
                    continue;
                break;
            }
            default:
                break;
        }
        throw Coordination::Exception(refused.code, "Keeper has refused the lightweight UPDATE at the path {}", refused.path);
    }
}

}
