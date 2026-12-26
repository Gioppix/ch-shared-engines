#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int KEEPER_EXCEPTION;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_bytes_of_small_files_in_log;
}

namespace FailPoints
{
    extern const char smt_insert_pause_before_commit[];
    extern const char smt_insert_pause_after_commit[];
    extern const char smt_insert_memory_limit_after_commit[];
    extern const char smt_keep_unknown_outcome[];
}

namespace Setting
{
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
}

using namespace SharedMergeTree;

namespace
{

/// An insert is successful as soon as its entry is in the log. It waits a moment, so that statements that do not wait for the
/// log, such as reads from `system.parts`, see its part.
constexpr UInt64 max_wait_for_own_entry_ms = 1000;
/// For one log entry, whatever the setting allows for a part. An entry of an insert adds one part. Every replica reads it.
constexpr UInt64 max_bytes_of_small_files_in_entry = 256 * 1024;

/// For work that comes after the commit and that the insert does not depend on. With an exception, the client would insert the
/// rows again.
template <typename Function>
void tryAfterCommit(const AtomicLogger & log, const char * what, Function && function) noexcept
{
    try
    {
        fiu_do_on(FailPoints::smt_insert_memory_limit_after_commit, { CurrentMemoryTracker::injectFault(); });
        function();
    }
    catch (...)
    {
        tryLogCurrentException(log, what);
    }
}

}

SharedMergeTreeSink::SharedMergeTreeSink(
    StorageSharedMergeTree & storage_, StorageMetadataPtr metadata_snapshot_, size_t max_parts_per_block_, ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(std::move(metadata_snapshot_))
    , max_parts_per_block(max_parts_per_block_)
    , context(std::move(context_))
{
    try
    {
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ true, /*allow_delay=*/ false);
    }
    catch (...)
    {
        too_many_parts_exception = std::current_exception();
    }
}

SharedMergeTreeSink::~SharedMergeTreeSink()
{
    /// Uploads that still run belong to parts that will not be committed.
    for (auto & new_part : delayed_parts)
        if (new_part.temp_part)
            new_part.temp_part->cancel();
}

void SharedMergeTreeSink::onStart()
{
    if (too_many_parts_exception)
        std::rethrow_exception(too_many_parts_exception);
    storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false);
}

void SharedMergeTreeSink::onFinish()
{
    if (!isCancelled())
        finishDelayedParts();
}

void SharedMergeTreeSink::consume(Chunk & chunk)
{
    if (has_consumed)
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false);
    has_consumed = true;

    auto blocks = MergeTreeDataWriter::splitBlockIntoParts(
        getHeader().cloneWithColumns(chunk.getColumns()), max_parts_per_block, metadata_snapshot, context);

    const auto & max_streams_setting = context->getSettingsRef()[Setting::max_insert_delayed_streams_for_parallel_write];
    const size_t max_streams = max_streams_setting.changed ? max_streams_setting.value : DEFAULT_DELAYED_STREAMS_FOR_PARALLEL_WRITE;

    /// The parts of the previous block have been uploaded while this one was read.
    finishDelayedParts();

    const auto query_status = context->getProcessListElement();
    size_t streams = 0;
    for (auto & block : blocks)
    {
        if (query_status)
            query_status->checkTimeLimit();

        NewPart new_part;
        new_part.block = std::move(block);
        {
            ProfileEventsScope counters_scope(&new_part.counters);
            Stopwatch watch;
            /// The epoch is the one from the beginning of the upload. If it is closed before the commit, the commit is refused.
            new_part.temp_part = storage.writer.writeTempPart(
                new_part.block, metadata_snapshot, context, /*may_have_leftover=*/ true, /*defer_fsync=*/ false, /*txn=*/ nullptr,
                [&](const String & directory) { new_part.attempt = storage.startPart(storage.session->getJoined(), 'i', directory); });
            new_part.elapsed_ns = watch.elapsed();
        }

        /// With `optimize_on_insert` no row may be left.
        if (!new_part.temp_part->part)
            continue;

        size_t part_streams = 0;
        for (const auto & stream : new_part.temp_part->streams)
            part_streams += stream.stream->getNumberOfOpenStreams();
        if (streams + part_streams > max_streams)
        {
            finishDelayedParts();
            streams = 0;
        }

        delayed_parts.push_back(std::move(new_part));
        streams += part_streams;
    }

    if (max_streams == 0)
        finishDelayedParts();
}

void SharedMergeTreeSink::finishDelayedParts()
{
    /// If one part fails, the rest is destroyed without a commit.
    auto new_parts = std::exchange(delayed_parts, {});
    SCOPE_EXIT({
        for (auto & new_part : new_parts)
            if (new_part.temp_part)
                new_part.temp_part->cancel();
    });

    const auto query_status = context->getProcessListElement();
    std::optional<Int64> last_entry;
    for (auto & new_part : new_parts)
    {
        if (query_status)
            query_status->checkTimeLimit();

        Stopwatch watch;
        {
            ProfileEventsScope counters_scope(&new_part.counters);
            const UInt64 max_bytes = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_bytes_of_small_files_in_log];
            SharedMergeTreePartAttempt::keepSmallFiles(*new_part.temp_part->part, std::min(max_bytes, max_bytes_of_small_files_in_entry));
            new_part.temp_part->finalize();
            new_part.temp_part->part->getDataPartStorage().commitTransaction();
            last_entry = commit(new_part);
        }
        new_part.elapsed_ns += watch.elapsed();

        tryAfterCommit(storage.log, "Cannot write an inserted part to system.part_log", [&]
        {
            const auto & part = new_part.temp_part->part;
            StorageSharedMergeTree::incrementInsertedPartsProfileEvent(part->getType());
            PartLog::addNewPart(
                storage.getContext(),
                PartLog::PartLogEntry(
                    part, new_part.elapsed_ns, std::make_shared<ProfileEvents::Counters::Snapshot>(new_part.counters.getPartiallyAtomicSnapshot())),
                /*deduplication_block_ids=*/ {});
        });
    }

    if (last_entry)
        storage.updater->tryWaitForEntry(*last_entry, max_wait_for_own_entry_ms);

    for (auto & new_part : new_parts)
    {
        tryAfterCommit(storage.log, "Cannot fill the caches with an inserted part", [&] { new_part.temp_part->prewarmCaches(); });
        new_part.temp_part.reset();
    }
}

void SharedMergeTreeSink::throwEpochClosed(const SharedMergeTreeSession::Joined & joined, const String & part_name) const
{
    storage.updater->handleClosedEpoch(joined);
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
        "The part {} was not inserted, because the replica has lost its epoch {}", part_name, joined.epoch.epoch);
}

Int64 SharedMergeTreeSink::commit(NewPart & new_part)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::commit");
    auto & part = new_part.temp_part->part;
    auto & attempt = *new_part.attempt;

    FailPointInjection::pauseFailPoint(FailPoints::smt_insert_pause_before_commit);

    /// The upload can have begun in an earlier session, but not in an earlier epoch.
    const auto current = storage.session->getJoined();
    const auto & joined = *current;
    if (joined.epoch.epoch != attempt.getJoined().epoch.epoch)
        throwEpochClosed(attempt.getJoined(), part->name);

    std::unique_ptr<SharedMergeTreeKeeper::Insert> insert;
    try
    {
        insert = joined.table->allocateInsert(
            std::make_shared<ZooKeeperWithFaultInjection>(joined.keeper), joined.epoch, part->info.getPartitionId());
    }
    catch (const zkutil::KeeperMultiException & e)
    {
        /// Each request checks the own epoch, so this is often the first one that finds it closed.
        if (e.getPathForFirstFailedOp() == joined.table->epochPath(joined.epoch.epoch))
            throwEpochClosed(joined, part->name);
        throw;
    }

    /// The level stays: with `optimize_on_insert` the engines that merge rows create parts of the level 1.
    part->info.min_block = insert->blockNumber();
    part->info.max_block = insert->blockNumber();
    part->setName(part->getNewName(part->info));

    bool may_be_committed = false;
    StorageSharedMergeTree::moveToFinalDirectory(*part, attempt.uid());
    SCOPE_EXIT_SAFE({
        /// The entry was not sent, or Keeper has refused it. So it will never be in the log.
        if (!may_be_committed)
        {
            storage.updater->removeLocalPart(attempt.uid());
            attempt.discard();
            storage.forgetPart(std::exchange(part, nullptr));
        }
    });

    LogEntry entry;
    entry.type = "insert";
    entry.epoch = joined.epoch.epoch;
    entry.id = attempt.uid();
    entry.replica = storage.session->getIdentity().replica;
    entry.created = time(nullptr);
    auto & added = entry.added.emplace_back();
    added.part = attempt.makeRecord(*part);
    added.small_files = SharedMergeTreePartAttempt::takeSmallFiles(*part, added.part);
    entry.resolved = joined.attempts->getResolved();

    /// As soon as the request is sent, only its outcome decides what the client is told.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    /// The entry can be applied before the reply arrives, so all of this comes before the request.
    storage.updater->addLocalPart(attempt.uid(), part);
    attempt.setSent();
    /// Throws only if nothing was sent.
    auto result = insert->send(entry, storage.updater->pinFloor());
    may_be_committed = insert->mayBeCommitted();
    FailPointInjection::pauseFailPoint(FailPoints::smt_insert_pause_after_commit);
    fiu_do_on(FailPoints::smt_insert_memory_limit_after_commit, { CurrentMemoryTracker::injectFault(); });

    std::exception_ptr send_error;
    if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
    {
        send_error = unknown->error;
        bool can_resolve = !joined.keeper->expired();
        fiu_do_on(FailPoints::smt_keep_unknown_outcome, { can_resolve = false; });
        /// The session is alive, so Keeper can tell at once whether the entry is in the log.
        if (can_resolve)
        {
            try
            {
                if (const auto sequence = insert->resolve(*joined.keeper))
                    result = SharedMergeTreeKeeper::Committed{*sequence};
            }
            catch (...)
            {
                tryLogCurrentException(storage.log, "Cannot find out whether the part " + part->name + " was inserted");
            }
            may_be_committed = insert->mayBeCommitted();
        }
    }

    if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
    {
        storage.updater->acknowledge(committed->sequence, attempt.uid());
        attempt.setCommitted();
        LOG_DEBUG(storage.log, "Inserted the part {} ({}) with the log entry {}", part->name, attempt.uid(), committed->sequence);
        return committed->sequence;
    }

    if (send_error && !may_be_committed)
        throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The part {} was not inserted, because the request to Keeper has failed: {}",
            part->name, getExceptionMessage(send_error, /*with_stacktrace=*/ false));

    if (send_error)
    {
        /// Nobody knows whether the part exists, so nothing is deleted. If its entry appears in the log, the part is used.
        const auto uid = attempt.uid();
        storage.updater->addUnresolved({std::move(insert), std::move(new_part.attempt)});
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
            "Unknown whether the part {} ({}) was inserted, because the reply of Keeper was lost: {}. "
            "Either all of its rows will be visible, or none of them",
            part->name, uid, getExceptionMessage(send_error, /*with_stacktrace=*/ false));
    }

    const auto & refused = std::get<SharedMergeTreeKeeper::Refused>(result);
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Epoch)
        throwEpochClosed(joined, part->name);
    throw Coordination::Exception(refused.code, "The part {} was not inserted, because Keeper has refused it at the path {}", part->name, refused.path);
}

}
