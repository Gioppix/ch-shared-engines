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


namespace ProfileEvents
{
    extern const Event SharedMergeTreeSmallFilesLeftOutOfLongLog;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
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
    extern const char smt_insert_pause_before_resolve[];
    extern const char smt_insert_memory_limit_after_commit[];
    extern const char smt_keep_unknown_outcome[];
}

namespace Setting
{
    extern const SettingsFloat insert_keeper_fault_injection_probability;
    extern const SettingsUInt64 insert_keeper_fault_injection_seed;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
}

using namespace SharedMergeTree;

namespace
{

/// An insert is successful as soon as its entry is in the log. It waits a moment, so that statements that do not wait for the
/// log, such as reads from `system.parts`, see its part.
constexpr UInt64 max_wait_for_own_entry_ms = 1000;
/// For one log entry, whatever the setting allows for a part. An entry of an insert adds one part. Every replica reads it.
/// The bytes are counted before they are escaped, which doubles them at most.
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
    , fault_injection(ZooKeeperWithFaultInjection::createInstance(
        static_cast<double>(context->getSettingsRef()[Setting::insert_keeper_fault_injection_probability]),
        context->getSettingsRef()[Setting::insert_keeper_fault_injection_seed],
        /*zookeeper=*/ nullptr, "SharedMergeTreeSink", storage.log.load()))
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
    /// Before any row is read.
    waitUntilJoined();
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
                [&](const String & directory) { new_part.attempt = storage.startPart(waitUntilJoined(), 'i', directory); });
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
            UInt64 max_bytes = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_bytes_of_small_files_in_log];
            if (max_bytes != 0 && storage.updater->isLogTooLongForSmallFiles())
            {
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeSmallFilesLeftOutOfLongLog);
                max_bytes = 0;
            }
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

ZooKeeperRetriesControl SharedMergeTreeSink::createRetries(const char * name) const
{
    const auto & settings = context->getSettingsRef();
    return {name, storage.log.load(), {
        settings[Setting::insert_keeper_max_retries],
        settings[Setting::insert_keeper_retry_initial_backoff_ms],
        settings[Setting::insert_keeper_retry_max_backoff_ms],
        context->getProcessListElement()}};
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeSink::tryGetJoined(ZooKeeperRetriesControl & retries) const
{
    auto joined = storage.session->tryGetJoinedForInsert();
    if (!joined)
        retries.setUserError(Exception(
            ErrorCodes::TABLE_IS_READ_ONLY, "The replica is in readonly mode at the moment: {}", storage.session->getReadonlyReason()));
    return joined;
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeSink::waitUntilJoined() const
{
    SharedMergeTreeSession::JoinedPtr joined;
    auto retries = createRetries("SharedMergeTreeSink::waitUntilJoined");
    retries.retryLoop([&] { joined = tryGetJoined(retries); });
    return joined;
}

Int64 SharedMergeTreeSink::commit(NewPart & new_part)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::commit");
    auto & part = new_part.temp_part->part;
    auto & attempt = *new_part.attempt;
    const auto uid = attempt.uid();

    auto record = attempt.makeRecord(*part);
    const auto small_files = SharedMergeTreePartAttempt::takeSmallFiles(*part, record);

    FailPointInjection::pauseFailPoint(FailPoints::smt_insert_pause_before_commit);

    /// As soon as a request is sent, only its outcome decides what the client is told.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    bool may_be_committed = false;
    SCOPE_EXIT_SAFE({
        /// Nothing was sent, or Keeper has refused each request, or it is proven that none has arrived. So the part will never be in
        /// the log. Before its first request it still has its temporary directory, and then its destructor is enough.
        if (!may_be_committed && !part->is_temp)
        {
            storage.updater->removeLocalPart(uid);
            attempt.discard();
            storage.forgetPart(std::exchange(part, nullptr));
        }
    });

    /// The last request.
    std::unique_ptr<SharedMergeTreeKeeper::Insert> insert;
    std::optional<Int64> sequence;
    auto retries = createRetries("SharedMergeTreeSink::commit");
    try
    {
        retries.retryLoop([&]
        {
            const auto joined = tryGetJoined(retries);
            if (!joined)
                return;
            /// A request without a reply can still arrive in Keeper. So nothing else is sent before its outcome is known. If the epoch
            /// was closed since, Keeper can often tell all the same. But it has to be a session in which the replica has joined: if
            /// Keeper was restored from an older snapshot, the entry can be missing there, and this proves nothing.
            if (insert && insert->mayBeCommitted())
                sequence = resolve(*insert, *joined->keeper);
            if (!sequence)
                sequence = send(new_part, *joined, record, small_files, insert);
        });
    }
    catch (...)
    {
        const auto reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        may_be_committed = insert && insert->mayBeCommitted();
        if (may_be_committed)
        {
            /// Nobody knows whether the part exists, so nothing is deleted. If its entry appears in the log, the part is used. The
            /// client gets this answer for each reason to give up, also if the query was cancelled.
            const auto name = part->name;
            storage.updater->addUnresolved({std::move(insert), std::move(new_part.attempt)});
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "Unknown whether the part {} ({}) was inserted, because the reply of Keeper was lost: {}. "
                "Either all of its rows will be visible, or none of them",
                name, uid, reason);
        }
        if (getCurrentExceptionCode() == ErrorCodes::KEEPER_EXCEPTION)
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The part {} was not inserted, because the request to Keeper has failed: {}",
                part->name, reason);
        throw;
    }

    may_be_committed = true;
    storage.updater->acknowledge(*sequence, uid);
    attempt.setCommitted();
    LOG_DEBUG(storage.log, "Inserted the part {} ({}) with the log entry {}", part->name, uid, *sequence);
    return *sequence;
}

std::optional<Int64> SharedMergeTreeSink::resolve(SharedMergeTreeKeeper::Insert & insert, zkutil::ZooKeeper & keeper)
{
    fiu_do_on(FailPoints::smt_keep_unknown_outcome,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure to ask Keeper about a commit");
    });
    return insert.resolve(keeper);
}

Int64 SharedMergeTreeSink::send(
    NewPart & new_part, const SharedMergeTreeSession::Joined & joined, PartRecord & record, const std::optional<String> & small_files,
    std::unique_ptr<SharedMergeTreeKeeper::Insert> & insert)
{
    auto & part = new_part.temp_part->part;
    auto & attempt = *new_part.attempt;

    /// The upload can have begun in an earlier session, but not in an earlier epoch.
    if (joined.epoch.epoch != attempt.getJoined().epoch.epoch)
        throwEpochClosed(attempt.getJoined(), part->name);

    try
    {
        fault_injection->setKeeper(joined.keeper);
        insert = std::get<std::unique_ptr<SharedMergeTreeKeeper::Insert>>(
            joined.table->allocateInsert(fault_injection, joined.epoch, part->info.getPartitionId(), /*absent=*/ {}));
    }
    catch (const zkutil::KeeperMultiException & e)
    {
        /// Each request checks the own epoch, so this is often the first one that finds it closed.
        if (e.getPathForFirstFailedOp() == joined.table->epochPath(joined.epoch.epoch))
            throwEpochClosed(joined, part->name);
        throw;
    }

    /// Each request has a new block number, so the part gets a new name. No entry with the old one is or will be in the log.
    storage.updater->removeLocalPart(attempt.uid());
    /// The level stays: with `optimize_on_insert` the engines that merge rows create parts of the level 1.
    part->info.min_block = insert->blockNumber();
    part->info.max_block = insert->blockNumber();
    part->setName(part->getNewName(part->info));
    StorageSharedMergeTree::moveToFinalDirectory(*part, attempt.uid());
    record.name = part->name;

    LogEntry entry;
    entry.type = "insert";
    entry.epoch = joined.epoch.epoch;
    entry.id = attempt.uid();
    entry.replica = storage.session->getIdentity().replica;
    entry.created = time(nullptr);
    entry.added.push_back({record, small_files});
    entry.resolved = joined.attempts->getResolved();

    /// The entry can be applied before the reply arrives, so all of this comes before the request.
    storage.updater->addLocalPart(attempt.uid(), part);
    attempt.setSent();
    /// Throws only if nothing was sent.
    const auto result = insert->send(entry, storage.updater->pinFloor());
    fiu_do_on(FailPoints::smt_insert_memory_limit_after_commit, { CurrentMemoryTracker::injectFault(); });

    if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
        return committed->sequence;

    if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_insert_pause_before_resolve);
        /// If the session is alive, Keeper can tell at once whether the entry is in the log.
        if (!joined.keeper->expired())
            if (const auto sequence = resolve(*insert, *joined.keeper))
                return *sequence;
        std::rethrow_exception(unknown->error);
    }

    const auto & refused = std::get<SharedMergeTreeKeeper::Refused>(result);
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Epoch)
        throwEpochClosed(joined, part->name);
    /// The fence is gone together with the session that has created it, so the next one gets a new fence.
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Fence)
        throw Coordination::Exception(Coordination::Error::ZSESSIONEXPIRED, "The block number at {} is not reserved any more", refused.path);
    throw Coordination::Exception(refused.code, "Keeper has refused it at the path {}", refused.path);
}

}
