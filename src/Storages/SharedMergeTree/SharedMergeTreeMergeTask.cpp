#include <Storages/SharedMergeTree/SharedMergeTreeMergeTask.h>

#include <Interpreters/Context.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>


namespace CurrentMetrics
{
    extern const Metric SharedMergeTreeMergesWaitingForKeeper;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_merge_pause_before_commit[];
    extern const char smt_merge_memory_limit[];
    extern const char smt_merge_lose_rows[];
    extern const char smt_too_high_metadata_version[];
    extern const char smt_merge_resolve_fail[];
}

using namespace SharedMergeTree;

namespace
{

/// How often it looks for a session, and asks for an unknown outcome.
constexpr auto min_retry_period = std::chrono::milliseconds(100);
constexpr auto max_retry_period = std::chrono::milliseconds(1000);

/// A merge in the background waits as long for Keeper as it has run itself, so the waiting never costs more than the work that it
/// saves. These are the limits for very short and very long merges.
constexpr UInt64 min_wait_limit_ms = 10'000;
constexpr UInt64 max_wait_limit_ms = 600'000;

}

SharedMergeTreeMergeTask::SharedMergeTreeMergeTask(
    StorageSharedMergeTree & storage_, Selected selected_, TaskResultCallback callback_, ThreadGroupPtr query_thread_group, QueryStatusPtr query_status_)
    : storage(storage_)
    , selected(std::move(selected_))
    , callback(std::move(callback_))
    , query_status(std::move(query_status_))
    , is_in_background(!query_thread_group)
    , epoch(selected.attempt->getJoined().epoch.epoch)
{
    for (const auto & part : selected.future_part->parts)
        priority.value += part->getBytesOnDisk();

    context = Context::createCopy(storage.getContext()->getBackgroundContext());
    context->makeQueryContextForMerge(*storage.getSettings());
    /// Called from the constructor, hence the qualified name.
    context->setCurrentQueryId(SharedMergeTreeMergeTask::getQueryId());
    thread_group = ThreadGroup::createForMergeMutate(context, std::move(query_thread_group));

    merge_list_entry = storage.getContext()->getMergeList().insert(storage.getStorageID(), selected.future_part, context, thread_group);
    (*merge_list_entry)->setAssigned();

    registration = storage.registerMerge(*this);
}

SharedMergeTreeMergeTask::~SharedMergeTreeMergeTask()
{
    /// The part goes before the attempt that owns its objects.
    merge_task.reset();
    mutate_task.reset();
    /// After it was handed over, it can be a part of the table, and forgetting it would hide its rows on this server.
    if (new_part && !is_handed_over)
        StorageSharedMergeTree::forgetPart(std::exchange(new_part, nullptr));
}

StorageID SharedMergeTreeMergeTask::getStorageID() const
{
    return storage.getStorageID();
}

String SharedMergeTreeMergeTask::getQueryId() const
{
    return getStorageID().getShortName() + "::" + selected.future_part->name;
}

void SharedMergeTreeMergeTask::setWaitingForPoolSlot(bool waiting) noexcept
{
    (*merge_list_entry)->setWaitingForPoolSlot(waiting);
}

void SharedMergeTreeMergeTask::onCompleted()
{
    callback(state == State::Done);
}

String SharedMergeTreeMergeTask::getOriginalPartitionId() const
{
    return selected.future_part->part_info.getOriginalPartitionId();
}

bool SharedMergeTreeMergeTask::hasInput(const String & uid) const
{
    return std::ranges::any_of(selected.removed, [&](const auto & part) { return part.uid == uid; });
}

bool SharedMergeTreeMergeTask::hasMutation(const String & id) const
{
    return selected.mutation && std::ranges::contains(selected.mutation->ids, id);
}

std::span<const String> SharedMergeTreeMergeTask::getMutationIDs() const
{
    return selected.mutation ? std::span<const String>(selected.mutation->ids) : std::span<const String>();
}

String SharedMergeTreeMergeTask::describe() const
{
    return (selected.mutation ? "mutation into " : "merge into ") + selected.job.target;
}

void SharedMergeTreeMergeTask::stop() noexcept
{
    (*merge_list_entry)->is_cancelled = true;
    {
        std::lock_guard lock(stop_mutex);
        stopped = true;
    }
    stop_event.notify_all();
}

bool SharedMergeTreeMergeTask::executeStep()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeTask::executeStep");
    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group*/ true);

    try
    {
        if (state != State::Done)
            throwIfStopped();
        switch (state)
        {
            case State::Prepare:
                prepare();
                state = drops_all_rows ? State::Commit : State::Execute;
                return true;
            case State::Execute:
                if (!(mutate_task ? mutate_task->execute() : merge_task->execute()))
                    state = State::Commit;
                keepSmallFiles();
                return true;
            case State::Commit:
                commit();
                state = State::Done;
                return false;
            case State::Done:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The {} has ended already", describe());
        }
    }
    catch (...)
    {
        writePartLog(ExecutionStatus::fromCurrentException("", /*with_stacktrace=*/ true));
        /// Otherwise there is nothing wrong with the parts.
        if (!isStopped() && getCurrentExceptionCode() != ErrorCodes::ABORTED)
        {
            storage.merge_hints.onFailed(selected.job, SharedMergeTreeMergeHints::getTime());
            if (selected.mutation)
                storage.onPartMutationFailed(selected.mutation->ids, selected.job.inputs.front());
            has_failed = true;
        }
        throw;
    }
}

void SharedMergeTreeMergeTask::prepare()
{
    watch.restart();
    (*merge_list_entry)->onExecutionStart();
    storage.writePartLog(
        selected.mutation ? PartLogElement::MUTATE_PART_START : PartLogElement::MERGE_PARTS_START, {}, 0, selected.future_part->name,
        new_part, selected.future_part->parts, merge_list_entry.get(), {}, selected.mutation ? selected.mutation->ids : Strings{}, {});

    const auto time_of_merge = selected.read_time;
    if (selected.mutation)
    {
        mutate_task = storage.merger_mutator.mutatePartToTemporaryPart(
            selected.future_part, selected.metadata_snapshot, selected.mutation->commands, merge_list_entry.get(), time_of_merge, context,
            /*txn=*/ nullptr, selected.reserved_space, selected.table_lock);
        return;
    }

    drops_all_rows = !storage.merger_mutator.ttl_merges_blocker.isCancelled()
        && MergeTask::dropsAllRowsByTTL(*selected.future_part, *selected.metadata_snapshot, time_of_merge);
    if (drops_all_rows)
        return;

    merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
        selected.future_part,
        selected.metadata_snapshot,
        merge_list_entry.get(),
        /*projection_merge_list_element=*/ {},
        selected.table_lock,
        time_of_merge,
        context,
        selected.reserved_space,
        selected.deduplicate,
        selected.deduplicate_by_columns,
        selected.cleanup,
        storage.merging_params,
        /*txn=*/ nullptr);
}

LogEntry SharedMergeTreeMergeTask::makeEntry() const
{
    const auto & joined = selected.attempt->getJoined();
    LogEntry entry;
    /// A `mutate` always adds a part. If a mutation adds none, its entry is the one of a merge without rows.
    entry.type = new_part ? selected.job.type : "merge";
    entry.epoch = joined.epoch.epoch;
    entry.id = selected.attempt->uid();
    entry.replica = storage.session->getIdentity().replica;
    entry.created = time(nullptr);
    entry.removed = selected.removed;
    if (new_part)
    {
        auto & added = entry.added.emplace_back();
        added.part = selected.mutation
            ? selected.attempt->makeRecord(*new_part, selected.mutation->source.get(), selected.mutation->alter_version)
            : selected.attempt->makeRecord(*new_part);
        selected.attempt->checkPart(*new_part);
        /// Readers would take each `ALTER` up to this version for done, and a renamed column would be read as defaults.
        if (added.part.metadata_version > selected.metadata_snapshot->getMetadataVersion())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The {} has the metadata version {}, but it was made with the version {}",
                describe(), added.part.metadata_version, selected.metadata_snapshot->getMetadataVersion());
        /// As in the versions that had this fault.
        fiu_do_on(FailPoints::smt_too_high_metadata_version, { added.part.metadata_version += 100; });
        added.small_files = selected.attempt->takeSmallFiles();
    }
    entry.resolved = joined.attempts->getResolved();
    return entry;
}

void SharedMergeTreeMergeTask::checkEntry(const LogEntry & entry) const
{
    const auto & job = selected.job;
    const bool adds_target = entry.added.size() == 1 && entry.added.front().part.uid == job.uid && entry.added.front().part.name == job.target;
    const bool is_same = entry.id == job.uid && (new_part ? adds_target : entry.added.empty())
        && std::ranges::equal(entry.removed, job.inputs, {}, &RemovedPart::name);
    if (!is_same)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The {} into {} ({}) with {} inputs does not match its job, which has the target {} ({}) and the inputs {}",
            entry.type, entry.added.empty() ? "" : entry.added.front().part.name, entry.id, entry.removed.size(), job.target, job.uid, fmt::join(job.inputs, ", "));
}

void SharedMergeTreeMergeTask::keepSmallFiles()
{
    /// The new part exists after the first step. The merge finishes the archive of a packed part itself, so later is too late.
    if (std::exchange(keeps_small_files, true))
        return;
    if (const auto part = mutate_task ? mutate_task->getUnfinishedPart() : merge_task->getUnfinishedPart())
        selected.attempt->keepSmallFiles(*part, storage.getMaxBytesOfSmallFiles());
}

void SharedMergeTreeMergeTask::checkRows() const
{
    size_t source_rows = 0;
    bool may_remove_all_rows = !selected.future_part->patch_parts.empty();
    for (const auto & part : selected.future_part->parts)
    {
        source_rows += part->rows_count;
        may_remove_all_rows |= part->hasLightweightDelete();
    }

    using Mode = MergeTreeData::MergingParams::Mode;
    const auto mode = storage.merging_params.mode;
    may_remove_all_rows |= selected.metadata_snapshot->hasRowsTTL() || selected.metadata_snapshot->hasAnyRowsWhereTTL()
        || mode == Mode::Collapsing || mode == Mode::VersionedCollapsing || mode == Mode::Summing
        || (mode == Mode::Replacing && selected.cleanup && selected.future_part->final);

    size_t rows = new_part->rows_count;
    fiu_do_on(FailPoints::smt_merge_lose_rows, { rows = 0; });
    if (merge_task->keepsAllRows() ? rows != source_rows : (!rows && source_rows && !may_remove_all_rows))
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The {} has made {} rows of {} rows, and there is no reason for that", describe(), rows, source_rows);
}

void SharedMergeTreeMergeTask::finishPart()
{
    if (mutate_task)
    {
        new_part = mutate_task->takeResultPart();
        /// It was read from the copied files. They can be from before an `ALTER` that has only raised the version in the record, or from another
        /// table, if the part was moved or copied to this one.
        if (mutate_task->isClone())
            new_part->setMetadataVersion(selected.mutation->source->metadata_version);
    }
    else
    {
        new_part = merge_task->takeResultPart();
        checkRows();
    }
    new_part->getDataPartStorage().commitTransaction();
    /// If a merge leaves no rows, or a mutation that has applied a TTL, no part is added. The mutation can have deleted its objects already.
    /// After another mutation, for example a `DELETE`, the empty part stays as long as `remove_empty_parts` and `empty_parts_lifetime` say.
    const bool adds_part = new_part->rows_count || (mutate_task && mutate_task->keepsTTLBounds());
    if (mutate_task && adds_part)
        selected.attempt->copySharedObjects(*new_part);
    StorageSharedMergeTree::moveToFinalDirectory(*new_part, selected.attempt->uid());
    if (!adds_part)
        StorageSharedMergeTree::forgetPart(std::exchange(new_part, nullptr));
    else
        new_part->setTTLHashes(getTTLHashesOfNewPart());
}

DataTTLHashes SharedMergeTreeMergeTask::getTTLHashesOfNewPart() const
{
    /// The rows of a patch part expire with the rows that it changes.
    if (selected.future_part->isResultPatch())
        return {};
    auto res = storage.getTTLHashes(*selected.metadata_snapshot);
    /// Then the bounds of both kinds are of the present TTLs, no matter what the sources had.
    if (mutate_task ? !mutate_task->keepsTTLBounds() : (*merge_list_entry)->is_removing_expired_values.load())
        return res;
    /// Otherwise nobody knows what the bounds in the new part belong to if some source has those of another TTL. A merge leaves them out. The
    /// old hash is not kept: the same TTL can come back after the column that it reads was dropped and added again.
    const auto & sources = selected.future_part->parts;
    if (!std::ranges::all_of(sources, [&](const auto & part) { return part->getTTLHashes().rows == res.rows; }))
        res.rows.clear();
    if (!std::ranges::all_of(sources, [&](const auto & part) { return part->getTTLHashes().columns == res.columns; }))
        res.columns.clear();
    return res;
}

void SharedMergeTreeMergeTask::commit()
{
    if (merge_task || mutate_task)
        finishPart();
    if (!new_part)
        selected.attempt->setAddsNothing();

    const auto entry = makeEntry();
    checkEntry(entry);
    FailPointInjection::pauseFailPoint(FailPoints::smt_merge_pause_before_commit);
    auto uncount_affected_rows = mutate_task ? storage.countAffectedRows(mutate_task->getAffectedRows()) : scope_guard();
    max_wait_ms = std::clamp(watch.elapsedMilliseconds(), min_wait_limit_ms, max_wait_limit_ms);
    commit_watch.restart();

    {
        /// Until the outcome is recorded. A memory limit must not turn a committed merge into an error, and it must not get between
        /// an unknown outcome and the updater that takes care of it.
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

        try
        {
            throwIfStopped();

            /// The entry can be applied before the reply arrives, so both come before the first request.
            if (new_part)
            {
                is_handed_over = true;
                storage.updater->addLocalPart(entry.id, new_part);
            }
            selected.attempt->setSent();

            committed_entry = send(entry);
            /// Proven absent, so the same part can be sent again. That needs a new job, because the old one is gone.
            while (!committed_entry && assignAgain())
                committed_entry = send(entry);
            if (!committed_entry)
                throw Exception(ErrorCodes::ABORTED,
                    "The {} was not committed: its job or its request was lost, and its inputs are not free any more", describe());
        }
        catch (...)
        {
            /// Without the attempt the outcome is unknown, and then nothing is deleted. In all other cases there is no such entry.
            if (selected.attempt)
                discard();
            throw;
        }

        /// The commit is proven. This is not in the block above, because after an exception nothing may be deleted any more.
        injectMemoryLimit();
        storage.updater->acknowledge(*committed_entry, entry.id, SharedMergeTreePartsUpdater::Durability::Keeper);
        selected.attempt->setCommitted();
        selected.ttl_merge_time.release();
        uncount_affected_rows.release();
        if (selected.mutation)
            storage.onPartMutated(selected.mutation->ids, selected.job.inputs.front());
        LOG_DEBUG(storage.log, "{} {} parts into {} ({}) with the log entry {}{}", selected.mutation ? "Mutated" : "Merged",
            entry.removed.size(), selected.job.target, entry.id, *committed_entry, new_part ? "" : ", and no rows are left");
    }

    /// The merge does not depend on these, so they are skipped if memory is short.
    if (new_part)
    {
        prewarmCaches();
        StorageSharedMergeTree::incrementMergedPartsProfileEvent(new_part->getType());
    }
    writePartLog({});
    merge_task.reset();
    mutate_task.reset();
    /// The updater has it, or it is a part of the table already.
    new_part.reset();
}

std::optional<Int64> SharedMergeTreeMergeTask::send(const LogEntry & entry)
{
    const auto & joined = selected.attempt->getJoined();
    const auto session = selected.assignment->getSession();

    /// The assignment gives up the job if this throws. After that the commit does.
    auto commit = joined.table->adoptFence(
        std::make_shared<ZooKeeperWithFaultInjection>(session), session, joined.epoch, selected.assignment->fencePath());
    selected.assignment->handOver();
    selected.assignment.reset();

    /// The merge or the mutation has removed or combined rows by a TTL that somebody can have changed in the meantime.
    std::optional<Int32> metadata_version;
    if (drops_all_rows || (mutate_task && !mutate_task->keepsTTLBounds()) || (*merge_list_entry)->is_removing_expired_values.load())
        metadata_version = selected.metadata_snapshot->getMetadataVersion();
    const auto result = commit->send(entry, storage.updater->pinFloor(), /*extra=*/ {}, /*tokens=*/ nullptr, /*partitions=*/ nullptr, metadata_version);
    if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
        return committed->sequence;
    if (const auto * refused = std::get_if<SharedMergeTreeKeeper::Refused>(&result))
    {
        /// The job has gone with its session, and nothing was sent.
        if (refused->code == Coordination::Error::ZSESSIONEXPIRED)
            return {};
        if (refused->reason == SharedMergeTreeKeeper::Refused::Reason::Replaced)
            storage.recovery->throwReplaced();
        throw Exception(ErrorCodes::ABORTED, "The {} was not committed, because Keeper has refused it at the path {}: {}",
            describe(), refused->path, Coordination::errorMessage(refused->code));
    }

    return resolve(std::move(commit), std::get<SharedMergeTreeKeeper::Unknown>(result).error);
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeMergeTask::waitForSession()
{
    auto period = min_retry_period;
    while (true)
    {
        throwIfStopped();
        /// Throws if somebody has to act before the replica can join again. Then waiting would only block a thread.
        if (auto joined = storage.session->tryGetJoinedForInsert())
            return isOf(*joined) ? joined : nullptr;
        if (isWaitOver())
            throw Exception(ErrorCodes::ABORTED, "The {} has waited for {} ms and does not wait any longer for a session in Keeper",
                describe(), commit_watch.elapsedMilliseconds());

        std::unique_lock lock(stop_mutex);
        stop_event.wait_for(lock, period, [this] { return stopped; });
        period = std::min(2 * period, max_retry_period);
    }
}

bool SharedMergeTreeMergeTask::assignAgain()
{
    auto period = min_retry_period;
    while (true)
    {
        const auto joined = waitForSession();
        if (!joined)
            return false;
        try
        {
            return storage.tryAssignAgain(selected, joined, [this] { throwIfStopped(); });
        }
        catch (...)
        {
            /// If this session has ended too, the finished part can be committed in the next one.
            if (!joined->keeper->expired() || isWaitOver())
                throw;
            tryLogCurrentException(storage.log, "Another session has ended before a merge got a new job", LogsLevel::information);
        }

        std::unique_lock lock(stop_mutex);
        stop_event.wait_for(lock, period, [this] { return stopped; });
        period = std::min(2 * period, max_retry_period);
    }
}

std::optional<Int64> SharedMergeTreeMergeTask::resolve(std::unique_ptr<SharedMergeTreeKeeper::Commit> commit, const std::exception_ptr & error)
{
    /// First of all: whatever is thrown below, the objects of a part that can be committed are not deleted.
    auto attempt = std::move(selected.attempt);
    LOG_INFO(storage.log, "The reply to the commit of the {} ({}) was lost: {}",
        describe(), selected.job.uid, getExceptionMessage(error, /*with_stacktrace=*/ false));

    auto period = min_retry_period;
    while (true)
    {
        const auto joined = storage.session->tryGetJoined();
        /// After another join the old epoch is closed, and nobody can prove anything about it any more.
        bool is_over = joined && !isOf(*joined);
        if (joined && !is_over)
        {
            try
            {
                fiu_do_on(FailPoints::smt_merge_resolve_fail,
                {
                    throw Coordination::Exception(Coordination::Error::ZOPERATIONTIMEOUT);
                });
                if (!commit->wasSentIn(*joined->keeper))
                    attempt->setReplyLost();
                const auto sequence = commit->resolve(*joined->keeper);
                selected.attempt = std::move(attempt);
                return sequence;
            }
            catch (...)
            {
                /// The log or the table was damaged, so asking again does not help.
                is_over = getCurrentExceptionCode() == ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION;
                tryLogCurrentException(storage.log, "Still unknown whether a merge was committed", LogsLevel::information);
            }
        }

        bool give_up = is_over || isStopped() || isWaitOver();
        if (!give_up)
        {
            std::unique_lock lock(stop_mutex);
            give_up = stop_event.wait_for(lock, period, [this] { return stopped; });
        }
        if (give_up)
        {
            injectMemoryLimit();
            /// It holds the name of its temporary directory. If the updater finds out that there is no such entry, the same range can be
            /// merged again at once.
            merge_task.reset();
            /// If the entry appears in the log, the part is used.
            storage.updater->addUnresolved({std::move(commit), std::move(attempt)});
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Unknown whether the {} ({}) was committed, because the reply of Keeper was lost. "
                "The table has either its sources or its result", describe(), selected.job.uid);
        }
        period = std::min(2 * period, max_retry_period);
    }
}

void SharedMergeTreeMergeTask::discard()
{
    storage.updater->removeLocalPart(selected.attempt->uid());
    merge_task.reset();
    mutate_task.reset();
    /// The part has to be gone from memory, before the same range can be merged again.
    if (new_part)
        StorageSharedMergeTree::forgetPart(std::exchange(new_part, nullptr));
    selected.attempt->discard();
}

bool SharedMergeTreeMergeTask::isWaitOver()
{
    if (!is_in_background)
        return false;
    if (storage.merger_mutator.merges_blocker.isCancelled() || commit_watch.elapsedMilliseconds() >= max_wait_ms)
        return true;
    if (waits)
        return false;

    /// Otherwise the merges that end while Keeper is away could stop the merges of all tables.
    auto & waiting_merges = CurrentMetrics::values[CurrentMetrics::SharedMergeTreeMergesWaitingForKeeper];
    const auto max_waiting_merges = static_cast<CurrentMetrics::Value>(storage.getContext()->getMergeMutateExecutor()->getMaxThreads() / 2);
    /// Not an `Increment`, because the number has to be the one before this merge. Otherwise merges that arrive together would all
    /// see each other and give up.
    const bool is_allowed = waiting_merges.fetch_add(1) < max_waiting_merges;
    scope_guard decrement = [&waiting_merges] { waiting_merges.fetch_sub(1); };
    if (!is_allowed)
    {
        LOG_INFO(storage.log, "The {} does not wait for Keeper, because {} merges of this server wait already",
            describe(), max_waiting_merges);
        return true;
    }
    waits = std::move(decrement);
    return false;
}

bool SharedMergeTreeMergeTask::isStopped()
{
    if (query_status && !query_status->checkTimeLimitSoft())
        return true;
    std::lock_guard lock(stop_mutex);
    return stopped;
}

void SharedMergeTreeMergeTask::throwIfStopped()
{
    /// Says whether the query was killed or has run for too long.
    if (query_status)
        query_status->checkTimeLimit(OverflowMode::THROW);
    if (isStopped())
        throw Exception(ErrorCodes::ABORTED, "The {} was stopped", describe());
}

void SharedMergeTreeMergeTask::prewarmCaches() noexcept
{
    try
    {
        /// A mutation has written only some of the marks.
        if (!merge_task)
            return;
        const auto caches = storage.getCachesToPrewarm(new_part->getBytesUncompressedOnDisk());
        if (caches.mark_cache)
            addMarksToCache(*new_part, merge_task->releaseCachedMarks(), caches.mark_cache.get());
        if (caches.index_mark_cache)
            addMarksToCache(*new_part, merge_task->releaseCachedIndexMarks(), caches.index_mark_cache.get());
        if (caches.primary_index_cache)
            new_part->moveIndexToCache(*caches.primary_index_cache);
        if (caches.statistics_cache)
            new_part->loadStatisticsToCache(*caches.statistics_cache);
    }
    catch (...)
    {
        tryLogCurrentException(storage.log, "Cannot fill the caches with a merged part");
    }
}

void SharedMergeTreeMergeTask::writePartLog(const ExecutionStatus & status) noexcept
{
    try
    {
        injectMemoryLimit();
        auto counters = std::make_shared<ProfileEvents::Counters::Snapshot>(thread_group->performance_counters.getPartiallyAtomicSnapshot());
        storage.writePartLog(
            selected.mutation ? PartLogElement::MUTATE_PART : PartLogElement::MERGE_PARTS, status, watch.elapsed(), selected.future_part->name, new_part, selected.future_part->parts,
            merge_list_entry.get(), std::move(counters), selected.mutation ? selected.mutation->ids : Strings{}, merge_task ? merge_task->grabProjectionsMergeTime() : std::map<String, UInt64>{});
    }
    catch (...)
    {
        tryLogCurrentException(storage.log, "Cannot write to the part log");
    }
}

void SharedMergeTreeMergeTask::injectMemoryLimit()
{
    fiu_do_on(FailPoints::smt_merge_memory_limit, { CurrentMemoryTracker::injectFault(); });
}

void SharedMergeTreeMergeTask::cancel() noexcept
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeMergeTask::cancel");
    if (merge_task)
        merge_task->cancel();
    merge_task.reset();
    if (mutate_task)
        mutate_task->cancel();
    mutate_task.reset();
    selected.assignment.reset();
}

}
