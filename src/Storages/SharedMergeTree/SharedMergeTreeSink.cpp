#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InsertDeduplication.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/applyAlters.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#include <algorithm>
#include <thread>


namespace CurrentMetrics
{
    extern const Metric DelayedInserts;
}

namespace ProfileEvents
{
    extern const Event DelayedInserts;
    extern const Event DelayedInsertsMilliseconds;
    extern const Event DuplicatedAsyncInserts;
    extern const Event DuplicatedInsertedBlocks;
    extern const Event DuplicationElapsedMicroseconds;
    extern const Event RejectedInserts;
    extern const Event SelfDuplicatedAsyncInserts;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int INSERT_WAS_DEDUPLICATED;
    extern const int KEEPER_EXCEPTION;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_delay_to_insert;
    extern const MergeTreeSettingsUInt64 min_delay_to_insert_ms;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace FailPoints
{
    extern const char smt_insert_pause_before_commit[];
    extern const char smt_insert_pause_before_resolve[];
    extern const char smt_insert_pause_before_send[];
    extern const char smt_insert_memory_limit_after_commit[];
    extern const char smt_keep_unknown_outcome[];
}

namespace Setting
{
    extern const SettingsUInt64 input_format_max_block_wait_ms;
    extern const SettingsFloat insert_keeper_fault_injection_probability;
    extern const SettingsUInt64 insert_keeper_fault_injection_seed;
    extern const SettingsUInt64 insert_keeper_max_retries;
    extern const SettingsUInt64 insert_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 insert_keeper_retry_max_backoff_ms;
    extern const SettingsUInt64 max_insert_delayed_streams_for_parallel_write;
    extern const SettingsBool wait_for_part_commit_in_dependent_materialized_views;
}

using namespace SharedMergeTree;

namespace
{

/// An insert is successful as soon as its entry is in the log. It waits a moment, so that statements that do not wait for the
/// log, such as reads from `system.parts`, see its part.
constexpr UInt64 max_wait_for_own_entry_ms = 1000;
/// The same before the next part, if the size of the table is limited. Without the wait, a large insert could exceed the limit by many parts.
constexpr UInt64 max_wait_before_size_check_ms = 10000;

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

Strings getDuplicates(const SharedMergeTreeKeeper::TokenView & view)
{
    Strings result;
    for (const auto & token : view.tokens)
        if (token.state == SharedMergeTreeKeeper::TokenState::Duplicate)
            result.push_back(token.hash);
    return result;
}

}

SharedMergeTreeSink::SharedMergeTreeSink(
    StorageSharedMergeTree & storage_, StorageMetadataPtr metadata_snapshot_, size_t max_parts_per_block_, ContextPtr context_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , storage(storage_)
    , metadata_snapshot(std::move(metadata_snapshot_))
    , max_parts_per_block(max_parts_per_block_)
    , context(std::move(context_))
    , deduplicate((*storage.getSettings())[MergeTreeSetting::replicated_deduplication_window] != 0)
    , commits_each_block(context->getSettingsRef()[Setting::input_format_max_block_wait_ms] != 0)
    , fault_injection(ZooKeeperWithFaultInjection::createInstance(
        static_cast<double>(context->getSettingsRef()[Setting::insert_keeper_fault_injection_probability]),
        context->getSettingsRef()[Setting::insert_keeper_fault_injection_seed],
        /*zookeeper=*/ nullptr, "SharedMergeTreeSink", storage.log.load()))
    , target_metadata(metadata_snapshot)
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

void SharedMergeTreeSink::setHasDependentMaterializedViews(bool has_dependent_views)
{
    if (has_dependent_views && context->getSettingsRef()[Setting::wait_for_part_commit_in_dependent_materialized_views])
        commits_each_block = true;
}

void SharedMergeTreeSink::onStart()
{
    if (too_many_parts_exception)
        std::rethrow_exception(too_many_parts_exception);
    /// Before any row is read.
    waitUntilJoined();
    storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false);
    delayOrThrowIfLogIsTooLong(/*allow_throw=*/ true);
}

void SharedMergeTreeSink::onFinish()
{
    if (!isCancelled())
        finishDelayedParts();
}

void SharedMergeTreeSink::consume(Chunk & chunk)
{
    if (has_consumed)
    {
        storage.delayInsertOrThrowIfNeeded(nullptr, context, /*allow_throw=*/ false);
        delayOrThrowIfLogIsTooLong(/*allow_throw=*/ false);
    }
    has_consumed = true;

    const auto deduplication_info = chunk.getChunkInfos().getSafe<DeduplicationInfo>();
    IColumn::Selector partition_selector;
    auto blocks = MergeTreeDataWriter::splitBlockIntoParts(
        getHeader().cloneWithColumns(chunk.getColumns()), max_parts_per_block, metadata_snapshot, context, &partition_selector);

    const auto & max_streams_setting = context->getSettingsRef()[Setting::max_insert_delayed_streams_for_parallel_write];
    const size_t max_streams = max_streams_setting.changed ? max_streams_setting.value : DEFAULT_DELAYED_STREAMS_FOR_PARALLEL_WRITE;

    /// The parts of the previous block have been uploaded while this one was read.
    finishDelayedParts();

    const auto query_status = context->getProcessListElement();
    if (query_status)
        query_status->checkTimeLimit();

    if (deduplicate && !deduplication_info->isDisabled())
    {
        /// Once for all partitions.
        ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
        deduplication_info->prewarmDataHashes();
    }

    std::vector<NewPart> new_parts(blocks.size());
    for (size_t i = 0; i < blocks.size(); ++i)
    {
        auto & new_part = new_parts[i];
        ProfileEventsScope counters_scope(&new_part.counters);
        ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::DuplicationElapsedMicroseconds);

        new_part.block = std::move(blocks[i]);
        new_part.deduplication_info = deduplication_info->filterToPartition(partition_selector, i, deduplicate);

        /// The same rows can be there twice within one async insert.
        auto result = new_part.deduplication_info->deduplicateSelf(deduplicate, new_part.block.partition_id, context);
        if (result.removed_rows > 0)
        {
            ProfileEvents::increment(ProfileEvents::SelfDuplicatedAsyncInserts, result.removed_tokens);
            new_part.block.block = std::move(result.filtered_block);
            new_part.deduplication_info = std::move(result.deduplication_info);
        }
    }
    removeKnownDuplicates(new_parts);

    size_t streams = 0;
    for (auto & new_part : new_parts)
    {
        if (new_part.block.block->rows() == 0)
            continue;
        if (query_status)
            query_status->checkTimeLimit();

        {
            ProfileEventsScope counters_scope(&new_part.counters);
            Stopwatch watch;
            const bool has_rows = upload(new_part);
            new_part.elapsed_ns = watch.elapsed();
            if (!has_rows)
                continue;
        }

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

    if (max_streams == 0 || commits_each_block)
        finishDelayedParts();
}

bool SharedMergeTreeSink::upload(NewPart & new_part)
{
    /// If this is not the first part of the block, the last one goes before its attempt, which deletes the objects.
    if (new_part.temp_part)
        new_part.temp_part->cancel();
    new_part.temp_part.reset();
    new_part.attempt.reset();

    /// The writer adds columns to its block, can merge the rows, and takes the partition away. So it gets a copy, which shares the columns: the
    /// rows can be needed again. The tokens always belong to the rows as they were sent.
    BlockWithPartition block = new_part.block;
    if (target_metadata == metadata_snapshot)
        block.block = std::make_shared<Block>(*new_part.block.block);
    else
        block = applyAlters(
            new_part.block, metadata_snapshot->getMetadataVersion(), alters, target_metadata,
            (*storage.getSettings())[MergeTreeSetting::share_nested_offsets], storage.getContext(), context);
    new_part.metadata = target_metadata;

    /// The epoch is the one from the beginning of the upload. If it is closed before the commit, the commit is refused.
    const auto joined = waitUntilJoined();
    VectorWithMemoryTracking<std::pair<String, String>> extra_files;
    if (joined->table->hasRecovery())
        extra_files.emplace_back(InsertTokens::file_name, serializeRecord(InsertTokens{getTokens(new_part), {}}));
    new_part.temp_part = storage.writer.writeTempPart(
        block, target_metadata, context, /*may_have_leftover=*/ true, /*defer_fsync=*/ false, /*txn=*/ nullptr,
        [&](const String & directory) { new_part.attempt = storage.startPart(joined, 'i', directory); }, std::move(extra_files));
    return new_part.temp_part->part != nullptr;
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
    bool is_any_committed = false;
    for (auto & new_part : new_parts)
    {
        if (storage.hasTableSizeLimits())
        {
            /// The parts that this insert has added before count too, also those of earlier blocks.
            if (last_entry)
                storage.updater->tryWaitForEntry(*last_entry, max_wait_before_size_check_ms, [&]
                {
                    if (query_status)
                        query_status->checkTimeLimit();
                });
            storage.checkTableSizeLimits(context);
        }

        bool is_committed = false;
        Stopwatch watch;
        {
            ProfileEventsScope counters_scope(&new_part.counters);
            const UInt64 max_bytes = storage.getMaxBytesOfSmallFiles();

            /// Each time the rows of at least one token are removed, or another `ALTER` was committed.
            while (true)
            {
                if (query_status)
                    query_status->checkTimeLimit();

                /// After `Altered`, also if it was another part of this insert. Keeper would refuse this one too.
                if (new_part.metadata != target_metadata && !upload(new_part))
                    break;

                new_part.attempt->keepSmallFiles(*new_part.temp_part->part, max_bytes);
                /// `finalize` drops it if it also has the columns `_block_number` and `_block_offset`, so that it is read from the files
                /// later. `setBlockNumber` adds these two columns without a request to the object storage.
                const auto minmax_index = new_part.temp_part->part->getMinMaxIndex();
                new_part.temp_part->finalize();
                new_part.temp_part->part->setMinMaxIndex(minmax_index);
                new_part.temp_part->part->getDataPartStorage().commitTransaction();

                const auto result = commit(new_part);
                if (const auto * entry = std::get_if<Int64>(&result))
                {
                    last_entry = *entry;
                    is_committed = true;
                    is_any_committed = true;
                    break;
                }
                if (const auto * duplicates = std::get_if<Strings>(&result))
                    if (!removeDuplicates(new_part, *duplicates) || !upload(new_part))
                        break;
            }
        }
        new_part.elapsed_ns += watch.elapsed();

        if (!is_committed)
        {
            new_part.temp_part.reset();
            continue;
        }

        tryAfterCommit(storage.log, "Cannot write an inserted part to system.part_log", [&]
        {
            const auto & part = new_part.temp_part->part;
            const auto tokens = getTokens(new_part);
            StorageSharedMergeTree::incrementInsertedPartsProfileEvent(part->getType());
            PartLog::addNewPart(
                storage.getContext(),
                PartLog::PartLogEntry(
                    part, new_part.elapsed_ns, std::make_shared<ProfileEvents::Counters::Snapshot>(new_part.counters.getPartiallyAtomicSnapshot())),
                Strings(tokens.begin(), tokens.end()));
        });
    }

    if (is_any_committed)
        storage.updater->tryWaitForEntry(*last_entry, max_wait_for_own_entry_ms);

    for (auto & new_part : new_parts)
    {
        if (!new_part.temp_part)
            continue;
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

SharedMergeTreeSink::TokenHashes SharedMergeTreeSink::getTokens(const NewPart & new_part) const
{
    TokenHashes result;
    for (const auto & hash : new_part.deduplication_info->getDeduplicationHashes(new_part.block.partition_id, deduplicate))
        result.push_back(hash.getBlockId());
    return result;
}

void SharedMergeTreeSink::removeKnownDuplicates(std::vector<NewPart> & new_parts) const
{
    TokenHashes all_tokens;
    VectorWithMemoryTracking<TokenHashes> tokens;
    for (const auto & new_part : new_parts)
    {
        tokens.push_back(getTokens(new_part));
        all_tokens.insert(all_tokens.end(), tokens.back().begin(), tokens.back().end());
    }
    if (all_tokens.empty())
        return;

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::removeKnownDuplicates");
    VectorWithMemoryTracking<Strings> duplicates;
    auto retries = createRetries("SharedMergeTreeSink::removeKnownDuplicates");
    retries.retryLoop([&]
    {
        duplicates.assign(new_parts.size(), {});
        const auto joined = tryGetJoined(retries);
        if (!joined)
            return;

        /// One request for all partitions. It can be answered with an old state, so it proves nothing.
        fault_injection->setKeeper(joined->keeper);
        const auto existing = joined->table->findTokens(*fault_injection, all_tokens);
        const UnorderedSetWithMemoryTracking<std::string_view> existing_set(existing.begin(), existing.end());
        if (existing_set.empty())
            return;

        bool has_duplicates = false;
        for (size_t i = 0; i < new_parts.size(); ++i)
        {
            if (std::ranges::none_of(tokens[i], [&](const auto & token) { return existing_set.contains(token); }))
                continue;
            const auto view = readTokens(joined, new_parts[i].block.partition_id, tokens[i], /*uid=*/ {}, retries);
            if (!view)
                return;
            duplicates[i] = getDuplicates(*view);
            has_duplicates |= !duplicates[i].empty();
        }
        /// Once for all partitions, because the log is read after the last look at the tokens.
        if (has_duplicates)
            waitForDuplicates(joined, retries);
    });

    for (size_t i = 0; i < new_parts.size(); ++i)
    {
        ProfileEventsScope counters_scope(&new_parts[i].counters);
        if (!duplicates[i].empty())
            removeDuplicates(new_parts[i], duplicates[i]);
    }
}

std::optional<SharedMergeTreeSink::TokenView> SharedMergeTreeSink::readTokens(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const TokenHashes & tokens, const String & uid,
    ZooKeeperRetriesControl & retries) const
{
    auto view = joined->table->readTokens(*joined->keeper, joined->epoch, partition_id, tokens, uid);
    if (!view.epoch_open)
    {
        storage.updater->handleClosedEpoch(*joined);
        retries.setUserError(Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The replica has lost its epoch {}", joined->epoch.epoch));
        return {};
    }
    return view;
}

bool SharedMergeTreeSink::waitForDuplicates(const SharedMergeTreeSession::JoinedPtr & joined, ZooKeeperRetriesControl & retries) const
{
    try
    {
        const auto query_status = context->getProcessListElement();
        storage.updater->waitForHead(joined, [&]
        {
            if (query_status)
                query_status->checkTimeLimit();
        });
        /// The client hears that the rows are there already, so a query after this one has to see them.
        storage.updater->show(storage.updater->getPosition());
    }
    catch (const Exception & e)
    {
        /// The session was lost, or the epoch was closed. Only the view of a session that has also read the log counts.
        if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY)
            throw;
        retries.setUserError(e);
        return false;
    }
    return true;
}

bool SharedMergeTreeSink::removeDuplicates(NewPart & new_part, const Strings & duplicates) const
{
    const auto & partition_id = new_part.block.partition_id;
    const size_t rows = new_part.block.block->rows();
    DeduplicationInfo::FilterResult result;
    {
        ProfileEventTimeIncrement<Microseconds> elapsed(ProfileEvents::DuplicationElapsedMicroseconds);
        result = new_part.deduplication_info->deduplicateBlock(duplicates, partition_id, context);
    }
    ProfileEvents::increment(
        new_part.deduplication_info->isAsyncInsert() ? ProfileEvents::DuplicatedAsyncInserts : ProfileEvents::DuplicatedInsertedBlocks,
        result.removed_tokens);
    new_part.block.block = std::move(result.filtered_block);
    new_part.deduplication_info = std::move(result.deduplication_info);
    const size_t rows_left = new_part.block.block->rows();
    LOG_DEBUG(storage.log, "{} of {} rows for the partition {} were inserted before, with the deduplication hashes {}. {} rows are left",
        result.removed_rows, rows, partition_id, fmt::join(duplicates, ", "), rows_left);
    if (rows_left != 0)
        return true;

    /// Usually there is no part, because this was known before the upload. So the row has no name of a part.
    tryAfterCommit(storage.log, "Cannot write a deduplicated insert to system.part_log", [&]
    {
        const auto part_log = storage.getContext()->getPartLog();
        if (!part_log)
            return;
        part_log->add([&](PartLogElement & element)
        {
            const auto table_id = storage.getStorageID();
            const auto now = std::chrono::system_clock::now();
            element.query_id = CurrentThread::getQueryId();
            element.event_type = PartLogElement::NEW_PART;
            element.event_time = timeInSeconds(now);
            element.event_time_microseconds = timeInMicroseconds(now);
            element.duration_ms = new_part.elapsed_ns / 1000000;
            element.database_name = table_id.database_name;
            element.table_name = table_id.table_name;
            element.table_uuid = table_id.uuid;
            element.partition_id = partition_id;
            element.partition = new_part.block.partition.serializeToString(
                MergeTreePartition::adjustPartitionKey(metadata_snapshot, context).sample_block);
            element.part_format = {MergeTreeDataPartType::Unknown, MergeTreeDataPartStorageType::Unknown};
            element.deduplication_block_ids = duplicates;
            element.rows = rows;
            element.error = static_cast<UInt16>(ErrorCodes::INSERT_WAS_DEDUPLICATED);
            element.exception = "The part was deduplicated";
            element.profile_counters.emplace(new_part.counters.getPartiallyAtomicSnapshot());
        });
    });
    return false;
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

void SharedMergeTreeSink::delayOrThrowIfLogIsTooLong(bool allow_throw) const
{
    const UInt64 max_entries = storage.getMaxLogEntries();
    if (const auto known_length = storage.updater->tryGetLogLength(); known_length && *known_length <= max_entries)
        return;

    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::delayOrThrowIfLogIsTooLong");
    /// Others make the log shorter, and this replica does not notice that before the next entry. Or there are entries that it has not
    /// read yet.
    UInt64 length = 0;
    String reason;
    auto retries = createRetries("SharedMergeTreeSink::delayOrThrowIfLogIsTooLong");
    retries.retryLoop([&]
    {
        const auto joined = tryGetJoined(retries);
        if (!joined)
            return;
        length = storage.updater->readLogLength(*joined);
        if (allow_throw && length / 2 >= max_entries)
        {
            const auto applied = storage.updater->getPosition();
            reason = joined->table->explainLongLog(
                *joined->keeper, joined->epoch, storage.session->getIdentity().replica, applied, storage.updater->getNewestEntry(), max_entries);
        }
    });
    if (length <= max_entries)
        return;

    if (!reason.empty())
    {
        ProfileEvents::increment(ProfileEvents::RejectedInserts);
        /// Clients repeat an insert after this error.
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "The table does not accept inserts at the moment, and nothing was inserted. Keeper works, but the log of the table has {} "
            "entries, at least twice as many as the setting `shared_merge_tree_max_log_entries` ({}), because {}", length, max_entries, reason);
    }

    const auto settings = storage.getSettings();
    const UInt64 max_delay_ms = 1000 * std::max<UInt64>(1, (*settings)[MergeTreeSetting::max_delay_to_insert]);
    const double excess = static_cast<double>(length - max_entries) / static_cast<double>(max_entries);
    const UInt64 delay_ms = std::min(
        max_delay_ms,
        std::max<UInt64>((*settings)[MergeTreeSetting::min_delay_to_insert_ms], static_cast<UInt64>(static_cast<double>(max_delay_ms) * std::min(1.0, excess))));

    ProfileEvents::increment(ProfileEvents::DelayedInserts);
    CurrentMetrics::Increment metric_increment(CurrentMetrics::DelayedInserts);
    LOG_INFO(storage.log, "Delaying an insert by {} ms, because the log of the table has {} entries, more than {}", delay_ms, length, max_entries);

    const Stopwatch watch;
    while (watch.elapsedMilliseconds() < delay_ms && !isCancelled() && !context->isShutdownCalled())
        std::this_thread::sleep_for(std::chrono::milliseconds(std::min<UInt64>(100, delay_ms)));
    ProfileEvents::increment(ProfileEvents::DelayedInsertsMilliseconds, watch.elapsedMilliseconds());
}

SharedMergeTreeSession::JoinedPtr SharedMergeTreeSink::waitUntilJoined() const
{
    SharedMergeTreeSession::JoinedPtr joined;
    auto retries = createRetries("SharedMergeTreeSink::waitUntilJoined");
    retries.retryLoop([&] { joined = tryGetJoined(retries); });
    return joined;
}

std::variant<Int64, Strings, SharedMergeTreeSink::Altered> SharedMergeTreeSink::commit(NewPart & new_part)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSink::commit");
    auto & part = new_part.temp_part->part;
    auto & attempt = *new_part.attempt;
    const auto uid = attempt.uid();
    const auto tokens = getTokens(new_part);

    part->setTTLHashes(storage.getTTLHashes(*new_part.metadata));
    auto record = attempt.makeRecord(*part);
    const auto small_files = attempt.takeSmallFiles();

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
    /// After Keeper has refused a request because of a token, each request needs a new look at the tokens.
    bool has_token_conflict = false;
    Strings duplicates;
    bool is_altered = false;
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
            {
                if (!insert->wasSentIn(*joined->keeper))
                    attempt.setReplyLost();
                sequence = resolve(*insert, *joined->keeper);
            }
            if (sequence)
                return;

            TokenView view;
            if (has_token_conflict)
            {
                auto new_view = readTokens(joined, part->info.getPartitionId(), tokens, uid, retries);
                if (!new_view)
                    return;
                view = std::move(*new_view);
                if (std::ranges::any_of(view.tokens, [](const auto & token) { return token.state == SharedMergeTreeKeeper::TokenState::Own; }))
                {
                    /// It is committed after all, so nothing is deleted.
                    may_be_committed = true;
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The part {} ({}) has a deduplication token, although each request to insert it had no effect", part->name, uid);
                }
                if (auto new_duplicates = getDuplicates(view); !new_duplicates.empty())
                {
                    if (waitForDuplicates(joined, retries))
                        duplicates = std::move(new_duplicates);
                    return;
                }
            }

            std::variant<Int64, Refusal> result = Refusal::Metadata;
            /// At once if the table was altered in the meantime and the part is good all the same. The tokens were not the reason.
            while (std::holds_alternative<Refusal>(result) && std::get<Refusal>(result) == Refusal::Metadata)
                result = send(new_part, joined, record, small_files, tokens, view, insert);
            if (const auto * committed = std::get_if<Int64>(&result))
            {
                sequence = *committed;
                return;
            }
            if (std::get<Refusal>(result) == Refusal::Columns)
            {
                is_altered = true;
                return;
            }
            /// Not an error of Keeper, so it does not count. Each time, another statement has made progress.
            if (std::get<Refusal>(result) == Refusal::BlockNumber)
            {
                retries.unconditional_retry = true;
                return;
            }
            /// The first time, look at once. If it happens again, others create and remove these tokens all the time.
            if (!std::exchange(has_token_conflict, true))
                retries.unconditional_retry = true;
            else
                retries.setUserError(Exception(ErrorCodes::KEEPER_EXCEPTION,
                    "The deduplication tokens have changed again since they were read: {}", fmt::join(tokens, ", ")));
        });
    }
    catch (...)
    {
        const auto reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        if (insert && insert->mayBeCommitted())
        {
            may_be_committed = true;
            /// Nobody knows whether the part exists, so nothing is deleted. If its entry appears in the log, the part is used. The
            /// client gets this answer for each reason to give up, also if the query was cancelled.
            const auto name = part->name;
            storage.updater->addUnresolved({std::move(insert), std::move(new_part.attempt)});
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_INSERT,
                "Unknown whether the part {} ({}) was inserted, because the reply of Keeper was lost: {}. "
                "Either all of its rows will be visible, or none of them. {}",
                name, uid, reason,
                tokens.empty()
                    ? "If the insert is repeated, its rows can be there twice, because it is not deduplicated"
                    : "The insert can be repeated without changes. Rows that are there already are not inserted again, as long as their "
                      "tokens are kept (settings `replicated_deduplication_window` and `replicated_deduplication_window_seconds`). If an `ALTER` has "
                      "changed the type of a column since then, this is only so for an insert with an `insert_deduplication_token`");
        }
        if (getCurrentExceptionCode() == ErrorCodes::KEEPER_EXCEPTION)
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The part {} was not inserted, because the request to Keeper has failed: {}",
                part->name, reason);
        throw;
    }

    if (is_altered)
        return Altered{};
    if (!duplicates.empty())
        return duplicates;

    may_be_committed = true;
    storage.updater->acknowledge(*sequence, uid, SharedMergeTreePartsUpdater::Durability::Keeper);
    attempt.setCommitted();
    storage.updater->show(*sequence);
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

std::variant<Int64, SharedMergeTreeSink::Refusal> SharedMergeTreeSink::send(
    NewPart & new_part, const SharedMergeTreeSession::JoinedPtr & joined_ptr, PartRecord & record, const std::optional<String> & small_files,
    const TokenHashes & tokens, const TokenView & view, std::unique_ptr<SharedMergeTreeKeeper::Insert> & insert)
{
    const auto & joined = *joined_ptr;
    auto & part = new_part.temp_part->part;
    auto & attempt = *new_part.attempt;

    /// The upload can have begun in an earlier session, but not in an earlier epoch.
    if (joined.epoch.epoch != attempt.getJoined().epoch.epoch)
        throwEpochClosed(attempt.getJoined(), part->name);

    /// The request replaces a token if its rows are not in the table any more.
    TokenHashes absent_tokens;
    if (view.tokens.empty())
        absent_tokens = tokens;
    for (const auto & token : view.tokens)
        if (token.state != SharedMergeTreeKeeper::TokenState::Void)
            absent_tokens.push_back(token.hash);

    try
    {
        fault_injection->setKeeper(joined.keeper);
        auto allocated = joined.table->allocateInsert(fault_injection, joined.epoch, part->info.getPartitionId(), absent_tokens);
        if (std::holds_alternative<SharedMergeTreeKeeper::ExistingToken>(allocated))
            return Refusal::Token;
        insert = std::get<std::unique_ptr<SharedMergeTreeKeeper::Insert>>(std::move(allocated));
    }
    catch (const zkutil::KeeperMultiException & e)
    {
        /// Each request checks the own epoch, so this is often the first one that finds it closed.
        if (e.getPathForFirstFailedOp() == joined.table->epochPath(joined.epoch.epoch))
            throwEpochClosed(joined, part->name);
        throw;
    }

    FailPointInjection::pauseFailPoint(FailPoints::smt_insert_pause_before_send);

    /// Each request has a new block number, so the part gets a new name. No entry with the old one is or will be in the log.
    storage.updater->removeLocalPart(attempt.uid());
    /// The level stays: with `optimize_on_insert` the engines that merge rows create parts of the level 1.
    StorageSharedMergeTree::setBlockNumber(*part, insert->blockNumber());
    StorageSharedMergeTree::moveToFinalDirectory(*part, attempt.uid());
    record.name = part->name;

    LogEntry entry;
    entry.type = "insert";
    entry.epoch = joined.epoch.epoch;
    entry.id = attempt.uid();
    entry.replica = storage.session->getIdentity().replica;
    entry.created = time(nullptr);
    entry.added.push_back({record, small_files});
    entry.tokens = tokens;
    entry.resolved = joined.attempts->getResolved();

    /// The entry can be applied before the reply arrives, so all of this comes before the request.
    storage.updater->addLocalPart(attempt.uid(), part);
    attempt.setSent();
    /// Throws only if nothing was sent.
    const auto result = insert->send(entry, storage.updater->pinFloor(), /*extra=*/ {}, &view, /*partitions=*/ nullptr, checked_metadata_version);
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
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Replaced)
        storage.recovery->throwReplaced();
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Token)
    {
        /// Merges do not have to wait for this block number while the tokens are read.
        insert.reset();
        return Refusal::Token;
    }
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Fence && !joined.keeper->expired())
    {
        LOG_DEBUG(storage.log, "The block number of the part {} was taken away by a drop of its partition, so it gets a new one", part->name);
        insert.reset();
        return Refusal::BlockNumber;
    }
    /// The fence is gone together with the session that has created it, so the next session gets a new one.
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Fence)
        throw Coordination::Exception(Coordination::Error::ZSESSIONEXPIRED, "The block number at {} is not reserved any more", refused.path);
    if (refused.reason == SharedMergeTreeKeeper::Refused::Reason::Metadata)
    {
        insert.reset();
        const auto refused_version = checked_metadata_version.value_or(record.metadata_version);
        const auto query_status = context->getProcessListElement();
        StorageSharedMergeTree::ChangedStructure changed;
        try
        {
            changed = storage.getChangedStructure(joined_ptr, *new_part.metadata, [&]
            {
                if (query_status)
                    query_status->checkTimeLimit();
            });
        }
        catch (const Exception & e)
        {
            /// The session was lost, or the epoch was closed. Nothing of the part is in the table, so the next session can try it again.
            if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY)
                throw;
            throw Coordination::Exception(Coordination::Error::ZSESSIONEXPIRED, "Cannot look for the new columns of the table: {}", e.message());
        }
        const auto version = changed.metadata->getMetadataVersion();
        /// An `ALTER` changes the node together with the log, so by now the version is a higher one. Otherwise somebody else has changed the
        /// node, and every further try would be refused too.
        if (version == refused_version)
            throw Coordination::Exception(refused.code,
                "Keeper has refused it at the path {}, but the log has no newer structure than the version {}", refused.path, refused_version);
        if (!changed.alters)
        {
            checked_metadata_version = version;
            LOG_DEBUG(storage.log, "The table was altered while the part {} was written. It is committed with the metadata version {}", part->name, version);
            return Refusal::Metadata;
        }

        /// Keeper has refused the part as a whole, and this is known for sure. So its rows can be sent again, with the same tokens.
        LOG_INFO(storage.log, "The table was altered while the part {} was written. Its rows are written again with the metadata version {}", part->name, version);
        target_metadata = std::move(changed.metadata);
        alters.insert(alters.end(), changed.alters->begin(), changed.alters->end());
        checked_metadata_version.reset();
        return Refusal::Columns;
    }
    throw Coordination::Exception(refused.code, "Keeper has refused it at the path {}", refused.path);
}

}
