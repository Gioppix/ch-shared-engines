#include <Storages/StorageSharedMergeTree.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/IBackup.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Columns/ColumnSparse.h>
#include <Core/DeduplicateInsert.h>
#include <Core/Settings.h>
#include <DataTypes/IDataType.h>
#include <Databases/DatabaseReplicated.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/TemporaryFileOnDisk.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/copyData.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/sortBlock.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTPartition.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/DataPartStorageOnDiskBase.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MutationCommands.h>
#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeOnClusterStatement.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/SharedMergeTree/copyPartWithoutCalculatedFiles.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSnapshot.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/likePatternToRegexp.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/formatReadable.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/scope_guard.h>
#include <base/unit.h>

#include <atomic>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <optional>
#include <string_view>
#include <tuple>


namespace CurrentMetrics
{
    extern const Metric IDiskCopierThreads;
    extern const Metric IDiskCopierThreadsActive;
    extern const Metric IDiskCopierThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int BAD_DATA_PART_NAME;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int FAULT_INJECTED;
    extern const int INSERT_WAS_DEDUPLICATED;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NO_SUCH_DATA_PART;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT;
    extern const int TABLE_SIZE_LIMIT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_attach_pause_before_commit[];
    extern const char smt_too_high_metadata_version[];
    extern const char smt_drop_partition_pause_before_commit[];
    extern const char smt_drop_partition_in_small_chunks[];
    extern const char smt_move_partition_pause_after_copy[];
    extern const char smt_move_partition_pause_before_commit[];
    extern const char smt_move_partition_pause_before_last_look[];
    extern const char smt_partition_fail_after_acknowledge[];
    extern const char smt_replace_partition_pause_before_block_numbers[];
    extern const char smt_replace_partition_pause_before_parts[];
    extern const char smt_replace_partition_pause_before_commit[];
    extern const char smt_restore_pause_before_definition[];
}

namespace Setting
{
    extern const SettingsBool allow_attach_unconfirmed_parts;
    extern const SettingsBool allow_replace_partition_from_empty_source;
    extern const SettingsUInt64 max_partition_size_to_drop;
    extern const SettingsUInt64 max_table_size_to_drop;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
    extern const MergeTreeSettingsUInt64 max_table_size_bytes_compressed;
    extern const MergeTreeSettingsUInt64 max_table_size_bytes_uncompressed;
    extern const MergeTreeSettingsUInt64 max_table_size_rows;
}

using SharedMergeTree::LogEntry;
using SharedMergeTree::Manifest;
using SharedMergeTree::PartRecord;
using JoinedPtr = SharedMergeTreeSession::JoinedPtr;
using Refused = SharedMergeTreeKeeper::Refused;

namespace
{

/// A large transaction holds up all other clients of Keeper: 10,000 removes took about 0.1 seconds.
constexpr size_t max_parts_of_drop = 10000;
/// Each of them also creates a node with its whole record and at least one reference, and the entry contains all records.
constexpr size_t max_parts_of_detach = 1000;
constexpr size_t max_parts_of_replace = 1000;
/// All threads that copy files for one statement.
constexpr size_t max_copy_threads = 16;
/// A packed part of another engine is kept in memory until it is written. Several of them together need no more than one large part does.
constexpr size_t max_bytes_of_copies_in_memory = 1_GiB;

/// By partitions, the lowest version of the data in these parts.
template <typename Parts, typename GetInfo>
MapWithMemoryTracking<String, Int64> getLowestVersions(const Parts & parts, GetInfo && get_info)
{
    MapWithMemoryTracking<String, Int64> result;
    for (const auto & part : parts)
    {
        const MergeTreePartInfo & info = get_info(part);
        const auto [it, inserted] = result.emplace(info.getPartitionId(), info.getDataVersion());
        if (!inserted)
            it->second = std::min(it->second, info.getDataVersion());
    }
    return result;
}

/// Throws if a lightweight `UPDATE` is not applied to one of the parts yet. A part that is detached or copied gets a new block number later, and
/// after that nobody would apply the patch to it. All of them belong to one partition.
template <typename Parts, typename Patches, typename GetInfo>
void checkHasNoPatches(const Parts & parts, const Patches & patches, GetInfo && get_info, const String & command, const StorageID & table_id)
{
    const auto newest = std::ranges::max_element(patches, {}, [&](const auto & patch) { return get_info(patch).getDataVersion(); });
    if (newest == patches.end())
        return;
    const MergeTreePartInfo & patch = get_info(*newest);
    for (const auto & part : parts)
        if (const MergeTreePartInfo & info = get_info(part); info.getDataVersion() < patch.getDataVersion())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot execute {}, because the lightweight UPDATE of the patch part {} is not applied to the part {} of {} yet, and would be lost. "
                "Run ALTER TABLE {} APPLY PATCHES IN PARTITION ID '{}' SETTINGS mutations_sync = 2 first, and no other update meanwhile",
                command, patch.getPartNameV1(), info.getPartNameV1(), table_id.getNameForLogs(), table_id.getFullTableName(), info.getPartitionId());
}

constexpr auto get_info_of_state = [](const SharedMergeTreePartsUpdater::PartState & part) -> const MergeTreePartInfo & { return part.info; };
constexpr auto get_info_of_part = [](const MergeTreeData::DataPartPtr & part) -> const MergeTreePartInfo & { return part->info; };

/// These commands only build something that a part can also do without. All others count, also one that is added later: a list of the
/// dangerous ones would miss it, and a change would be lost without a message.
bool isOptionalForPart(const MutationCommand & command)
{
    using Type = MutationCommand::Type;
    return command.type == Type::MATERIALIZE_INDEX || command.type == Type::MATERIALIZE_PROJECTION
        || command.type == Type::MATERIALIZE_STATISTICS || command.type == Type::MATERIALIZE_TTL;
}

struct AcceptedMutation
{
    String id;
    /// By partitions. An empty name stands for all of them.
    std::map<String, Int64> block_numbers;
    String command;
    String error;
};
using AcceptedMutations = VectorWithMemoryTracking<AcceptedMutation>;

/// The mutations have to be in their order.
void checkHasMutations(
    const MapWithMemoryTracking<String, Int64> & lowest_versions, const AcceptedMutations & mutations, const StorageID & table,
    const String & command)
{
    const AcceptedMutation * oldest = nullptr;
    size_t count = 0;
    for (const auto & mutation : mutations)
    {
        const bool is_missing = std::ranges::any_of(lowest_versions, [&](const auto & partition)
        {
            auto number = mutation.block_numbers.find(partition.first);
            if (number == mutation.block_numbers.end())
                number = mutation.block_numbers.find("");
            return number != mutation.block_numbers.end() && partition.second < number->second;
        });
        if (is_missing && !count++)
            oldest = &mutation;
    }
    if (!oldest)
        return;

    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Cannot execute {}, because mutations of {} were accepted and have not reached all of these parts yet: {}, the oldest one is {} {}{}. "
        "Nothing would execute them after this statement. Wait until they are done, see system.mutations, or give them up with KILL MUTATION. "
        "If there is always a new one, pause the statements that create them",
        command, table.getNameForLogs(), count, oldest->id, oldest->command, oldest->error.empty() ? "" : ", it has failed with: " + oldest->error);
}

/// Of a table with another engine. Before its parts are taken, the ones that are done do not matter: the parts will have them. After that they
/// do, because one can have been accepted and done in between.
AcceptedMutations getAcceptedMutations(const MergeTreeData & table, bool with_done)
{
    const auto statuses = table.getMutationsStatus();
    const auto unfinished = table.getUnfinishedMutationCommands();
    AcceptedMutations result;
    for (const auto & status : statuses)
    {
        /// One for each command.
        if ((status.is_done && !with_done) || (!result.empty() && result.back().id == status.id))
            continue;
        const auto commands = unfinished.find(status.id);
        /// `assertNoUnappliedMetadataMutationsForParts` is responsible for the ones of an `ALTER`.
        const auto does_not_count = [](const MutationCommand & command)
        {
            return isOptionalForPart(command) || command.type == MutationCommand::Type::READ_COLUMN || (command.isDropOrRename() && !command.clear);
        };
        const bool is_done = commands == unfinished.end();
        if (is_done ? with_done : !std::ranges::all_of(commands->second, does_not_count))
            result.push_back({status.id, status.block_numbers, status.command, status.latest_fail_reason});
    }
    return result;
}

[[noreturn]] void throwHasForeignRows(const StorageID & table_id)
{
    throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
        "The table {} was empty when the RESTORE has begun, but now it has rows that this RESTORE has not written. Another RESTORE or an INSERT "
        "has added them, for example a materialized view that reads from Kafka. Nothing of this table was restored by this RESTORE. "
        "Only a table that existed before the RESTORE can accept additional rows with `allow_non_empty_tables` = 1",
        table_id.getNameForLogs());
}

}

/// One statement that takes parts out of the table, or puts detached ones back. Repeating any step of it does no harm.
class StorageSharedMergeTree::PartitionStatement
{
public:
    struct NewPart
    {
        /// Declared first, because it has to outlive the part.
        SharedMergeTreePartAttemptPtr attempt;
        /// Not for a detached part, which nobody reads.
        MutableDataPartPtr part;
    };
    using NewParts = VectorWithMemoryTracking<NewPart>;

    /// The table that the parts of a `MOVE PARTITION` leave. The statement belongs to the other one.
    struct Source
    {
        StorageSharedMergeTree & storage;
        const SharedMergeTreeSession::Joined & joined;
        SharedMergeTreeKeeper::Commit::MoveSource commit;
        Coordination::Requests checks;
        /// As `mutations_version` of `send`, for the table that the parts leave.
        Int32 mutations_version;
    };

    PartitionStatement(StorageSharedMergeTree & storage_, const ContextPtr & context)
        : storage(storage_), settings(context->getSettingsRef()), query_status(context->getProcessListElementSafe())
        , on_cluster_entry(context->getOnClusterEntry())
    {
    }

    /// At least once, also if the statement fails after that.
    bool hasCommitted() const { return has_committed; }
    /// A `DROP` of an empty partition commits too, but removes nothing.
    bool hasRemovedParts() const { return has_removed_parts; }

    void checkCancelled() const
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (storage.shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    }

    /// With `needs_empty_table_`, Keeper refuses the commit if the table has any part, whichever server has added it.
    void setRestore(bool needs_empty_table_)
    {
        is_restore = true;
        needs_empty_table = needs_empty_table_;
    }

    /// Other statements copy their parts again if a commit was lost, but a RESTORE has uploaded them once, which can take hours. So as soon as
    /// it is proven that the commit is not in the log, its step takes the parts back at its beginning, and sends them with other numbers.
    void takeBack(CopiedParts & copies);

    /// The table that the statement names, if it is not the one that gets the parts.
    void setNamedTable(const StorageSharedMergeTree & table) { named_table = &table; }

    /// For a statement from the log of a `Replicated` database. Its last commit also finishes the entry of the database. Otherwise a server
    /// that dies between the two would leave an entry that another replica executes again. Each commit before that checks that this
    /// replica still executes the entry: after the end of a session, another one can have finished it, and new rows would be removed.
    /// The last commit of a statement with `ON CLUSTER` marks its entry too, and each one before it checks that nobody has done that.
    void setDatabaseTransaction(const ContextPtr & context, bool finishes_entry_)
    {
        database_transaction = context->getZooKeeperMetadataTransaction();
        finishes_entry = finishes_entry_;
        if (database_transaction && !database_transaction->isExecuted())
        {
            active_node_path = database_transaction->getActiveNodePath();
            is_report_deferred = storage.hasRecovery();
        }
    }

    /// `repeat` for a statement, which returns when the object storage has its entry, if the table can be recovered from it.
    /// `after_unknown_outcome` tells the user what to do if nobody knows whether it was committed.
    void run(const String & what, const std::function<bool(const JoinedPtr &)> & step,
        const String & after_unknown_outcome = "The statement can be repeated")
    {
        has_last_commit = false;
        repeat(what, step, after_unknown_outcome);
        if (finishes_entry && !has_last_commit)
            SharedMergeTreeDatabaseEntry::markWithoutCommit(on_cluster_entry, *named_table->session);
        /// A statement that is repeated can find nothing to do, because the first one was committed. But that one was not confirmed, so the
        /// object storage may not have its entry yet. After the last commit, the statement has waited for that already.
        if (is_report_deferred)
        {
            if (finishes_entry)
                storage.commitBeforeReport(database_transaction);
        }
        else if (!has_last_commit)
            storage.waitForRecovery(storage.updater->getPosition());
    }

    /// Calls `step` until it returns true, also in a new session.
    void repeat(const String & what, const std::function<bool(const JoinedPtr &)> & step,
        const String & after_unknown_outcome = "The statement can be repeated")
    {
        ZooKeeperRetriesControl retries("StorageSharedMergeTree::PartitionStatement", storage.log.load(), {
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            query_status});
        try
        {
            retries.retryLoop([&]
            {
                const auto joined = storage.session->tryGetJoinedForInsert();
                if (!joined)
                {
                    retries.setUserError(Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The replica is in readonly mode at the moment: {}", storage.session->getReadonlyReason()));
                    return;
                }
                if (sent)
                {
                    /// Its session is over, or it did not answer.
                    if (!sent->commit->wasSentIn(*joined->keeper))
                        for (const auto & new_part : sent->new_parts)
                            new_part.attempt->setReplyLost();
                    const auto sequence = sent->commit->resolve(*joined->keeper);
                    auto resolved = std::move(*sent);
                    sent.reset();
                    if (sequence)
                    {
                        has_last_commit = resolved.is_last;
                        if (resolved.is_last)
                            database_ops.clear();
                        has_removed_parts |= resolved.removes_parts;
                        setCommitted(*sequence, resolved.id, std::move(resolved.new_parts));
                        if (const auto source_sequence = resolved.commit->getSourceSequence())
                            resolved.source->updater->acknowledge(*source_sequence, resolved.source_id);
                        if (resolved.is_last)
                            return;
                    }
                    else if (is_restore)
                    {
                        for (const auto & new_part : resolved.new_parts)
                            storage.updater->removeLocalPart(new_part.attempt->uid());
                        absent_parts = std::move(resolved.new_parts);
                    }
                    else
                        discard(resolved.new_parts);
                }
                try
                {
                    while (!step(joined))
                        checkCancelled();
                }
                catch (const Exception & e)
                {
                    /// The session has changed while the step waited for the log. Nothing is sent without a reply at that point, so
                    /// the step begins again in the next session.
                    if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY || storage.session->tryGetJoined() == joined)
                        throw;
                    retries.setUserError(e);
                }
            });
        }
        catch (const Exception & e)
        {
            if (!sent)
                throw;
            /// Resolved in the background, like an insert. Until then nobody knows whether the objects of the new parts are used.
            if (!sent->new_parts.empty())
            {
                LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
                SharedMergeTreePartsUpdater::Unresolved::Attempts attempts;
                attempts.reserve(sent->new_parts.size());
                for (auto & new_part : sent->new_parts)
                    attempts.push_back(std::move(new_part.attempt));
                storage.updater->addUnresolved({std::move(sent->commit), std::move(attempts)});
            }
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Unknown whether {} was finished, because the reply of Keeper was lost: {}. {}", what, e.message(), after_unknown_outcome);
        }
        /// Keeper has refused the last commit, and then nothing was left to do. The database does the same for a statement without a commit.
        if (!database_ops.empty())
            database_transaction->getZooKeeper()->multi(std::exchange(database_ops, {}));
    }

    /// Without `id` it gets the one of a new fence.
    LogEntry makeEntry(const SharedMergeTreeSession::Joined & joined, const String & type, const String & id = {}) const
    {
        LogEntry entry;
        entry.type = type;
        entry.epoch = joined.epoch.epoch;
        entry.id = id.empty() ? storage.session->makeFence(joined).toString() : id;
        entry.replica = storage.session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.resolved = joined.attempts->getResolved();
        return entry;
    }

    /// For an insert from before a recovery that nobody knew to be confirmed: puts its tokens into the entry, so that a client that repeats
    /// it later does not double its rows. Throws if nobody has confirmed that the client has not repeated it before, or if the table has one
    /// of the tokens already. A statement that has turned deduplication off does not look at the tokens, but it needs the confirmation, too:
    /// where deduplication is off, the table does not recognize any repeated insert.
    SharedMergeTreeKeeper::TokenView addTokens(
        const SharedMergeTreeSession::Joined & joined, const PartRecord & detached, const IMergeTreeDataPart & part, LogEntry & entry) const
    {
        const bool is_deduplicated = isDeduplicationEnabledForInsert(/*is_async_insert=*/ false, settings);
        /// The lost table had all tokens of it. They can be the ones of an earlier insert of the same data, and both can have been confirmed.
        const bool is_duplicate = detached.unconfirmed->status == "duplicate";
        /// The table knows a repeated insert only until its tokens are too old.
        auto check_confirmed = [&]
        {
            if (is_duplicate && is_deduplicated)
                throw Exception(ErrorCodes::INSERT_WAS_DEDUPLICATED,
                    "The table probably has rows of the detached part {} already: when Keeper was lost, it knew all deduplication tokens of this "
                    "insert. It can also be a second insert of the same data, if that came after `replicated_deduplication_window_seconds`. "
                    "Drop the part, or attach it with SETTINGS allow_attach_unconfirmed_parts = 1, deduplicate_insert = 'disable', which can double "
                    "rows. It cannot be read before that. So stop the merges on every replica first, and detach the part again if its rows are there "
                    "twice", detached.name);
            if (!settings[Setting::allow_attach_unconfirmed_parts])
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "The detached part {} is an insert from before the table was recovered, and {}. A detached part cannot be read. So stop the merges "
                    "on every replica, attach the part with SETTINGS allow_attach_unconfirmed_parts = 1, and detach it again if its rows are there "
                    "twice", detached.name, is_duplicate ? "the table probably has its rows already"
                        : is_deduplicated ? "nobody knows whether the client has repeated it. The table does not know its deduplication tokens, but it "
                            "forgets them after a time"
                        : "nobody knows whether the client has repeated it. Deduplication is off for this statement, so nothing looks for that");
        };

        String text;
        readStringUntilEOF(text, *part.getDataPartStorage().readFile(SharedMergeTree::InsertTokens::file_name, getReadSettings(), std::nullopt));
        const auto hashes = SharedMergeTree::parseRecord<SharedMergeTree::InsertTokens>(text).tokens;
        if (hashes.empty())
        {
            check_confirmed();
            return {};
        }

        auto view = joined.table->readTokens(*joined.keeper, joined.epoch, part.info.getPartitionId(), hashes, /*uid=*/ {});
        if (!view.epoch_open)
        {
            storage.updater->handleClosedEpoch(joined);
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The replica has lost its epoch {}", joined.epoch.epoch);
        }
        size_t known = 0;
        for (const auto & token : view.tokens)
        {
            /// A `Void` one is replaced: the rows of that insert were dropped, so they do not count, as for an insert.
            if (token.state == SharedMergeTreeKeeper::TokenState::Duplicate)
                ++known;
            else
                entry.tokens.push_back(token.hash);
        }
        if (known == view.tokens.size() && is_deduplicated && !is_duplicate)
            throw Exception(ErrorCodes::INSERT_WAS_DEDUPLICATED,
                "The table has an insert with the same data as the detached part {}, because it knows all of its deduplication tokens ({}). Probably "
                "the client has repeated the insert. Drop the part if the same data cannot have been inserted twice on purpose, or attach it with "
                "SETTINGS allow_attach_unconfirmed_parts = 1, deduplicate_insert = 'disable', which can double rows",
                detached.name, known);
        /// For example an asynchronous insert of several clients, and only some of them have repeated theirs.
        if (known && known < view.tokens.size() && is_deduplicated)
            throw Exception(ErrorCodes::INSERT_WAS_DEDUPLICATED,
                "The table has some rows of the detached part {} already, because it knows {} of its {} deduplication tokens. The other rows can be "
                "from other clients, and then they are only in this part, so do not drop it. Stop the merges on every replica, attach it with "
                "SETTINGS allow_attach_unconfirmed_parts = 1, deduplicate_insert = 'disable', and delete the rows that are there twice",
                detached.name, known, view.tokens.size());
        check_confirmed();
        return view;
    }

    /// The uid of a part that is made of the objects of another one.
    SharedMergeTreePartAttemptPtr startClone(const JoinedPtr & joined) const
    {
        /// Nothing is written there. Two statements can use the same part, so its name would not be unique.
        return storage.startPart(joined, 'c', "clone_" + getRandomASCIIString(32));
    }

    /// Returns nothing if it was committed. Keeps the commit if nobody knows, and then throws.
    /// See `SharedMergeTreeKeeper::Commit::send` for `metadata_version`. With `mutations_version` it is refused if there is another mutation
    /// since this version of `mutations` was read.
    std::optional<Refused> send(
        const SharedMergeTreeSession::Joined & joined, std::unique_ptr<SharedMergeTreeKeeper::Commit> & commit, const LogEntry & entry,
        const SharedMergeTreeKeeper::PartitionViews & views, NewParts && new_parts, bool is_last, bool keep_refused_parts = false,
        Source * source = nullptr, std::optional<Int32> metadata_version = {}, std::optional<Int32> mutations_version = {},
        const SharedMergeTreeKeeper::TokenView * tokens = nullptr)
    {
        const String source_id = source ? source->commit.entry.id : "";
        std::optional<size_t> mutations_index;
        std::optional<size_t> index_of_empty_table;
        const auto result = [&]
        {
            try
            {
                auto extra = source ? source->checks : Coordination::Requests{};
                if (source || mutations_version)
                {
                    mutations_index = extra.size();
                    extra.push_back(zkutil::makeCheckRequest(
                        (source ? source->joined : joined).table->mutationsPath(), source ? source->mutations_version : *mutations_version));
                }
                if (needs_empty_table)
                {
                    index_of_empty_table = extra.size();
                    extra.push_back(zkutil::makeCheckRequest(joined.table->partsPath(), -1, false, Coordination::Stat{
                        .czxid = -1, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = -1,
                        .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = 0, .pzxid = -1}));
                }
                const bool finishes_statement = is_last && finishes_entry;
                if (on_cluster_entry)
                {
                    /// Of the table that the statement names.
                    const auto & incarnation = (source ? source->joined : joined).table->getMarker().incarnation;
                    std::ranges::move(SharedMergeTreeDatabaseEntry::makeRequestsOnCluster(*on_cluster_entry, incarnation, finishes_statement),
                        std::back_inserter(extra));
                    if (!finishes_statement)
                        SharedMergeTreeOnClusterStatement::setRepeatable(entry.id);
                }
                else if (finishes_statement)
                {
                    takeDatabaseOperations();
                    extra.insert(extra.end(), database_ops.begin(), database_ops.end());
                }
                else if (!active_node_path.empty())
                {
                    extra.push_back(zkutil::makeCheckRequest(active_node_path, -1));
                    /// A shard with the same table does not wait for this one. If it has finished the statement, new rows stay.
                    if (const auto & path = database_transaction->getExecutedTablePath(); !path.empty())
                        extra.push_back(zkutil::makeCheckRequest(path, -1, /*not_exists=*/ true));
                }
                /// Whoever has to clean up after a RESTORE that has ended half-way needs the names, also if the outcome is not known.
                if (is_restore)
                {
                    Strings names;
                    for (const auto & added : entry.added)
                        names.push_back(added.part.name);
                    LOG_INFO(storage.log, "The RESTORE is about to add the parts {}", fmt::join(names, ", "));
                }
                /// The entry can be applied before the reply arrives.
                for (const auto & [attempt, part] : new_parts)
                {
                    if (part)
                        storage.updater->addLocalPart(attempt->uid(), part);
                    attempt->setSent();
                }
                return commit->send(
                    entry, storage.updater->pinFloor(), extra, tokens, &views, metadata_version,
                    source ? &source->commit : nullptr);
            }
            catch (...)
            {
                /// Nothing was sent.
                discard(new_parts);
                throw;
            }
        }();
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
        {
            has_last_commit = is_last;
            if (is_last)
                database_ops.clear();
            has_removed_parts |= !entry.removed.empty();
            setCommitted(committed->sequence, entry.id, std::exchange(new_parts, {}));
            if (source)
                source->storage.updater->acknowledge(committed->source_sequence.value(), source_id);
            LOG_INFO(storage.log, "The log entry {} of the type '{}' removes {} parts, detaches {} and adds {}",
                committed->sequence, entry.type, entry.removed.size(), entry.detached.size(), entry.added.size());
            return {};
        }
        if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
        {
            sent.emplace(
                std::move(commit), std::exchange(new_parts, {}), entry.id, is_last, !entry.removed.empty(), source ? &source->storage : nullptr, source_id);
            std::rethrow_exception(unknown->error);
        }
        if (keep_refused_parts)
            for (const auto & new_part : new_parts)
                storage.updater->removeLocalPart(new_part.attempt->uid());
        else
            discard(new_parts);

        auto refused = std::get<Refused>(result);
        if (mutations_index && refused.extra_index == mutations_index && refused.code == Coordination::Error::ZBADVERSION)
            refused.reason = Refused::Reason::Mutations;
        if (index_of_empty_table && refused.extra_index == index_of_empty_table)
            throwHasForeignRows(storage.getStorageID());
        switch (refused.reason)
        {
            case Refused::Reason::MissingInput:
            case Refused::Reason::Mutations:
            case Refused::Reason::Partition:
            case Refused::Reason::Token:
            case Refused::Reason::Fence:
                /// In a session that is over, the next step would end in the same way.
                if (refused.code == Coordination::Error::ZSESSIONEXPIRED)
                    break;
                return refused;
            case Refused::Reason::Metadata:
                /// An `ALTER` changes the node together with the log, so the next step sees a higher version. Otherwise somebody else has changed
                /// the node, and every further step would be refused too.
                if (!metadata_version)
                    throw Exception(ErrorCodes::METADATA_MISMATCH,
                        "The structure of {} was changed by an ALTER since the statement has compared the two tables. Nothing was changed by this step. Repeat the statement",
                        (refused.is_in_source ? source->storage : storage).getStorageID().getNameForLogs());
                if (refused_metadata_version == metadata_version)
                    break;
                refused_metadata_version = metadata_version;
                return refused;
            case Refused::Reason::Epoch:
                if (refused.is_in_source)
                    source->storage.updater->handleClosedEpoch(source->joined);
                else
                    storage.updater->handleClosedEpoch(joined);
                break;
            case Refused::Reason::Replaced:
                (refused.is_in_source ? source->storage : storage).recovery->throwReplaced();
            default:
                break;
        }
        throw Coordination::Exception(refused.code, "Keeper has refused it at the path {}", refused.path);
    }

    /// Gives the copies the block numbers of the commit, and adds them to the entry.
    void addCopies(const SharedMergeTreeKeeper::Commit & commit, CopiedParts & copies, LogEntry & entry) const;
    /// `send` with these copies as the new parts. They stay in `copies` if Keeper has refused it.
    std::optional<Refused> sendCopies(
        const SharedMergeTreeSession::Joined & joined, std::unique_ptr<SharedMergeTreeKeeper::Commit> & commit, const LogEntry & entry,
        const SharedMergeTreeKeeper::PartitionViews & views, CopiedParts & copies, Source * source = nullptr);
    /// Deletes the objects of all copies from `first` on.
    void discardCopies(CopiedParts & copies, size_t first = 0);

    /// Throws if a mutation has not reached one of these parts, or if they could not be attached again.
    void checkCanBeDetached(const SharedMergeTreePartsUpdater::Snapshot & snapshot, const String & command) const
    {
        storage.checkHasAcceptedMutations(getLowestVersions(snapshot.parts, get_info_of_state), *snapshot.mutations, command);
        /// `DETACH PART` stays possible: it is the way out if the mutation of an `ALTER` fails for one part each time.
        for (const auto & part : snapshot.parts)
            if (part.record->metadata_version < snapshot.mutations->getAltered())
                throw Exception(ErrorCodes::METADATA_MISMATCH,
                    "Cannot execute {}, because the part {} of {} does not have the structure of the last ALTER yet, so it could not be attached "
                    "again. Wait until the mutation is done, see system.mutations. If it was killed, run OPTIMIZE TABLE ... PARTITION ... FINAL. "
                    "If it fails for this part each time, detach the part with DETACH PART",
                    command, part.record->name, storage.getStorageID().getNameForLogs());

        std::map<String, VectorWithMemoryTracking<SharedMergeTreePartsUpdater::PartState>> parts;
        std::map<String, VectorWithMemoryTracking<SharedMergeTreePartsUpdater::PartState>> patches;
        for (const auto & patch : snapshot.patches)
            patches[patch.info.getOriginalPartitionId()].push_back(patch);
        for (const auto & part : snapshot.parts)
            if (patches.contains(part.info.getPartitionId()))
                parts[part.info.getPartitionId()].push_back(part);
        for (const auto & [partition_id, in_partition] : parts)
            checkHasNoPatches(in_partition, patches.at(partition_id), get_info_of_state, command, storage.getStorageID());
    }

    void discard(NewParts & new_parts)
    {
        for (auto & [attempt, part] : new_parts)
        {
            if (part)
            {
                storage.updater->removeLocalPart(attempt->uid());
                storage.forgetPart(std::move(part));
            }
            attempt->discard();
        }
        new_parts.clear();
    }

private:
    struct Sent
    {
        std::unique_ptr<SharedMergeTreeKeeper::Commit> commit;
        NewParts new_parts;
        String id;
        bool is_last = false;
        bool removes_parts = false;
        /// Only of a move.
        StorageSharedMergeTree * source = nullptr;
        String source_id;
    };

    /// They stay here until they are committed, because a request that was refused is sent again with them.
    void takeDatabaseOperations()
    {
        if (!database_transaction || database_transaction->isExecuted())
            return;
        /// Another shard with the same table would execute the statement once more.
        if (database_transaction->getExecutedTablePath().empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The commit does not mark the statement of the database as executed in the table");
        if (is_report_deferred)
            database_transaction->moveOpsBeforeReportTo(database_ops);
        else
            database_transaction->moveOpsTo(database_ops);
    }

    /// Takes the parts over, so that no caller can discard them after an exception: they are parts of the table now.
    void setCommitted(Int64 sequence, const String & id, NewParts new_parts)
    {
        has_committed = true;
        for (const auto & new_part : new_parts)
            new_part.attempt->setCommitted();
        storage.updater->acknowledge(sequence, id, is_report_deferred
            ? SharedMergeTreePartsUpdater::Durability::Keeper : SharedMergeTreePartsUpdater::Durability::ObjectStorage);
        fiu_do_on(FailPoints::smt_partition_fail_after_acknowledge,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after the log entry {} was committed", sequence);
        });
    }

    StorageSharedMergeTree & storage;
    const Settings & settings;
    const QueryStatusPtr query_status;

    bool has_committed = false;
    bool has_removed_parts = false;

    ZooKeeperMetadataTransactionPtr database_transaction;
    const std::shared_ptr<const OnClusterEntry> on_cluster_entry;
    const StorageSharedMergeTree * named_table = &storage;
    /// Whether the last commit is the last one of the whole statement.
    bool finishes_entry = true;
    /// The worker of the database waits for the object storage, and then it reports the entry. The operations that stop a second execution
    /// cannot wait for that, so they are in the last commit.
    bool is_report_deferred = false;
    bool is_restore = false;
    bool needs_empty_table = false;
    String active_node_path;
    Coordination::Requests database_ops;

    /// The last request, if its outcome is not known.
    std::optional<Sent> sent;
    /// Only of a RESTORE, see `takeBack`.
    NewParts absent_parts;
    /// The last commit of the statement, which has an entry above everything that the statement has read. After an earlier one, another
    /// statement can have done the rest.
    bool has_last_commit = false;

    std::optional<Int32> refused_metadata_version;
};

/// The proof is in `ARCHITECTURE.md`, section 7, "`DROP PARTITION`". The model is `Partition.tla`.
bool StorageSharedMergeTree::tryDropPartition(
    const JoinedPtr & joined, const String & partition_id, bool detach, PartitionStatement & statement)
{
    const auto client = std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper);
    const auto & table = *joined->table;

    /// Before the block number, so that another drop which is committed in between is noticed.
    auto views = table.readPartitions(*joined->keeper, joined->epoch, {partition_id});
    if (views.empty())
        return true;
    auto drop = table.allocateDrop(client, joined->epoch, partition_id, views.at(partition_id));
    if (!drop)
        return true;
    table.removeEarlierFences(*drop, views.at(partition_id), [&] { statement.checkCancelled(); });

    size_t max_parts = detach ? max_parts_of_detach : max_parts_of_drop;
    fiu_do_on(FailPoints::smt_drop_partition_in_small_chunks, { max_parts = 2; });

    while (true)
    {
        statement.checkCancelled();
        /// Before the log, so that the look below sees every mutation up to this version. With a newer one, the commit is refused.
        std::optional<Int32> mutations_version;
        if (detach)
            mutations_version = table.readMutationsVersion(*joined->keeper);
        /// From now on only merges change the parts below the block number, so this list is complete.
        auto snapshot = updater->applyToHead(joined, {partition_id}, [&] { statement.checkCancelled(); });
        auto & parts = snapshot.parts;
        std::erase_if(parts, [&](const auto & part) { return part.info.max_block >= drop->blockNumber(); });
        if (detach && parts.empty())
            return true;
        /// Also because of an update that is newer than the block number: it has read these parts, because they are still there.
        if (detach)
            statement.checkCanBeDetached(snapshot, fmt::format("DETACH PARTITION {}", partition_id));
        /// The rows of these updates are all below the block number, and the list is complete too. After a `DETACH` nobody needs them, and they
        /// stay until they are cleaned up.
        auto & patches = snapshot.patches;
        std::erase_if(patches, [&](const auto & patch) { return detach || patch.info.getDataVersion() >= drop->blockNumber(); });
        std::ranges::sort(parts, {}, [](const auto & part) { return part.info.min_block; });

        /// The patches go last, because the parts that are left still need them.
        const bool is_last = parts.size() + patches.size() <= max_parts;
        if (parts.size() > max_parts)
            parts.resize(max_parts);
        if (parts.size() + patches.size() > max_parts)
            patches.resize(max_parts - parts.size());

        auto entry = statement.makeEntry(*joined, detach ? "detach" : "drop");
        PartitionStatement::NewParts clones;
        for (const auto & part : parts)
        {
            entry.removed.push_back(*part.record);
            if (detach)
            {
                clones.push_back({statement.startClone(joined), nullptr});
                entry.detached.push_back(clones.back().attempt->makeClone(*part.record));
                /// As in the versions that had this fault, see `SharedMergeTreePartsUpdater::repairMetadataVersion`.
                fiu_do_on(FailPoints::smt_too_high_metadata_version, { entry.detached.back().metadata_version += 100; });
            }
        }
        for (const auto & patch : patches)
            entry.removed.push_back(*patch.record);
        if (is_last || !parts.empty())
            entry.void_ranges.push_back({{0, is_last ? drop->blockNumber() - 1 : parts.back().info.max_block}, partition_id});

        FailPointInjection::pauseFailPoint(FailPoints::smt_drop_partition_pause_before_commit);

        std::optional<Refused> refused;
        if (is_last)
        {
            refused = statement.send(
                *joined, drop, entry, views, std::move(clones), is_last, /*keep_refused_parts=*/ false, /*source=*/ nullptr, /*metadata_version=*/ {},
                mutations_version);
            if (!refused)
                return true;
        }
        else
        {
            auto attempt = table.createAttempt(client, joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
            refused = statement.send(
                *joined, attempt, entry, views, std::move(clones), is_last, /*keep_refused_parts=*/ false, /*source=*/ nullptr,
                /*metadata_version=*/ {}, mutations_version);
            if (!refused)
            {
                /// The block number is still there, so no part can have appeared below it since.
                views = table.readPartitions(*joined->keeper, joined->epoch, {partition_id});
                continue;
            }
        }

        /// After a merge or with a new mutation, the list has to be read again. Everything else needs a new block number.
        if (refused->reason != Refused::Reason::MissingInput && refused->reason != Refused::Reason::Mutations)
            return false;
    }
}

void StorageSharedMergeTree::dropPartitions(const std::optional<String> & partition_id, bool detach, const ContextPtr & query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPartitions");
    Strings partition_ids;
    bool is_contained = false;
    PartitionStatement search(*this, query_context);
    search.repeat("the search for partitions", [&](const JoinedPtr & joined)
    {
        is_contained = !beginStatement(joined, query_context, [&] { search.checkCancelled(); });
        if (is_contained)
            return true;
        partition_ids.clear();
        if (partition_id)
            partition_ids.push_back(*partition_id);
        else
            for (const auto & [id, view] : joined->table->readAllPartitions(*joined->keeper, joined->epoch))
                /// Patch parts go together with the partition whose rows they change.
                if (!isPatchPartitionId(id))
                    partition_ids.push_back(id);
        /// All partitions before the first commit. Also before the block numbers, which take the ones of running inserts away, because a statement
        /// that is refused can be repeated often. Each commit looks again.
        if (detach)
            search.checkCanBeDetached(
                updater->applyToHead(joined, NameSet(partition_ids.begin(), partition_ids.end()), [&] { search.checkCancelled(); }),
                fmt::format("DETACH PARTITION {}", partition_id.value_or("ALL")));
        return true;
    });
    if (is_contained)
        return;

    Strings finished;
    for (const auto & id : partition_ids)
    {
        PartitionStatement statement(*this, query_context);
        /// If the server dies before that, another replica begins again. This removes also what was inserted since, but until then
        /// nobody was told that the statement is finished.
        statement.setDatabaseTransaction(query_context, /*finishes_entry=*/ id == partition_ids.back());
        try
        {
            statement.run(fmt::format("the {} of the partition {}", detach ? "detach" : "drop", id),
                [&](const JoinedPtr & joined) { return tryDropPartition(joined, id, detach, statement); });
        }
        catch (Exception & e)
        {
            /// A partition with many parts needs several commits, and for example a new mutation can stop the next one.
            if (statement.hasRemovedParts())
                e.addMessage("Parts of the partition {} were {} already before the error. Run the statement again for the rest",
                    id, detach ? "detached" : "removed");
            if (!finished.empty())
            {
                /// The message also goes to the log and to `system.query_log`.
                const size_t named = std::min<size_t>(finished.size(), 100);
                e.addMessage("These partitions were {} before the error: {}{}", detach ? "detached" : "removed",
                    fmt::join(finished.begin(), finished.begin() + named, ", "),
                    named < finished.size() ? fmt::format(" and {} more", finished.size() - named) : "");
            }
            throw;
        }
        /// Not one that was empty.
        if (statement.hasRemovedParts())
            finished.push_back(id);
    }

    if (partition_ids.empty())
    {
        SharedMergeTreeDatabaseEntry::markWithoutCommit(query_context->getOnClusterEntry(), *session);
        const auto transaction = query_context->getZooKeeperMetadataTransaction();
        commitBeforeReport(transaction);
        /// See `PartitionStatement::run`.
        if (!transaction)
            waitForRecovery(updater->getPosition());
    }
}

/// The initiator has checked only the data of its own shard.
static bool isInitiatorInOwnShard(const ZooKeeperMetadataTransaction & transaction, const String & database_name)
{
    const auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
    const auto * replicated = dynamic_cast<const DatabaseReplicated *>(database.get());
    String initiator;
    return replicated && transaction.getZooKeeper()->tryGet(transaction.getTaskZooKeeperPath() + "/committed", initiator)
        && DatabaseReplicated::parseFullReplicaName(initiator).first == replicated->getShardName();
}

void StorageSharedMergeTree::checkHasReadParts() const
{
    /// They are read before the replica has joined. After a lost session, the last ones are good enough to tell the size.
    if (updater->getPosition() < 0)
        session->getJoined();
}

/// Unlike `getTotals`, it does not depend on whether queries can see each part already.
static SharedMergeTreePartsUpdater::Totals getSizeOfRecords(const SharedMergeTreePartsUpdater::Snapshot & snapshot)
{
    SharedMergeTreePartsUpdater::Totals size;
    snapshot.forEachPart([&](const auto & part)
    {
        /// Like `MergeTreeData::calculatePartsSize`: patch parts have new values for rows of other parts, but they need space.
        if (!part.info.isPatch())
            size.rows += part.record->rows;
        size.bytes += part.record->bytes;
        size.uncompressed_bytes += part.record->uncompressed_bytes;
    });
    return size;
}

/// Calls `check` for each limit that is set, with its name, its value, and what it counts.
static void forEachTableSizeLimit(const MergeTreeSettings & settings, auto && check)
{
    using Totals = SharedMergeTreePartsUpdater::Totals;
    const std::tuple<std::string_view, UInt64, size_t Totals::*> limits[] = {
        {"max_table_size_rows", settings[MergeTreeSetting::max_table_size_rows].value, &Totals::rows},
        {"max_table_size_bytes_compressed", settings[MergeTreeSetting::max_table_size_bytes_compressed].value, &Totals::bytes},
        {"max_table_size_bytes_uncompressed", settings[MergeTreeSetting::max_table_size_bytes_uncompressed].value, &Totals::uncompressed_bytes},
    };
    for (const auto & [name, limit, field] : limits)
        if (limit)
            check(name, limit, field);
}

static String formatTableSize(size_t SharedMergeTreePartsUpdater::Totals::* field, UInt64 size)
{
    return field == &SharedMergeTreePartsUpdater::Totals::rows ? fmt::format("{} rows", size) : formatReadableSizeWithBinarySuffix(size);
}

/// In a `Replicated` database, the initiator has checked its own shard. A server of another shard would repeat a refused entry for ever, and hold
/// up its database.
static bool isSecondaryInDatabase(const ContextPtr & query_context)
{
    const auto transaction = query_context->getZooKeeperMetadataTransaction();
    return transaction && !transaction->isInitialQuery();
}

bool StorageSharedMergeTree::hasTableSizeLimits() const
{
    bool has_limits = false;
    forEachTableSizeLimit(*getSettings(), [&](std::string_view, UInt64, auto) { has_limits = true; });
    return has_limits;
}

void StorageSharedMergeTree::checkTableSizeLimits(const ContextPtr & query_context) const
{
    if (!hasTableSizeLimits() || isSecondaryInDatabase(query_context))
        return;

    const auto size = getSizeOfRecords(updater->getSnapshot());
    forEachTableSizeLimit(*getSettings(), [&](std::string_view name, UInt64 limit, auto field)
    {
        if (size.*field > limit)
            throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
                "Table size limit exceeded: the table {} has {}, and the setting `{}` allows {}. What this statement has added before stays in the table",
                getStorageID().getNameForLogs(), formatTableSize(field, size.*field), name, formatTableSize(field, limit));
    });
}

void StorageSharedMergeTree::checkTableSizeLimits(
    const DataPartsVector & added_parts, const std::optional<String> & replaced_partition_id, const ContextPtr & query_context) const
{
    if (!hasTableSizeLimits() || isSecondaryInDatabase(query_context))
        return;

    SharedMergeTreePartsUpdater::Totals added;
    for (const auto & part : added_parts)
    {
        added.rows += part->rows_count;
        added.bytes += part->getBytesOnDisk();
        added.uncompressed_bytes += part->getBytesUncompressedOnDisk();
    }
    SharedMergeTreePartsUpdater::Totals replaced;
    if (replaced_partition_id)
        replaced = getSizeOfRecords(updater->getSnapshot(NameSet{*replaced_partition_id}));
    const auto size = getSizeOfRecords(updater->getSnapshot());

    forEachTableSizeLimit(*getSettings(), [&](std::string_view name, UInt64 limit, auto field)
    {
        /// So a table that is too large already can get smaller.
        if (added.*field <= replaced.*field)
            return;
        const UInt64 new_size = size.*field - std::min(size.*field, replaced.*field) + added.*field;
        if (new_size > limit)
            throw Exception(ErrorCodes::TABLE_SIZE_LIMIT_EXCEEDED,
                "Table size limit exceeded: with this partition, the table {} would have {}, and the setting `{}` allows {}. The partition was not added",
                getStorageID().getNameForLogs(), formatTableSize(field, new_size), name, formatTableSize(field, limit));
    });
}

void StorageSharedMergeTree::checkTableSizeBelowDropLimit(ContextPtr query_context) const
{
    const auto & setting = query_context->getSettingsRef()[Setting::max_table_size_to_drop];
    const size_t limit = setting.changed ? setting.value : getContext()->getMaxTableSizeToDrop();
    if (!limit)
        return;

    const auto table_id = getStorageID();
    const auto transaction = query_context->getZooKeeperMetadataTransaction();
    const bool is_secondary = transaction && !transaction->isInitialQuery();
    std::optional<size_t> size;
    String reason;
    try
    {
        checkHasReadParts();
        size = getSizeOfRecords(updater->getSnapshot()).bytes;
    }
    catch (...)
    {
        reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        bool is_only_local = false;
        try
        {
            /// The other servers of the shard drop the table too, and they rely on the check of the initiator.
            is_only_local = session->isOnlyLocal(/*on_all_replicas=*/ transaction && !is_secondary);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot find out whether the table has data", LogsLevel::warning);
        }
        if (is_only_local)
            return;
    }
    if (size && *size <= limit)
        return;

    if (is_secondary && isInitiatorInOwnShard(*transaction, table_id.database_name))
        return;

    if (!size && !is_secondary)
        throw Exception(ErrorCodes::TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT,
            "The size of table {} cannot be checked against max_table_size_to_drop ({}) because its parts have not been read yet. "
            "To drop it, set max_table_size_to_drop = 0 for this query. The reason: {}", table_id.getNameForLogs(), limit, reason);

    try
    {
        /// It also looks for the file that allows one big drop.
        getContext()->checkTableCanBeDropped(
            table_id.database_name, table_id.table_name, size.value_or(std::numeric_limits<size_t>::max()), limit);
    }
    catch (const Exception & e)
    {
        if (!is_secondary || e.code() != ErrorCodes::TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT)
            throw;
        LOG_WARNING(log, "Will not drop the data of this table, because {}",
            size ? fmt::format("it has {}", formatReadableSizeWithBinarySuffix(*size)) : "its size is unknown: " + reason);
        /// The database tries the entry again and counts how often it fails with the same text, before it goes on without it. So nothing
        /// in the text can change between two attempts.
        throw Exception(ErrorCodes::TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT,
            "The data of table {} is not dropped in this shard. It is larger than max_table_size_to_drop ({}), or its size is unknown, "
            "see the warning before this error. The server that has started the query belongs to another shard and could not check this. "
            "To drop the data, set max_table_size_to_drop = 0 for the query", table_id.getNameForLogs(), limit);
    }
}

void StorageSharedMergeTree::checkPartitionCanBeDropped(const ASTPtr & partition, ContextPtr query_context)
{
    const auto & setting = query_context->getSettingsRef()[Setting::max_partition_size_to_drop];
    const size_t limit = setting.changed ? setting.value : getContext()->getMaxPartitionSizeToDrop();
    if (!limit)
        return;

    checkHasReadParts();
    const auto * partition_ast = partition->as<ASTPartition>();
    const auto snapshot = partition_ast && partition_ast->all
        ? updater->getSnapshot() : updater->getSnapshot(NameSet{getPartitionIDFromQuery(partition, query_context)});
    const auto table_id = getStorageID();
    getContext()->checkPartitionCanBeDropped(table_id.database_name, table_id.table_name, getSizeOfRecords(snapshot).bytes, limit);
}

void StorageSharedMergeTree::checkPartCanBeDropped(const String & part_name, ContextPtr query_context)
{
    const auto & setting = query_context->getSettingsRef()[Setting::max_partition_size_to_drop];
    const size_t limit = setting.changed ? setting.value : getContext()->getMaxPartitionSizeToDrop();
    if (!limit)
        return;

    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const auto partition_id = info.getOriginalPartitionId();
    auto check_cancelled = [query_status = query_context->getProcessListElementSafe()]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
    };
    checkHasReadParts();
    auto snapshot = updater->getSnapshot({partition_id});
    const auto & parts = info.isPatch() ? snapshot.patches : snapshot.parts;
    auto find_part = [&]
    {
        return std::ranges::find(parts, part_name, [](const auto & state) -> const String & { return state.record->name; });
    };
    auto part = find_part();
    if (part == parts.end())
    {
        /// Another replica can have added it a moment ago.
        snapshot = updater->applyToHead(session->getJoined(), {partition_id}, check_cancelled);
        part = find_part();
    }
    if (part == parts.end())
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "There is no part {} in {}. It can have been merged", part_name, getStorageID().getNameForLogs());
    const auto table_id = getStorageID();
    getContext()->checkPartitionCanBeDropped(table_id.database_name, table_id.table_name, part->record->bytes, limit);
}

void StorageSharedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
        dropPartitions({}, detach, query_context);
    else
        dropPartitions(getPartitionIDFromQuery(partition, query_context), detach, query_context);
}

void StorageSharedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder & table_lock)
{
    /// The other replicas do not have it anyway.
    table_lock.release();
    dropPartitions({}, /*detach=*/ false, query_context);
}

void StorageSharedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPart");
    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    /// It refers to rows by the block numbers of their parts, so nobody could attach it again.
    if (detach && info.isPatch())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot detach the patch part {}. ALTER TABLE ... APPLY PATCHES applies it", part_name);
    const auto partition_id = info.getOriginalPartitionId();
    PartitionStatement statement(*this, query_context);
    statement.run(fmt::format("the {} of the part {}", detach ? "detach" : "drop", part_name), [&](const JoinedPtr & joined)
    {
        if (!beginStatement(joined, query_context, [&] { statement.checkCancelled(); }))
            return true;
        /// Before the parts, so that another statement which is committed in between is noticed.
        const auto views = joined->table->readPartitions(*joined->keeper, joined->epoch, {partition_id});
        std::optional<Int32> mutations_version;
        if (detach)
            mutations_version = joined->table->readMutationsVersion(*joined->keeper);
        const auto snapshot = updater->applyToHead(joined, {partition_id}, [&] { statement.checkCancelled(); });
        const auto & parts = info.isPatch() ? snapshot.patches : snapshot.parts;
        const auto part = std::ranges::find(parts, part_name, [](const auto & state) -> const String & { return state.record->name; });
        if (part == parts.end())
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "There is no part {} in {}. It can have been merged", part_name, getStorageID().getNameForLogs());
        if (detach)
        {
            const auto command = "DETACH PART " + part_name;
            checkHasAcceptedMutations({{partition_id, part->info.getDataVersion()}}, *snapshot.mutations, command);
            checkHasNoPatches(std::span(&*part, 1), snapshot.patches, get_info_of_state, command, getStorageID());
        }

        auto entry = statement.makeEntry(*joined, detach ? "detach" : "drop");
        entry.removed.push_back(*part->record);
        PartitionStatement::NewParts clones;
        if (detach)
        {
            clones.push_back({statement.startClone(joined), nullptr});
            entry.detached.push_back(clones.back().attempt->makeClone(*part->record));
        }
        /// Also for a merged part: the rows of all these blocks are in it, or were removed before. A patch part has no tokens.
        if (!info.isPatch())
            entry.void_ranges.push_back({{info.min_block, info.max_block}, partition_id});
        else
            /// Possible, because it is the only way out if the part cannot be read: every query of the partition needs it.
            LOG_WARNING(log, "The patch part {} is about to be dropped. This undoes a part of the lightweight UPDATE with the block number {}",
                part_name, info.mutation);
        auto attempt = joined->table->createAttempt(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
        return !statement.send(
            *joined, attempt, entry, views, std::move(clones), /*is_last=*/ true, /*keep_refused_parts=*/ false, /*source=*/ nullptr,
            /*metadata_version=*/ {}, mutations_version);
    });
}

VectorWithMemoryTracking<std::shared_ptr<const PartRecord>> StorageSharedMergeTree::getUnusedPatches() const
{
    /// Only live parts count, and never the running jobs: the sources of a job are live until its commit, so they keep the patches that it needs.
    const auto snapshot = updater->getSnapshot();
    MapWithMemoryTracking<String, Int64> lowest_versions;
    for (const auto & part : snapshot.parts)
    {
        const auto version = part.info.getDataVersion();
        auto & lowest = lowest_versions.try_emplace(part.info.getPartitionId(), version).first->second;
        lowest = std::min(lowest, version);
    }

    VectorWithMemoryTracking<std::shared_ptr<const PartRecord>> result;
    for (const auto & patch : snapshot.patches)
        if (const auto it = lowest_versions.find(patch.info.getOriginalPartitionId());
            it == lowest_versions.end() || patch.info.getDataVersion() <= it->second)
            result.push_back(patch.record);
    return result;
}

bool StorageSharedMergeTree::removeUnusedPatches()
{
    bool is_done = true;
    PartitionStatement statement(*this, getContext());
    statement.repeat("the removal of patch parts that all parts have applied", [&](const JoinedPtr & joined)
    {
        /// The position of this replica is enough, and the commit has nothing to check but the patches themselves. The result of a merge or a
        /// mutation has at least the version of its sources. A part that is added with a lower block number has rows that the `UPDATE` has not
        /// seen: it has read only committed parts.
        const auto patches = getUnusedPatches();
        if (patches.empty())
            return true;
        auto entry = statement.makeEntry(*joined, "drop");
        for (const auto & patch : patches | std::views::take(max_parts_of_drop))
            entry.removed.push_back(*patch);
        auto attempt = joined->table->createAttempt(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
        /// Refused if another replica or a `DROP PARTITION` was faster. This one has to apply their entry before it looks again.
        is_done = !statement.send(*joined, attempt, entry, /*views=*/ {}, /*new_parts=*/ {}, /*is_last=*/ true) && patches.size() <= max_parts_of_drop;
        return true;
    });
    return is_done;
}

DetachedPartsInfo StorageSharedMergeTree::getDetachedParts() const
{
    DetachedPartsInfo res;
    for (const auto & [_, record] : updater->getDetachedParts())
    {
        auto & part = res.emplace_back(DetachedPartInfo::parseDetachedPartName(overlay_disk, record->name, format_version));
        part.record.emplace(record->bytes, record->created);
        if (const auto & unconfirmed = record->unconfirmed)
        {
            part.prefix = unconfirmed->status == "open" ? "unconfirmed" : "unconfirmed-" + unconfirmed->status;
            part.record->modification_time = unconfirmed->written;
        }
    }
    return res;
}

StorageSharedMergeTree::DetachedRecords StorageSharedMergeTree::selectDetachedParts(
    const ASTPtr & partition, bool part, bool part_like, const ContextPtr & query_context) const
{
    std::function<bool(const PartRecord &)> is_selected;
    if (part_like)
    {
        auto regexp = std::make_shared<OptimizedRegularExpression>(
            likePatternToRegexp(getPartNameFromAST(partition)), OptimizedRegularExpression::RE_NO_CAPTURE | OptimizedRegularExpression::RE_DOT_NL);
        is_selected = [regexp](const auto & record) { return regexp->match(record.name); };
    }
    else if (part)
        is_selected = [name = getPartNameFromAST(partition)](const auto & record) { return record.name == name; };
    else if (partition->as<ASTPartition &>().all)
        is_selected = [](const auto &) { return true; };
    else
        is_selected = [this, id = getPartitionIDFromQuery(partition, query_context)](const auto & record)
        {
            return MergeTreePartInfo::fromPartName(record.name, format_version).getPartitionId() == id;
        };

    DetachedRecords res;
    for (const auto & [_, record] : updater->getDetachedParts())
        if (is_selected(*record))
            res.push_back(record);
    if (part && !part_like && res.empty())
        throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Detached part \"{}\" not found", getPartNameFromAST(partition));

    std::ranges::sort(res, {}, [this](const auto & record) { return MergeTreePartInfo::fromPartName(record->name, format_version); });
    return res;
}

void StorageSharedMergeTree::dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropDetached");
    PartitionStatement statement(*this, query_context);
    statement.run("the drop of detached parts", [&](const JoinedPtr & joined)
    {
        if (!beginStatement(joined, query_context, [&] { statement.checkCancelled(); }))
            return true;
        updater->waitForHead(joined, [&] { statement.checkCancelled(); });
        auto records = selectDetachedParts(partition, part, part_like, query_context);
        if (records.empty())
            return true;
        const bool is_last = records.size() <= max_parts_of_drop;
        if (!is_last)
            records.resize(max_parts_of_drop);

        /// Without a void range, because the rows were taken out of the table by the `DETACH`.
        auto entry = statement.makeEntry(*joined, "drop");
        for (const auto & record : records)
            entry.removed.push_back(*record);
        auto attempt = joined->table->createAttempt(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
        /// If one of them was attached or dropped in the meantime, the others are looked up again.
        return !statement.send(*joined, attempt, entry, /*views=*/ {}, /*new_parts=*/ {}, is_last) && is_last;
    });
}

/// An `ALTER` without a mutation is no harm: the record keeps the version that the part was written with, as if it had been in the table all the
/// time. But a mutation never reaches a part with a later block number, and it can be forgotten already.
void StorageSharedMergeTree::checkHasMutationsOfAlters(const PartRecord & detached) const
{
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    if (const auto version = metadata_snapshot->getMetadataVersion(); detached.metadata_version > version)
        throw Exception(ErrorCodes::METADATA_MISMATCH,
            "The detached part {} was written with the metadata version {}, but the table has only the version {}, because an ALTER was lost "
            "together with Keeper. Repeat this ALTER exactly as it was, then the part can be attached, without its skip indexes, statistics and "
            "projections",
            detached.name, detached.metadata_version, version);
    if (const auto altered = updater->getMutations()->getAltered(); detached.metadata_version < altered)
        throw Exception(ErrorCodes::METADATA_MISMATCH,
            "The detached part {} has the structure of the metadata version {}, but the ALTER with the version {} has changed all existing parts. "
            "It was not there, so it can only be attached to a table with the structure that it had. "
            "Other parts can get the present structure by OPTIMIZE TABLE ... PARTITION ... FINAL before they are detached",
            detached.name, detached.metadata_version, altered);
}

void StorageSharedMergeTree::checkHasColumnsOfPart(const DataPartPtr & part, const StorageInMemoryMetadata & metadata)
{
    for (const auto & column : part->getColumns())
    {
        const auto in_table = metadata.getColumns().tryGetPhysical(column.name);
        if (in_table && in_table->type->getName() == column.type->getName())
            continue;
        throw Exception(ErrorCodes::METADATA_MISMATCH,
            "The detached part has the column {} with the type {}, but the table {}. The part is from before the table was recovered, and it can "
            "only be attached to a table that has all of its columns with the same types",
            backQuote(column.name), column.type->getName(),
            in_table ? "has the type " + in_table->type->getName() + " for it" : String("does not have it"));
    }
}

void StorageSharedMergeTree::checkIsSorted(
    const DataPartPtr & part, const String & detached_name, const StorageMetadataPtr & metadata_snapshot, const ContextPtr & query_context) const
{
    const auto & key = metadata_snapshot->getSortingKey();
    if (key.column_names.empty())
        return;
    SortDescription description;
    for (size_t i = 0; i < key.column_names.size(); ++i)
        description.emplace_back(key.column_names[i], !key.reverse_flags.empty() && key.reverse_flags[i] ? -1 : 1, 1);

    QueryPipeline pipeline(createMergeTreeSequentialSource(
        MergeTreeSequentialSourceType::Merge,
        *this,
        std::make_shared<StorageSnapshot>(*this, metadata_snapshot),
        RangesInDataPart(part),
        std::make_shared<AlterConversions>(),
        /*merged_part_offsets=*/ nullptr,
        metadata_snapshot->getColumnsRequiredForSortingKey(),
        /*mark_ranges=*/ std::nullopt,
        /*filtered_rows_count=*/ nullptr,
        /*apply_deleted_mask=*/ false,
        /*read_with_direct_io=*/ false,
        /*allow_remote_fs_prefetch=*/ false));
    pipeline.setProcessListElement(query_context->getProcessListElement());
    PullingPipelineExecutor executor(pipeline);

    /// The last row of a block and the first one of the next.
    Block boundary;
    Block block;
    while (executor.pull(block))
    {
        if (!block.rows())
            continue;
        key.expression->execute(block);
        Block keys;
        for (const auto & name : key.column_names)
        {
            const auto & column = block.getByName(name);
            keys.insert({recursiveRemoveSparse(column.column->convertToFullColumnIfConst()), column.type, name});
        }

        const bool has_previous = boundary.columns();
        auto columns = has_previous ? boundary.mutateColumns() : keys.cloneEmptyColumns();
        for (size_t i = 0; i < columns.size(); ++i)
            columns[i]->insertFrom(*keys.getByPosition(i).column, 0);
        boundary = keys.cloneWithColumns(std::move(columns));
        if (!isAlreadySorted(boundary, description) || !isAlreadySorted(keys, description))
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "The detached part {} was written after an ALTER that was lost together with Keeper, and it is not sorted by the present ORDER BY ({}). "
                "Its rows are still in the detached part. ALTER TABLE ... MODIFY ORDER BY without the new columns makes it possible to attach it",
                detached_name, fmt::join(key.column_names, ", "));
        boundary = keys.cloneEmpty();
        columns = boundary.mutateColumns();
        for (size_t i = 0; i < columns.size(); ++i)
            columns[i]->insertFrom(*keys.getByPosition(i).column, keys.rows() - 1);
        boundary.setColumns(std::move(columns));
    }
}

struct StorageSharedMergeTree::CopiedPart
{
    PartitionStatement::NewPart new_part;
    PartRecord record;
    String source_key = {};
};

bool StorageSharedMergeTree::tryAttachPart(
    const JoinedPtr & joined, const String & detached_uid, String & new_name, PartitionStatement & statement, const ContextPtr & query_context)
{
    new_name.clear();
    updater->waitForHead(joined, [&] { statement.checkCancelled(); });
    const auto detached_record = updater->tryGetDetachedPart(detached_uid);
    if (!detached_record)
        return true;
    const auto & detached = *detached_record;
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    const auto metadata_version = metadata_snapshot->getMetadataVersion();
    checkHasMutationsOfAlters(detached);
    if (detached.rows)
        checkTableSizeLimits(query_context);

    PartitionStatement::NewParts new_parts;
    auto & [attempt, part] = new_parts.emplace_back(statement.startClone(joined), nullptr);
    /// Before the block number, because merges have to wait for that one.
    auto manifest = detached.manifest ? readManifest(detached) : Manifest{};

    auto info = MergeTreePartInfo::fromPartName(detached.name, format_version);
    auto attach = joined->table->allocateAttach(
        std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, info.getPartitionId());
    /// The level stays, because the part was merged by the rules of this table.
    info.min_block = info.max_block = attach->blockNumber();
    info.mutation = 0;
    new_name = info.getPartNameAndCheckFormat(format_version);

    auto entry = statement.makeEntry(*joined, "attach", attempt->uid());
    entry.removed.push_back(detached);
    entry.added.push_back({attempt->makeAttached(detached, new_name, std::move(manifest)), {}});
    /// A damaged part is refused here. In the table it would make queries fail.
    part = openPart(entry.added.front().part, /*small_files=*/ {});
    SharedMergeTreeKeeper::TokenView tokens;
    if (detached.unconfirmed)
    {
        checkHasColumnsOfPart(part, *metadata_snapshot);
        tokens = statement.addTokens(*joined, detached, *part, entry);
        if (detached.unconfirmed->recovered_version)
        {
            checkIsSorted(part, detached.name, metadata_snapshot, query_context);
            /// Somebody has repeated the lost `ALTER`, but it can be another one: an index with the same name and another expression, for
            /// example. Nothing in the part shows it, and queries would skip rows that are there.
            NameSet names;
            for (const auto & [name, _] : part->checksums.files)
                names.insert(name);
            if (!SharedMergeTree::getCalculatedFiles(names).empty())
            {
                auto copy = copyPart(joined, part, info, detached.metadata_version, /*keep_calculated_files=*/ false, max_copy_threads, statement,
                    query_context);
                statement.discard(new_parts);
                const auto & uid = copy.new_part.attempt->uid();
                setBlockNumber(*copy.new_part.part, attach->blockNumber());
                moveToFinalDirectory(*copy.new_part.part, uid);
                copy.record.name = new_name;
                entry.id = uid;
                entry.added.front().part = std::move(copy.record);
                new_parts.push_back(std::move(copy.new_part));
                LOG_WARNING(log, "Attaching the part {} as {} without its skip indexes, statistics and projections, because it was written after an "
                    "ALTER that was lost together with Keeper, and they can have other expressions than those of the table. A merge builds the "
                    "indexes and statistics again.{}", detached.name, new_name, metadata_snapshot->hasProjections()
                        ? " But the part is only merged with others after ALTER TABLE ... MATERIALIZE PROJECTION" : "");
            }
        }
    }
    FailPointInjection::pauseFailPoint(FailPoints::smt_attach_pause_before_commit);
    /// Refused if another statement has taken the detached part, if a drop of the partition has taken the block number away, after an
    /// `ALTER`, or if an insert has created one of the tokens.
    return !statement.send(*joined, attach, entry, /*views=*/ {}, std::move(new_parts), /*is_last=*/ true, /*keep_refused_parts=*/ false,
        /*source=*/ nullptr, metadata_version, /*mutations_version=*/ {}, &tokens);
}

/// Nobody knows whether the client has got an answer to such an insert, or has repeated it since. So a person has to decide about each one.
void StorageSharedMergeTree::leaveOutUnconfirmedParts(DetachedRecords & records) const
{
    Strings names;
    std::erase_if(records, [&](const auto & record)
    {
        if (!record->unconfirmed)
            return false;
        names.push_back(record->name);
        return true;
    });
    if (names.empty())
        return;
    if (records.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "All {} selected detached parts are inserts that nobody knows to be confirmed, from the time before the table was recovered. "
            "They can only be attached one by one, with ATTACH PART. The first one is {}", names.size(), names.front());
    LOG_WARNING(log, "Leaving out {} detached parts, because nobody knows whether these inserts were confirmed. They can only be attached one by "
        "one, with ATTACH PART. The first one is {}", names.size(), names.front());
}

PartitionCommandsResultInfo StorageSharedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr &, ContextPtr query_context)
{
    if (!command.from_path.empty())
        throwNotImplemented("ATTACH PART ... FROM a directory");

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::attachPartition");
    DetachedRecords records;
    bool is_contained = false;
    PartitionStatement search(*this, query_context);
    search.repeat("the search for detached parts", [&](const JoinedPtr & joined)
    {
        is_contained = !beginStatement(joined, query_context, [&] { search.checkCancelled(); });
        if (is_contained)
            return true;
        updater->waitForHead(joined, [&] { search.checkCancelled(); });
        records = selectDetachedParts(command.partition, command.part, /*part_like=*/ false, query_context);
        if (!command.part)
            leaveOutUnconfirmedParts(records);
        /// Before the first one is attached.
        for (const auto & record : records)
            checkHasMutationsOfAlters(*record);
        return true;
    });
    if (is_contained)
        return {};
    /// An earlier statement can have attached them without being confirmed, as in `run`.
    if (records.empty())
        waitForRecovery(updater->getPosition());

    /// One commit for each part, as in the other engines of the family.
    PartitionCommandsResultInfo results;
    for (const auto & record : records)
    {
        String new_name;
        PartitionStatement statement(*this, query_context);
        statement.setDatabaseTransaction(query_context, /*finishes_entry=*/ record == records.back());
        try
        {
            statement.run(fmt::format("the attach of the part {}", record->name),
                [&](const JoinedPtr & joined) { return tryAttachPart(joined, record->uid, new_name, statement, query_context); });
        }
        catch (Exception & e)
        {
            if (!results.empty())
                e.addMessage("{} of {} parts were attached before", results.size(), records.size());
            throw;
        }
        if (!new_name.empty())
            results.push_back({
                .command_type = "ATTACH_PART",
                .partition_id = MergeTreePartInfo::fromPartName(new_name, format_version).getPartitionId(),
                .part_name = new_name,
                .old_part_name = record->name});
        else if (command.part)
            throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Another statement has attached or dropped the detached part {}", record->name);
    }
    return results;
}

void StorageSharedMergeTree::checkHasSameTypes(
    const NamesAndTypesList & columns, const NamesAndTypesList & source_columns, const String & source_name, const String & command)
{
    MapWithMemoryTracking<std::string_view, const IDataType *> source_types;
    for (const auto & column : source_columns)
        source_types.emplace(column.name, column.type.get());
    for (const auto & column : columns)
    {
        const auto it = source_types.find(column.name);
        if (it == source_types.end() || it->second->getName() == column.type->getName())
            continue;
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot execute {}, because the column {} has the type {} here and {} in {}. The stored values are the same, but keys, indexes, "
            "projections, TTLs and defaults can calculate something else from them, for example the hour in another time zone. Give both the same "
            "type, or use INSERT ... SELECT",
            command, backQuote(column.name), column.type->getName(), it->second->getName(), source_name);
    }
}

void StorageSharedMergeTree::checkHasSameTTL(
    const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata, const String & command)
{
    const auto get_definitions = [](const StorageInMemoryMetadata & table)
    {
        MapWithMemoryTracking<String, String> res;
        if (const auto & ast = table.getTableTTLs().definition_ast)
            res.emplace("the table", ast->formatIgnoringRedundantParentheses());
        for (const auto & column : table.getColumns())
            if (column.ttl)
                res.emplace("the column " + backQuote(column.name), column.ttl->formatIgnoringRedundantParentheses());
        return res;
    };
    auto expected = get_definitions(metadata);
    auto found = get_definitions(source_metadata);
    for (const auto & definitions : {expected, found})
        for (const auto & [owner, _] : definitions)
            if (expected[owner] != found[owner])
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot execute {}, because {} has the TTL '{}' here and '{}' in {}. A copied part keeps the times at which its rows expire, so "
                    "this table would delete them by the TTL of the other one. Give both the same TTL, or use INSERT ... SELECT",
                    command, owner, expected[owner], found[owner], source.getStorageID().getNameForLogs());
}

void StorageSharedMergeTree::checkHasSameDerivedData(
    const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata, const String & command)
{
    /// What the files of the parts contain, by the name of the index or projection.
    const auto get_contents = [](const StorageInMemoryMetadata & table)
    {
        MapWithMemoryTracking<String, String> res;
        for (const auto & index : table.getSecondaryIndices())
        {
            auto & content = res["index " + backQuote(index.name)];
            content = index.expression_list_ast->formatIgnoringRedundantParentheses();
            for (const auto & type : index.data_types)
                content += " " + type->getName();
        }
        for (const auto & projection : table.getProjections())
        {
            /// The tables can declare their columns in another order, and `SELECT *` follows it.
            auto columns = projection.sample_block.getNamesAndTypesList();
            columns.sort();
            res["projection " + backQuote(projection.name)] = columns.toString();
        }
        return res;
    };
    const auto expected = get_contents(metadata);
    for (const auto & [name, content] : get_contents(source_metadata))
        if (const auto it = expected.find(name); it != expected.end() && it->second != content)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot execute {}, because the {} contains '{}' here and '{}' in {}, and it is copied with the parts. The tables define an ALIAS "
                "column differently. Give both the same definition, drop the {}, or use INSERT ... SELECT",
                command, name, it->second, content, source.getStorageID().getNameForLogs(), name);
}

void StorageSharedMergeTree::checkHasSameDefaults(
    const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata,
    const DataPartsVector & parts, const String & command)
{
    /// Such a column is stored nowhere, so the comparison of the structures leaves it out.
    const auto is_computed = [](const ColumnDescription & column)
    {
        return column.default_desc.kind == ColumnDefaultKind::Alias || column.default_desc.kind == ColumnDefaultKind::Ephemeral;
    };
    const auto get_default = [&](const StorageInMemoryMetadata & table, const String & name) -> String
    {
        const auto * column = table.getColumns().tryGet(name);
        if (!column)
            return {};
        String res;
        if (is_computed(*column))
            res = column->type->getName() + " ";
        else if (!column->default_desc.expression)
            return {};
        res += toString(column->default_desc.kind);
        if (column->default_desc.expression)
            res += " " + column->default_desc.expression->formatIgnoringRedundantParentheses();
        return res;
    };
    SetWithMemoryTracking<String> different;
    /// The default of any other column can contain it.
    std::optional<String> different_base;
    for (const auto & column : metadata.getColumns())
        if (get_default(metadata, column.name) != get_default(source_metadata, column.name))
        {
            different.insert(column.name);
            if (is_computed(column))
                different_base = column.name;
        }
    if (different.empty())
        return;

    for (const auto & part : parts)
        for (const auto & column : metadata.getColumns().getAllPhysical())
            if (!part->tryGetColumn(column.name) && (different_base || different.contains(column.name)))
            {
                const auto & name = different.contains(column.name) ? column.name : *different_base;
                const auto column_name = backQuote(column.name);
                /// Both write the values of the source into its parts. `MATERIALIZE COLUMN` needs a default.
                const auto * source_column = source_metadata.getColumns().tryGet(column.name);
                const auto way_out = source_column && source_column->default_desc.expression
                    ? fmt::format("MATERIALIZE COLUMN {}", column_name)
                    : fmt::format("UPDATE {} = {} WHERE 1", column_name, column_name);
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot execute {}, because the part {} is older than the column {}, so the default of the table is calculated for it while "
                    "reading. The definitions of {} are different: '{}' here and '{}' in {}. Run ALTER TABLE ... {} there first",
                    command, part->name, column_name, backQuote(name), get_default(metadata, name), get_default(source_metadata, name),
                    source.getStorageID().getNameForLogs(), way_out);
            }
}

StorageMetadataHandle StorageSharedMergeTree::getNewestMetadata(const CheckCancelled & check_cancelled) const
{
    /// Without a session, the statement fails later, or waits for one.
    if (const auto joined = session->tryGetJoined())
        updater->waitForHead(joined, check_cancelled);
    return getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
}

void StorageSharedMergeTree::checkCanBeCopied(const DataPartsVector & parts, Int32 metadata_version, const String & command) const
{
    /// After the parts were taken. So if an `ALTER` comes now, this refuses too much, but never too little.
    const auto altered = updater->getMutations()->getAltered();
    for (const auto & part : parts)
    {
        if (part->getMetadataVersion() > metadata_version)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "Cannot execute {}, because the structure of {} was changed by an ALTER since the statement has compared the two tables. Repeat the statement",
                command, getStorageID().getNameForLogs());
        if (part->getMetadataVersion() < altered)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "Cannot execute {}, because the part {} of {} does not have the structure of the last ALTER yet, and no mutation would change its copy. "
                "Wait until the mutation is done, see system.mutations. If it was killed, run OPTIMIZE TABLE ... PARTITION ... FINAL",
                command, part->name, getStorageID().getNameForLogs());
    }
}

void StorageSharedMergeTree::checkHasAcceptedMutations(
    const MapWithMemoryTracking<String, Int64> & lowest_versions, const SharedMergeTreeMutations & mutations, const String & command) const
{
    if (mutations.empty())
        return;
    AcceptedMutations accepted;
    {
        std::lock_guard lock(mutation_statuses_mutex);
        for (const auto & [id, entry] : mutations.getEntries())
        {
            if (entry->isAlterMutation() || std::ranges::all_of(entry->commands, isOptionalForPart))
                continue;
            const auto status = mutation_statuses.find(id);
            accepted.push_back({
                id, entry->block_numbers, std::ranges::find_if_not(entry->commands, isOptionalForPart)->ast_text,
                status == mutation_statuses.end() ? "" : status->second.latest_fail_reason});
        }
    }
    checkHasMutations(lowest_versions, accepted, getStorageID(), command);
}

struct StorageSharedMergeTree::PartToCopy
{
    DataPartPtr part;
    /// Tells apart all parts that the source has during the statement.
    String key;
};

void StorageSharedMergeTree::checkCanCopy(const DataPartsVector & parts, const String & command) const
{
    for (const auto & part : parts)
        if (!canReplacePartition(part))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot execute {}, because the part {} has another granularity than the table", command, part->name);
}

StorageSharedMergeTree::CopiedPart StorageSharedMergeTree::copyPart(
    const JoinedPtr & joined, const DataPartPtr & source, const MergeTreePartInfo & info, Int32 metadata_version,
    bool keep_calculated_files, size_t max_threads, const PartitionStatement & statement, const ContextPtr & query_context)
{
    const auto directory = "tmp_replace_from_" + getRandomASCIIString(32);
    CopiedPart result;
    auto & [attempt, part] = result.new_part;
    attempt = startPart(joined, 'c', directory);

    auto invalidated_columns = IMergeTreeDataPart::getSystemColumnsToInvalidate(source->info);
    invalidated_columns.insert(source->invalidated_system_columns.begin(), source->invalidated_system_columns.end());
    MutableDataPartStoragePtr storage;
    if (keep_calculated_files)
    {
        IDataPartStorage::ClonePartParams params;
        /// Otherwise the archive of a packed part would be written again, and all of its data would go through this server. The version in
        /// the record is the one that counts. For the same reason `copy_instead_of_hardlink` is not set. Nothing is ever linked here.
        params.keep_metadata_version = true;
        params.invalidated_columns_to_write = std::move(invalidated_columns);
        storage = source->getDataPartStorage().freezeRemote(
            relative_data_path, directory, overlay_disk, query_context->getReadSettings(), query_context->getWriteSettings(),
            /*save_metadata_callback=*/ {}, params);
    }
    else
    {
        const SharedMergeTree::CopyPartSettings copy_settings
        {
            .read_settings = query_context->getReadSettings(),
            .write_settings = query_context->getWriteSettings(),
            .temporary_data = query_context->getTempDataOnDisk(),
            .max_bytes_to_buffer_for_packed_part = (*getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part],
            .max_threads = max_threads,
            .check_cancelled = [&] { statement.checkCancelled(); },
        };
        storage = SharedMergeTree::copyPartWithoutCalculatedFiles(
            dynamic_cast<const DataPartStorageOnDiskBase &>(source->getDataPartStorage()), source->checksums, overlay_disk, relative_data_path,
            directory, invalidated_columns, copy_settings);
    }

    part = MergeTreeDataPartBuilder(*this, info.getPartNameAndCheckFormat(format_version), storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);
    part->setMetadataVersion(metadata_version);
    /// Empty if the source has another engine. Then nobody knows by which TTL its bounds were calculated, and a merge calculates them again.
    part->setTTLHashes(source->getTTLHashes());
    part->modification_time = time(nullptr);
    part->version->loadAndUpdateMetadata();
    result.record = attempt->makeRecord(*part, /*source=*/ nullptr, /*min_metadata_version=*/ 0, /*is_copy=*/ true);
    return result;
}

bool StorageSharedMergeTree::copyParts(
    const JoinedPtr & joined, const PartsToCopy & parts, const MergeTreeData & source, const StorageMetadataPtr & metadata_snapshot,
    bool keep_calculated_files, CopiedParts & copies, const PartitionStatement & statement, const ContextPtr & query_context)
{
    PartsToCopy missing;
    for (const auto & part : parts)
        if (!std::ranges::contains(copies, part.key, &CopiedPart::source_key))
            missing.push_back(part);

    if (!missing.empty())
    {
        /// Before the first copy, so that none of them can get lost.
        copies.reserve(copies.size() + missing.size());
        const size_t num_threads = std::clamp<size_t>(query_context->getSettingsRef()[Setting::max_threads], 1, std::min(max_copy_threads, missing.size()));
        const size_t num_threads_per_part = max_copy_threads / num_threads;
        const auto metadata_version = metadata_snapshot->getMetadataVersion();
        std::mutex mutex;
        std::condition_variable copy_finished;
        size_t bytes_in_memory = 0;
        std::atomic_bool has_failed = false;
        ThreadPool pool(
            CurrentMetrics::IDiskCopierThreads, CurrentMetrics::IDiskCopierThreadsActive, CurrentMetrics::IDiskCopierThreadsScheduled, num_threads);
        /// The last of all variables that the jobs use, because it waits for them.
        ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::ASYNC_COPY);
        for (const auto & part : missing)
        {
            const bool is_in_memory = !keep_calculated_files && part.part->getDataPartStorage().getType() == MergeTreeDataPartStorageType::Packed;
            const size_t bytes = is_in_memory ? part.part->getBytesOnDisk() : 0;
            if (bytes)
            {
                std::unique_lock lock(mutex);
                copy_finished.wait(lock, [&] { return !bytes_in_memory || bytes_in_memory + bytes <= max_bytes_of_copies_in_memory; });
                bytes_in_memory += bytes;
            }
            runner.enqueueAndKeepTrack(
                [this, &joined, &source, &copies, &statement, &query_context, &mutex, &copy_finished, &bytes_in_memory, &has_failed,
                 metadata_version, keep_calculated_files, num_threads_per_part, part, bytes]
            {
                SCOPE_EXIT({
                    std::lock_guard lock(mutex);
                    bytes_in_memory -= bytes;
                    copy_finished.notify_all();
                });
                /// The copies can take hours, so nobody waits for the others after an error.
                if (has_failed)
                    return;
                try
                {
                    statement.checkCancelled();
                    /// The block number is only a placeholder. If both tables merge in different ways, the part counts as not merged yet.
                    const MergeTreePartInfo info(part.part->info.getPartitionId(), 0, 0, getLevelForAdoptedPart(source, part.part->info.level));
                    auto copy = copyPart(joined, part.part, info, metadata_version, keep_calculated_files, num_threads_per_part, statement, query_context);
                    copy.source_key = part.key;
                    std::lock_guard lock(mutex);
                    copies.push_back(std::move(copy));
                }
                catch (...)
                {
                    has_failed = true;
                    throw;
                }
            });
        }
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    /// The new block numbers have to be in the order of the old ones, because some engines keep the last row with a key.
    for (size_t i = 0; i < parts.size(); ++i)
        std::swap(copies[i], *std::ranges::find(copies, parts[i].key, &CopiedPart::source_key));
    return !missing.empty();
}

void StorageSharedMergeTree::PartitionStatement::addCopies(const SharedMergeTreeKeeper::Commit & commit, CopiedParts & copies, LogEntry & entry) const
{
    for (size_t i = 0; i < copies.size(); ++i)
    {
        auto & [new_part, record, _] = copies[i];
        auto & part = *new_part.part;
        storage.setBlockNumber(part, commit.blockNumbers()[i]);
        storage.moveToFinalDirectory(part, new_part.attempt->uid());
        record.name = part.name;
        /// Without its small files. The entry can have a thousand parts, and every replica reads all of it.
        entry.added.push_back({record, {}});
    }
}

void StorageSharedMergeTree::PartitionStatement::discardCopies(CopiedParts & copies, size_t first)
{
    NewParts new_parts;
    new_parts.reserve(copies.size() - first);
    for (size_t i = first; i < copies.size(); ++i)
        new_parts.push_back(std::move(copies[i].new_part));
    copies.resize(first);
    discard(new_parts);
}

void StorageSharedMergeTree::PartitionStatement::takeBack(CopiedParts & copies)
{
    for (size_t i = 0; i < absent_parts.size(); ++i)
        copies[i].new_part = std::move(absent_parts[i]);
    absent_parts.clear();
}

std::optional<Refused> StorageSharedMergeTree::PartitionStatement::sendCopies(
    const SharedMergeTreeSession::Joined & joined, std::unique_ptr<SharedMergeTreeKeeper::Commit> & commit, const LogEntry & entry,
    const SharedMergeTreeKeeper::PartitionViews & views, CopiedParts & copies, Source * source)
{
    NewParts new_parts;
    /// If this throws, each copy still has its attempt.
    new_parts.reserve(copies.size());
    for (auto & copy : copies)
        new_parts.push_back(std::move(copy.new_part));
    SCOPE_EXIT({
        /// Empty if they were sent, and nobody knows yet what has become of them.
        for (size_t i = 0; i < new_parts.size(); ++i)
            copies[i].new_part = std::move(new_parts[i]);
        /// A RESTORE needs the records, see `takeBack`.
        if (new_parts.empty() && !is_restore)
            copies.clear();
    });
    return send(joined, commit, entry, views, std::move(new_parts), /*is_last=*/ true, /*keep_refused_parts=*/ true, source);
}

bool StorageSharedMergeTree::tryReplacePartition(
    const JoinedPtr & joined, const String & partition_id, bool replace, CopiedParts & copies, PartitionStatement & statement)
{
    const auto client = std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper);
    const auto & table = *joined->table;

    /// As for `DROP PARTITION`: before the block numbers, so that another statement which is committed in between is noticed.
    SharedMergeTreeKeeper::PartitionViews views;
    if (replace)
    {
        /// Also a partition that was never used needs the number of a drop. Without it, two statements at the same time do not notice
        /// each other, and the rows of both stay.
        table.createPartition(joined->keeper, joined->epoch, partition_id);
        views = table.readPartitions(*joined->keeper, joined->epoch, {partition_id});
    }
    FailPointInjection::pauseFailPoint(FailPoints::smt_replace_partition_pause_before_block_numbers);
    const auto view = views.find(partition_id);
    auto entry = statement.makeEntry(*joined, "replace");
    const auto fence = SharedMergeTree::AttemptID::parse(entry.id);
    Strings partitions;
    partitions.reserve(copies.size());
    for (const auto & copy : copies)
        partitions.push_back(copy.new_part.part->info.getPartitionId());
    auto commit = replace
        ? table.allocateReplace(client, joined->epoch, fence, partition_id, view == views.end() ? nullptr : &view->second, copies.size())
        : table.allocateAdditions(client, joined->epoch, fence, partitions);
    if (commit->blockNumber())
    {
        table.removeEarlierFences(*commit, view->second, [&] { statement.checkCancelled(); });
        entry.void_ranges.push_back({{0, commit->blockNumber() - 1}, partition_id});
    }

    statement.addCopies(*commit, copies, entry);

    while (true)
    {
        statement.checkCancelled();
        entry.removed.clear();
        if (commit->blockNumber())
        {
            /// From now on only merges change the parts below the block number, so this list is complete.
            const auto snapshot = updater->applyToHead(joined, {partition_id}, [&] { statement.checkCancelled(); });
            for (const auto & part : snapshot.parts)
                if (part.info.max_block < commit->blockNumber())
                    entry.removed.push_back(*part.record);
            /// As for `DROP PARTITION`.
            for (const auto & patch : snapshot.patches)
                if (patch.info.getDataVersion() < commit->blockNumber())
                    entry.removed.push_back(*patch.record);
            if (entry.removed.size() > max_parts_of_drop)
                throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                    "Cannot replace the {} parts of the partition {} in one transaction, the limit is {}. Wait until they are merged",
                    entry.removed.size(), partition_id, max_parts_of_drop);
        }
        FailPointInjection::pauseFailPoint(FailPoints::smt_replace_partition_pause_before_commit);

        const auto refused = statement.sendCopies(*joined, commit, entry, views, copies);
        if (!refused)
            return true;
        /// After a merge, the list has to be read again. Everything else needs new block numbers.
        if (refused->reason != Refused::Reason::MissingInput)
            return false;
    }
}

void StorageSharedMergeTree::replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::replacePartitionFrom");
    const auto & query_settings = query_context->getSettingsRef();
    const auto lock = lockForShare(query_context->getCurrentQueryId(), query_settings[Setting::lock_acquire_timeout]);
    const auto source_lock = source_table->lockForShare(query_context->getCurrentQueryId(), query_settings[Setting::lock_acquire_timeout]);
    const bool is_all = partition->as<ASTPartition &>().all;
    if (is_all && replace)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "REPLACE PARTITION ALL FROM is not supported. Replace each partition by itself");

    if (is_all)
        SharedMergeTreeDatabaseEntry::checkIsNotOnCluster(query_context, "ATTACH PARTITION ALL FROM");

    const auto shared_source = castStorage<StorageSharedMergeTree>(source_table, DeferredTable::Load);
    const bool is_same_engine = shared_source != nullptr;
    const PartitionStatement search(*this, query_context);
    const auto check_cancelled = [&] { search.checkCancelled(); };
    if (!beginStatement(session->getJoined(), query_context, check_cancelled))
        return;
    const auto metadata_snapshot = getNewestMetadata(check_cancelled);
    const auto source_metadata_snapshot = shared_source
        ? shared_source->getNewestMetadata(check_cancelled) : source_table->getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    auto & source = checkStructureAndGetMergeTreeData(
        source_table, source_metadata_snapshot, metadata_snapshot, /*allow_different_partition_key=*/ false);
    std::optional<String> only_partition_id;
    if (!is_all)
        only_partition_id = getPartitionIDFromQuery(partition, query_context);
    const auto get_command = [&](const String & id) { return fmt::format("{} PARTITION {} FROM", replace ? "REPLACE" : "ATTACH", id); };
    /// These count for all partitions.
    const auto command = get_command(only_partition_id.value_or("ALL"));
    checkHasSameTypes(metadata_snapshot->getColumns().getAllPhysical(), source_metadata_snapshot->getColumns().getAllPhysical(),
        source.getStorageID().getNameForLogs(), command);
    checkHasSameTTL(*metadata_snapshot, source, *source_metadata_snapshot, command);
    if (shared_source)
        checkHasSameDerivedData(*metadata_snapshot, source, *source_metadata_snapshot, command);

    /// All of them are taken and checked before the first commit. An insert into the source after that changes nothing.
    MapWithMemoryTracking<String, DataPartsVector> partitions;
    if (only_partition_id)
        partitions[*only_partition_id];
    if (shared_source)
    {
        /// All parts that were acknowledged on any replica. As long as they are held here, nobody deletes their objects.
        const auto source_joined = shared_source->session->tryGetJoined();
        if (!source_joined)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} is in readonly mode at the moment", source.getStorageID().getNameForLogs());
        shared_source->updater->waitForHead(source_joined, check_cancelled);
        FailPointInjection::pauseFailPoint(FailPoints::smt_replace_partition_pause_before_parts);
        /// Both from one state, which has everything that was accepted before the statement began, also on other servers. With a newer state of the
        /// parts, some of them could have a mutation that is not in the list. A mutation that comes later counts as executed after the statement,
        /// even if the copy takes hours.
        SharedMergeTreeMutationsPtr source_mutations;
        MapWithMemoryTracking<String, DataPartsVector> patches;
        for (const auto & part : shared_source->updater->getOpenedParts(check_cancelled, only_partition_id, &source_mutations))
            (part->info.isPatch() ? patches : partitions)[part->info.getOriginalPartitionId()].push_back(part);
        shared_source->updater->checkReadable();
        for (const auto & [partition_id, parts] : partitions)
        {
            shared_source->checkHasAcceptedMutations(getLowestVersions(parts, get_info_of_part), *source_mutations, get_command(partition_id));
            checkHasNoPatches(parts, patches[partition_id], get_info_of_part, get_command(partition_id), source.getStorageID());
            shared_source->checkCanBeCopied(parts, source_metadata_snapshot->getMetadataVersion(), get_command(partition_id));
        }
    }
    else
    {
        if (is_all)
            for (const auto & partition_id : source.getAllPartitionIds())
                if (!isPatchPartitionId(partition_id))
                    partitions[partition_id];
        /// As above, but only what this server knows: a replica of `ReplicatedMergeTree` can lag behind with its mutations as with its inserts.
        const auto mutations_before = getAcceptedMutations(source, /*with_done=*/ false);
        FailPointInjection::pauseFailPoint(FailPoints::smt_replace_partition_pause_before_parts);
        {
            const auto parts_lock = source.lockParts();
            for (auto & [partition_id, parts] : partitions)
            {
                parts = source.getVisibleDataPartsVectorInPartition(query_context, partition_id, parts_lock);
                source.assertNoPatchesForParts(parts, source.getPatchPartsVectorForPartition(partition_id, parts_lock), get_command(partition_id));
            }
        }
        /// Again, because one that was accepted since can have reached only some of the parts.
        const auto mutations_after = getAcceptedMutations(source, /*with_done=*/ true);
        for (const auto & [partition_id, parts] : partitions)
            for (const auto * mutations : {&mutations_before, &mutations_after})
                checkHasMutations(getLowestVersions(parts, get_info_of_part), *mutations, source.getStorageID(), get_command(partition_id));
    }
    for (const auto & [partition_id, parts] : partitions)
    {
        source.assertNoUnappliedMetadataMutationsForParts(parts, source_metadata_snapshot, get_command(partition_id));
        checkHasSameDefaults(*metadata_snapshot, source, *source_metadata_snapshot, parts, get_command(partition_id));
        checkCanCopy(parts, get_command(partition_id));
        if (parts.size() > max_parts_of_replace)
            throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                "Cannot add the {} parts of the partition {} in one transaction, the limit is {}. Merge the parts of {} first",
                parts.size(), partition_id, max_parts_of_replace, source.getStorageID().getNameForLogs());
    }

    Strings attached;
    for (const auto & [partition_id, parts] : partitions)
    {
        if (parts.empty())
        {
            if (!replace)
                continue;
            if (!query_settings[Setting::allow_replace_partition_from_empty_source])
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The table {} has no parts in the partition {}, so {} would only drop the partition. Use `DROP PARTITION` for that, or the "
                    "setting `allow_replace_partition_from_empty_source`",
                    source.getStorageID().getNameForLogs(), partition_id, get_command(partition_id));
        }

        /// They do not change any more, and no table has two parts with the same name at a time.
        PartsToCopy parts_to_copy;
        for (const auto & part : parts)
            parts_to_copy.push_back({part, part->name});

        PartitionStatement statement(*this, query_context);
        CopiedParts copies;
        SCOPE_EXIT_MEMORY_SAFE({ statement.discardCopies(copies); });
        try
        {
            statement.run(get_command(partition_id), [&](const JoinedPtr & joined)
            {
                /// A part can only be committed under the epoch that has written it.
                if (!copies.empty() && copies.front().new_part.attempt->getJoined().epoch.epoch != joined->epoch.epoch)
                    statement.discardCopies(copies);
                checkTableSizeLimits(parts, replace ? std::optional(partition_id) : std::nullopt, query_context);
                copyParts(joined, parts_to_copy, source, metadata_snapshot, /*keep_calculated_files=*/ is_same_engine, copies, statement, query_context);
                return tryReplacePartition(joined, partition_id, replace, copies, statement);
            },
            replace ? "The statement can be repeated" : fmt::format(
                "If it was, the rows are in the partition {} already, and to repeat the statement would add them again. On the server "
                "that ran the statement, wait until `unresolved_attempts` in `system.shared_merge_tree_epochs` is 0, and look at the partition "
                "first", partition_id));
        }
        catch (Exception & e)
        {
            /// Something can fail after the commit.
            if (statement.hasCommitted())
                attached.push_back(partition_id);
            /// Whoever repeats the whole statement would have their rows twice.
            if (!replace && !attached.empty())
                e.addMessage("These partitions were attached before the error, do not attach them again: {}", fmt::join(attached, ", "));
            throw;
        }
        attached.push_back(partition_id);
    }
    if (attached.empty())
        SharedMergeTreeDatabaseEntry::markWithoutCommit(query_context->getOnClusterEntry(), *session);

    if (!is_same_engine && !attached.empty() && metadata_snapshot->hasProjections())
        LOG_WARNING(log, "The parts of the partitions {} were copied from another engine without their projections, so they are not merged "
            "with new parts until the projections are built. For that, set `materialize_projections_on_merge` = 1 and run "
            "OPTIMIZE TABLE {} PARTITION ID '{}' FINAL{} before the next insert",
            fmt::join(attached, ", "), getStorageID().getFullTableName(), attached.front(), attached.size() > 1 ? " for each of them" : "");
}

bool StorageSharedMergeTree::tryMovePartition(
    const JoinedPtr & joined, StorageSharedMergeTree & source, const JoinedPtr & source_joined, const String & partition_id,
    const StorageMetadataPtr & metadata_snapshot, const StorageMetadataPtr & source_metadata_snapshot, const String & command,
    CopiedParts & copies, PartitionStatement & statement, const ContextPtr & query_context)
{
    const auto client = std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper);
    const auto & table = *joined->table;
    const auto & source_table = *source_joined->table;
    const auto check_cancelled = [&] { statement.checkCancelled(); };
    const PartitionStatement source_statement(source, query_context);

    /// The parts below this block number, opened, in the order of their blocks. As long as they are held, nobody deletes their objects.
    /// Throws if one of them does not have an accepted mutation yet.
    auto get_parts = [&](Int64 end)
    {
        while (true)
        {
            check_cancelled();
            const auto opened = source.updater->getOpenedParts(check_cancelled, partition_id);
            auto snapshot = source.updater->applyToHead(source_joined, {partition_id}, check_cancelled);
            auto & parts = snapshot.parts;
            source.updater->checkReadable();
            std::erase_if(parts, [&](const auto & part) { return part.info.max_block >= end; });
            if (parts.size() > max_parts_of_replace)
                throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                    "Cannot move {} parts in one transaction, the limit is {}. Wait until they are merged", parts.size(), max_parts_of_replace);
            std::ranges::sort(parts, {}, [](const auto & part) { return part.info.min_block; });
            if (std::ranges::all_of(parts, [](const auto & part) { return part.part != nullptr; }))
            {
                source.checkHasAcceptedMutations(getLowestVersions(parts, get_info_of_state), *snapshot.mutations, command);
                /// Also one that is newer than the block number: it has read these parts, because they are still there.
                checkHasNoPatches(parts, snapshot.patches, get_info_of_state, command, source.getStorageID());
                return std::move(parts);
            }
        }
    };
    /// Returns false if all of them were copied before. Afterwards the first copies are the ones of `parts`, in the same order.
    auto copy_parts = [&](const auto & parts)
    {
        DataPartsVector data_parts;
        for (const auto & part : parts)
            data_parts.push_back(part.part);
        source.checkCanBeCopied(data_parts, source_metadata_snapshot->getMetadataVersion(), command);
        source.assertNoUnappliedMetadataMutationsForParts(data_parts, source_metadata_snapshot, command);
        checkHasSameDefaults(*metadata_snapshot, source, *source_metadata_snapshot, data_parts, command);
        checkCanCopy(data_parts, command);
        checkTableSizeLimits(data_parts, /*replaced_partition_id=*/ {}, query_context);

        PartsToCopy parts_to_copy;
        for (const auto & part : parts)
            parts_to_copy.push_back({part.part, part.record->uid});
        return copyParts(
            joined, parts_to_copy, source, metadata_snapshot, /*keep_calculated_files=*/ true, copies, statement, query_context);
    };

    /// It can take long, so nothing is held up yet. Inserts and merges go on.
    copy_parts(get_parts(std::numeric_limits<Int64>::max()));
    FailPointInjection::pauseFailPoint(FailPoints::smt_move_partition_pause_after_copy);

    /// From here on as for `DROP PARTITION`: the view comes before the block number, so that another drop is noticed.
    const auto views = source_table.readPartitions(*source_joined->keeper, source_joined->epoch, {partition_id});
    if (views.empty())
        return true;
    auto drop = source_table.allocateDrop(client, source_joined->epoch, partition_id, views.at(partition_id));
    if (!drop)
        return true;
    source_table.removeEarlierFences(*drop, views.at(partition_id), check_cancelled);
    const auto checks = table.checkNoRecovery(*joined->keeper, source_table);

    while (true)
    {
        /// Only merges and mutations change the parts below the block number now. Each merge leaves fewer parts, and this throws if a mutation has
        /// not reached one of them. So this comes to an end.
        const auto parts = get_parts(drop->blockNumber());
        if (parts.empty())
            return true;
        if (copy_parts(parts))
            continue;
        statement.discardCopies(copies, parts.size());

        auto in = statement.makeEntry(*joined, "move in");
        auto out = source_statement.makeEntry(*source_joined, "move out");
        in.cross = {out.id, source_table.getMarker().incarnation};
        out.cross = {in.id, table.getMarker().incarnation};
        for (const auto & part : parts)
            out.removed.push_back(*part.record);
        out.void_ranges.push_back({{0, drop->blockNumber() - 1}, partition_id});
        auto commit = table.allocateReplace(
            client, joined->epoch, SharedMergeTree::AttemptID::parse(in.id), partition_id, /*view=*/ nullptr, copies.size(), in.type);
        statement.addCopies(*commit, copies, in);
        FailPointInjection::pauseFailPoint(FailPoints::smt_move_partition_pause_before_last_look);

        /// The commit is refused after each new mutation, also one of another partition. So as late as possible, otherwise the statement does not
        /// end beside many mutations. The version comes before the parts, as in `tryDropPartition`. If the parts have changed, the commit is
        /// refused too, and the next round copies the new ones.
        const auto mutations_version = source_table.readMutationsVersion(*source_joined->keeper);
        get_parts(drop->blockNumber());
        FailPointInjection::pauseFailPoint(FailPoints::smt_move_partition_pause_before_commit);

        PartitionStatement::Source other{
            source, *source_joined,
            {std::move(drop), std::move(out), source.pinFloorForMove(), views, source_metadata_snapshot->getMetadataVersion()}, checks,
            mutations_version};
        const auto refused = statement.sendCopies(*joined, commit, in, /*views=*/ {}, copies, &other);
        if (!refused)
            return true;
        drop = std::move(other.commit.commit);
        if (refused->reason == Refused::Reason::Mutations)
            continue;
        /// After a merge in the source, or if a drop in this table has taken the new block numbers away.
        const auto expected = refused->is_in_source ? Refused::Reason::MissingInput : Refused::Reason::Fence;
        if (refused->reason != expected)
            return false;
    }
}

SharedMergeTreeKeeper::Floor StorageSharedMergeTree::pinFloorForMove()
{
    auto floor = updater->pinFloor();
    /// The other table can find out the outcome long after the statement. Nothing else would tell this one that its position can go on.
    auto * pinned = floor.pin.get();
    floor.pin = std::shared_ptr<void>(pinned, [pin = std::move(floor.pin), table = weak_from_this()](void *) mutable
    {
        pin.reset();
        if (const auto locked = table.lock())
            assert_cast<StorageSharedMergeTree &>(*locked).updater->schedule();
    });
    return floor;
}

void StorageSharedMergeTree::movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context)
{
    const auto destination = castStorage<StorageSharedMergeTree>(dest_table, DeferredTable::Load);
    if (!destination)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot move a partition from {} to {}, because it is not a `SharedMergeTree` table. "
            "Use `ATTACH PARTITION ... FROM` there and `DROP PARTITION` here",
            getStorageID().getNameForLogs(), dest_table->getStorageID().getNameForLogs());
    if (partition->as<ASTPartition &>().all)
        throwNotImplemented("MOVE PARTITION ALL TO TABLE");
    destination->movePartitionFrom(*this, partition, query_context);
}

void StorageSharedMergeTree::movePartitionFrom(StorageSharedMergeTree & source, const ASTPtr & partition, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::movePartitionFrom");
    const auto & query_settings = query_context->getSettingsRef();
    const auto lock = lockForShare(query_context->getCurrentQueryId(), query_settings[Setting::lock_acquire_timeout]);
    const auto source_lock = source.lockForShare(query_context->getCurrentQueryId(), query_settings[Setting::lock_acquire_timeout]);

    const PartitionStatement search(*this, query_context);
    const auto check_cancelled = [&] { search.checkCancelled(); };
    const auto metadata_snapshot = getNewestMetadata(check_cancelled);
    const auto source_metadata_snapshot = source.getNewestMetadata(check_cancelled);
    checkStructureAndGetMergeTreeData(source, source_metadata_snapshot, metadata_snapshot);
    if (zookeeper_info.zookeeper_name != source.zookeeper_info.zookeeper_name)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot move a partition between tables in different Keeper clusters ('{}' and '{}'), because it is one transaction",
            source.zookeeper_info.zookeeper_name, zookeeper_info.zookeeper_name);
    const auto partition_id = getPartitionIDFromQuery(partition, query_context);
    const String command = fmt::format("MOVE PARTITION {} TO TABLE", partition_id);
    checkHasSameTypes(metadata_snapshot->getColumns().getAllPhysical(), source_metadata_snapshot->getColumns().getAllPhysical(),
        source.getStorageID().getNameForLogs(), command);
    checkHasSameTTL(*metadata_snapshot, source, *source_metadata_snapshot, command);
    checkHasSameDerivedData(*metadata_snapshot, source, *source_metadata_snapshot, command);

    PartitionStatement statement(*this, query_context);
    statement.setNamedTable(source);
    statement.setDatabaseTransaction(query_context, /*finishes_entry=*/ true);
    CopiedParts copies;
    SCOPE_EXIT_MEMORY_SAFE({ statement.discardCopies(copies); });
    statement.run(command, [&](const JoinedPtr & joined)
    {
        /// After the end of a session, one of the tables is faster than the other. This error is tried again.
        const auto source_joined = source.session->tryGetJoinedForInsert();
        if (!source_joined || source_joined->keeper != joined->keeper)
            throw Coordination::Exception::fromMessage(Coordination::Error::ZSESSIONEXPIRED,
                "The two tables of the move do not have the same session in Keeper at the moment");
        if (source_joined->table->getMarker().incarnation == joined->table->getMarker().incarnation)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} and {} are replicas of the same table",
                source.getStorageID().getNameForLogs(), getStorageID().getNameForLogs());
        /// The statement names the source, so that one knows whether it is executed.
        if (!source.beginStatement(source_joined, query_context, check_cancelled))
            return true;
        /// The state of each table in the object storage goes on separately, so after a recovery the rows could be in none of them or in both.
        /// The commit checks it again, but nothing has to be copied before that.
        if (source_joined->table->hasRecovery() || joined->table->hasRecovery())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot move a partition from {} to {}, because one of them can be recovered from the object storage "
                "(`shared_merge_tree_recovery_period_seconds`). Use `ATTACH PARTITION ... FROM` and `DROP PARTITION`",
                source.getStorageID().getNameForLogs(), getStorageID().getNameForLogs());

        /// A part can only be committed under the epoch that has written it.
        if (!copies.empty() && copies.front().new_part.attempt->getJoined().epoch.epoch != joined->epoch.epoch)
            statement.discardCopies(copies);
        try
        {
            return tryMovePartition(
                joined, source, source_joined, partition_id, metadata_snapshot, source_metadata_snapshot, command, copies, statement, query_context);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY || source.session->tryGetJoined() == source_joined)
                throw;
            throw Coordination::Exception::fromMessage(Coordination::Error::ZSESSIONEXPIRED, e.message());
        }
    });
}

StorageSharedMergeTree::CopiedPart StorageSharedMergeTree::uploadPartFromBackup(
    const JoinedPtr & joined, const IBackup & backup, const String & path_in_backup, const MergeTreePartInfo & info,
    const StorageMetadataPtr & metadata_snapshot, const DefinitionInBackup & definition, const PartitionStatement & statement,
    const ContextPtr & query_context)
{
    const bool keep_calculated_files = definition.keep_calculated_files;
    const auto directory = "tmp_restore_" + getRandomASCIIString(32);
    const auto path = std::filesystem::path(relative_data_path) / directory;
    CopiedPart result;
    auto & [attempt, part] = result.new_part;
    attempt = startPart(joined, 'c', directory);

    const auto invalidated_columns = IMergeTreeDataPart::getSystemColumnsToInvalidate(info);
    auto names = backup.listFiles(path_in_backup, /*recursive=*/ true);
    const bool is_packed = std::ranges::contains(names, DataPartStorageOnDiskPacked::DATA_FILE_NAME);
    MergeTreeDataPartChecksums new_checksums;
    if (!keep_calculated_files && is_packed)
    {
        /// The calculated files are inside the archive, so it is written again. Such a part is small.
        const auto temporary_disk = query_context->getGlobalTemporaryVolume()->getDisk();
        const TemporaryFileOnDisk temporary(temporary_disk, "tmp_restore_");
        const std::filesystem::path temporary_path = temporary.getRelativePath();
        temporary_disk->createDirectories(temporary_path);
        backup.copyFileToDisk(joinBackupPath(path_in_backup, DataPartStorageOnDiskPacked::DATA_FILE_NAME), temporary_disk,
            temporary_path / DataPartStorageOnDiskPacked::DATA_FILE_NAME, WriteMode::Rewrite, /*sync=*/ false);

        const DataPartStorageOnDiskPacked source(
            std::make_shared<SingleDiskVolume>("volume_" + directory, temporary_disk, 0), temporary_path.parent_path(), temporary_path.filename(),
            query_context->getReadSettings(), /*initialize_=*/ true);
        MergeTreeDataPartChecksums checksums;
        checksums.read(*source.readFile("checksums.txt", query_context->getReadSettings(), /*read_hint=*/ {}));
        const SharedMergeTree::CopyPartSettings copy_settings
        {
            .read_settings = query_context->getReadSettings(),
            .write_settings = query_context->getWriteSettings(),
            .temporary_data = query_context->getTempDataOnDisk(),
            .max_bytes_to_buffer_for_packed_part = (*getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part],
            .check_cancelled = [&] { statement.checkCancelled(); },
        };
        SharedMergeTree::copyPartWithoutCalculatedFiles(
            source, checksums, overlay_disk, relative_data_path, directory, invalidated_columns, copy_settings);
        names.clear();
    }
    else
        overlay_disk->createDirectories(path);

    if (!keep_calculated_files && !is_packed)
    {
        new_checksums.read(*backup.readFile(joinBackupPath(path_in_backup, "checksums.txt")));
        NameSet all_names(names.begin(), names.end());
        for (const auto & [name, _] : new_checksums.files)
            all_names.insert(name);
        const auto calculated = SharedMergeTree::getCalculatedFiles(all_names);
        for (const auto & name : calculated)
            new_checksums.remove(name);
        /// The files in subdirectories belong to projections.
        std::erase_if(names, [&](const auto & name) { return calculated.contains(name) || name.contains('/') || name == "checksums.txt"; });
        const auto out = overlay_disk->writeFile(path / "checksums.txt", 4096, WriteMode::Rewrite, query_context->getWriteSettings());
        new_checksums.write(*out);
        out->finalize();
    }

    NameSet projections;
    for (const auto & name : names)
    {
        statement.checkCancelled();
        /// The version in the record is the one that counts, and transactions are not supported.
        if (name.ends_with(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME) || name.ends_with(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
            || name.ends_with(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME))
            continue;
        if (const auto end = name.rfind('/'); end != String::npos && projections.insert(name.substr(0, end)).second)
            overlay_disk->createDirectories(path / name.substr(0, end));

        const auto file_in_backup = joinBackupPath(path_in_backup, name);
        if (SharedMergeTreePartDirectories::getMaxInlineBytes(name) > 1)
        {
            /// It belongs into the manifest. A copy inside the object storage would be one more object to read whenever the part is opened.
            const auto in = backup.readFile(file_in_backup);
            const auto out = overlay_disk->writeFile(path / name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, query_context->getWriteSettings());
            copyData(*in, *out);
            out->finalize();
        }
        else
            backup.copyFileToDisk(file_in_backup, overlay_disk, path / name, WriteMode::Rewrite, /*sync=*/ false);
    }
    /// The part gets a new block number, so the stored ones do not count any more.
    if (!names.empty())
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*overlay_disk, path, invalidated_columns, query_context->getWriteSettings());

    const auto volume = std::make_shared<SingleDiskVolume>("volume_" + directory, overlay_disk, 0);
    part = getDataPartBuilder(info.getPartNameAndCheckFormat(format_version), volume, directory, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    /// Before the marks are read. A part without adaptive granularity takes `index_granularity` from the table, so it cannot show another one.
    if ((!definition.has_same_granularity && !part->index_granularity_info.mark_type.adaptive) || !canReplacePartition(part))
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The part {} of the backup does not fit the granularity of the table {}: a table without adaptive granularity (`index_granularity_bytes` = 0) "
            "needs the same `index_granularity` and `index_granularity_bytes` as in the backup", path_in_backup, getStorageID().getNameForLogs());
    part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);

    /// The definition in a backup need not fit its parts: other engines read it first and collect the parts later. A column that the
    /// table does not have was dropped or renamed, and the next merge would remove its values for good. With another type, each query
    /// would convert the values, which can fail or change them.
    for (const auto & column : part->getColumns())
    {
        if (metadata_snapshot->virtuals.tryGet(column.name, VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader))
            continue;
        const auto expected = metadata_snapshot->getColumns().tryGetPhysical(column.name);
        if (!expected)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The part {} of the backup has the column {}, which the table {} does not have",
                path_in_backup, backQuoteIfNeed(column.name), getStorageID().getNameForLogs());
        /// Some changes of a type, like another value of an `Enum`, need no mutation. The table of the backup has read this part in the same way.
        if (definition.has_same_types ? !isRepresentationPreservingConversion(column.type.get(), expected->type.get())
            : expected->type->getName() != column.type->getName())
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The column {} has the type {} in the part {} of the backup, and the type {} in the table {}",
                backQuoteIfNeed(column.name), column.type->getName(), path_in_backup, expected->type->getName(), getStorageID().getNameForLogs());
    }
    for (const auto & [name, reason] : definition.calculated_differently)
        if (!part->tryGetColumn(name))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The part {} of the backup is older than the column {}, so its values are calculated while reading, and the table {} would calculate others: {}. "
                "Restore the table with the definition of the backup, run ALTER TABLE ... MATERIALIZE COLUMN {}, and change the definition after that",
                path_in_backup, backQuoteIfNeed(name), getStorageID().getNameForLogs(), reason, backQuoteIfNeed(name));

    part->setMetadataVersion(metadata_snapshot->getMetadataVersion());
    part->modification_time = time(nullptr);
    part->version->loadAndUpdateMetadata();
    result.record = attempt->makeRecord(*part, /*source=*/ nullptr, /*min_metadata_version=*/ 0, /*is_copy=*/ true);
    return result;
}

/// Shared by the tasks that upload the parts. The last one commits all of them. If one fails, nothing is committed, and the objects of
/// the others are deleted together with this object.
class StorageSharedMergeTree::PartsOfRestore : private boost::noncopyable
{
public:
    PartsOfRestore(
        std::shared_ptr<StorageSharedMergeTree> storage_, BackupPtr backup_, ContextPtr context_, JoinedPtr joined_,
        StorageMetadataPtr metadata_snapshot_, DefinitionInBackup definition_, bool needs_empty_table_, size_t parts_left_)
        : storage(std::move(storage_)), backup(std::move(backup_)), context(std::move(context_)), joined(std::move(joined_))
        , metadata_snapshot(std::move(metadata_snapshot_)), definition(std::move(definition_)), needs_empty_table(needs_empty_table_)
        , statement(*storage, context), parts_left(parts_left_)
    {
    }

    ~PartsOfRestore()
    {
        for (auto & [_, copy] : uploaded)
            discard(copy);
    }

    void upload(const MergeTreePartInfo & info_in_backup, const String & path_in_backup)
    {
        /// The first commit decides, but the uploads before it can take hours.
        if (needs_empty_table && !storage->updater->getSnapshot().parts.empty())
            throwHasForeignRows(storage->getStorageID());
        const MergeTreePartInfo info(info_in_backup.getPartitionId(), 0, 0, definition.keep_level ? info_in_backup.level : 0);
        auto copy = storage->uploadPartFromBackup(joined, *backup, path_in_backup, info, metadata_snapshot, definition, statement, context);
        {
            std::lock_guard lock(mutex);
            /// So that the rows keep their order.
            uploaded.emplace_back(info_in_backup, std::move(copy));
            if (--parts_left)
                return;
        }
        attach();
    }

private:
    void discard(CopiedPart & copy)
    {
        PartitionStatement::NewParts new_parts;
        new_parts.push_back(std::move(copy.new_part));
        if (new_parts.front().attempt)
            statement.discard(new_parts);
    }

    /// All tasks have ended their uploads, so nobody else uses this object.
    void attach()
    {
        std::ranges::sort(uploaded, {}, [](const auto & part) { return std::tie(part.first.min_block, part.first.getPartitionId()); });
        const size_t total = uploaded.size();
        /// One commit adds up to a thousand parts, so most tables are restored as a whole or not at all.
        for (size_t start = 0; start < total; start += max_parts_of_replace)
        {
            CopiedParts copies;
            for (size_t i = start; i < std::min(start + max_parts_of_replace, total); ++i)
                copies.push_back(std::move(uploaded[i].second));
            SCOPE_EXIT_MEMORY_SAFE({
                for (auto & copy : copies)
                    discard(copy);
            });
            try
            {
                /// Of its own, because it can end with a commit whose outcome is unknown.
                PartitionStatement commit(*storage, context);
                commit.setRestore(/*needs_empty_table_=*/ needs_empty_table && !start);
                commit.run("the RESTORE", [&](const JoinedPtr & current)
                {
                    commit.takeBack(copies);
                    if (copies.front().new_part.attempt->getJoined().epoch.epoch != current->epoch.epoch)
                        throw Exception(ErrorCodes::ABORTED, "This replica had to join the table again, so the uploaded parts cannot be used any more");
                    return storage->tryReplacePartition(current, /*partition_id=*/ {}, /*replace=*/ false, copies, commit);
                }, "Do not repeat the RESTORE until you have checked which rows were added. "
                   "With `allow_non_empty_tables` = 1 a retry can add the same rows twice");
            }
            catch (Exception & e)
            {
                const bool is_unknown = e.code() == ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION;
                if (start || is_unknown)
                    e.addMessage("While attaching {} parts of a backup to the table {}: {} of them are there{}. {}",
                        total, storage->getStorageID().getNameForLogs(), start,
                        is_unknown ? fmt::format(", and nobody knows yet whether the next {} are, too", std::min(max_parts_of_replace, total - start)) : "",
                        needs_empty_table
                            ? "The table was empty before. If nothing was inserted since, run TRUNCATE TABLE before the RESTORE is repeated"
                            : "The table can have other rows, which TRUNCATE TABLE would remove too. Check the part names in the server log against the table");
                throw;
            }
        }
        LOG_INFO(storage->log, "Restored {} parts from the backup", total);
        if (!definition.keep_calculated_files && metadata_snapshot->hasProjections())
            LOG_WARNING(storage->log, "The definition in the backup is not the one of the table, so its parts were restored without their projections. "
                "They are not merged with new parts until the projections are built with ALTER TABLE {} MATERIALIZE PROJECTION",
                storage->getStorageID().getFullTableName());
    }

    const std::shared_ptr<StorageSharedMergeTree> storage;
    const BackupPtr backup;
    const ContextPtr context;
    const JoinedPtr joined;
    const StorageMetadataPtr metadata_snapshot;
    const DefinitionInBackup definition;
    const bool needs_empty_table;
    PartitionStatement statement;

    std::mutex mutex;
    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, CopiedPart>> uploaded;
    size_t parts_left;
};

namespace
{

/// The other engines store mutations, and ignore them in RESTORE. If a part has not applied one of them yet, an accepted `UPDATE` or `DELETE`
/// is lost, and the values of a renamed column too. `ReplicatedMergeTree` also stores the ones that are finished.
void checkMutationsInBackup(
    const IBackup & backup, const String & path, const VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> & parts, const StorageID & table_id)
{
    /// The names are numbers with leading zeros.
    auto names = backup.listFiles(path, /*recursive=*/ false);
    std::ranges::sort(names);
    Strings missing;
    String older_part;
    for (const auto & name : names)
    {
        String text;
        readStringUntilEOF(text, *backup.readFile(joinBackupPath(path, name)));
        ReadBufferFromString in(text);
        /// `MergeTree` has one number for all partitions, see `backup` of `MergeTreeMutationEntry` and `ReplicatedMergeTreeMutationEntry`.
        std::optional<Int64> number_for_all;
        MapWithMemoryTracking<String, Int64> numbers;
        if (text.starts_with("block number: "))
            in >> "block number: " >> number_for_all.emplace() >> "\n";
        else
        {
            size_t count = 0;
            in >> "block numbers count: " >> count >> "\n";
            for (size_t i = 0; i < count; ++i)
            {
                String partition_id;
                in >> partition_id >> "\t";
                in >> numbers[partition_id] >> "\n";
            }
        }
        const auto older = std::ranges::find_if(parts, [&](const auto & part)
        {
            const auto it = numbers.find(part.first.getPartitionId());
            const auto number = it == numbers.end() ? number_for_all : std::optional(it->second);
            return number && part.first.getDataVersion() < *number;
        });
        if (older == parts.end())
            continue;
        in >> "commands: ";
        MutationCommands commands;
        commands.readText(in, /*with_pure_metadata_commands=*/ false);
        for (const auto & command : commands)
        {
            switch (command.type)
            {
                /// These change only files that are built again anyway, or the place of the rows.
                case MutationCommand::MATERIALIZE_INDEX:
                case MutationCommand::MATERIALIZE_PROJECTION:
                case MutationCommand::MATERIALIZE_STATISTICS:
                case MutationCommand::MATERIALIZE_TTL:
                case MutationCommand::DROP_INDEX:
                case MutationCommand::DROP_PROJECTION:
                case MutationCommand::DROP_STATISTICS:
                case MutationCommand::REWRITE_PARTS:
                    break;
                default:
                    missing.push_back(command.ast_text);
                    if (older_part.empty())
                        older_part = older->second;
            }
        }
    }
    if (!missing.empty())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The backup was made before these mutations had reached all parts of the table, so the restored table {} would miss them: {}. "
            "One of the parts without them is {}. Make another backup when they are done, see system.mutations. If the table does not exist any "
            "more, restore this backup into a MergeTree table, run ALTER TABLE with them there again in this order, wait until they are done, and "
            "then use ATTACH PARTITION ... FROM. Other parts can have them already, so be careful with a statement that must not run twice, like "
            "UPDATE x = x + 1", table_id.getNameForLogs(), fmt::join(missing, "; "), older_part);
}

}

StorageSharedMergeTree::DefinitionInBackup StorageSharedMergeTree::checkDefinitionFromBackup(
    const RestorerFromBackup & restorer, const String & data_path_in_backup, const StorageMetadataPtr & metadata_snapshot) const
{
    const auto table = restorer.getTableOfData(*this, data_path_in_backup);
    const auto & query = table.create_query;
    if (!query)
    {
        /// Only the views can be compared. Somebody can have altered the inner table of the backup, so an index can be another one.
        if (table.existed_before && !table.has_same_definition)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "{} is the inner table of a view that existed before the RESTORE, and the view was not compared with the one in the backup, so nobody "
                "knows whether the parts have the same keys. Do not use the setting `allow_different_table_def` for it", getStorageID().getNameForLogs());
        /// The stored definition of a view always names `index_granularity` of its table, and nobody can alter that.
        return {.keep_level = merging_params.mode == MergingParams::Ordinary, .has_same_granularity = true, .calculated_differently = {}};
    }
    const auto * definition = query->as<ASTCreateQuery>() ? query->as<ASTCreateQuery>()->storage : nullptr;
    if (!definition || !definition->engine)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The backup has no engine in the definition of {}", getStorageID().getNameForLogs());
    if (!definition->engine->name.ends_with("MergeTree"))
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The table {} cannot be restored from a backup of the engine {}",
            getStorageID().getNameForLogs(), definition->engine->name);
    if (table.has_same_definition)
    {
        /// It was compared some time ago. The parts could have files of an index that was dropped since.
        if (!hasStructure(query, *metadata_snapshot))
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "The structure of {} was changed by an ALTER since the RESTORE has compared it with the backup. Nothing was restored. Repeat the RESTORE",
                getStorageID().getNameForLogs());
        /// The rules of `Graphite` are in the config of the server.
        return {
            .keep_level = merging_params.mode != MergingParams::Graphite, .keep_calculated_files = true, .has_same_granularity = true,
            .has_same_types = true, .calculated_differently = {}};
    }

    const auto get = [](const IAST * ast) { return ast ? ast->clone() : nullptr; };
    const auto & columns = metadata_snapshot->getColumns();
    ColumnsDescription columns_in_backup;
    const auto * list = query->as<ASTCreateQuery>()->columns_list;
    if (list && list->columns)
        columns_in_backup = InterpreterCreateQuery::getColumnsDescription(
            *list, restorer.getContext(), LoadingStrictnessLevel::ATTACH, /*is_restore_from_backup=*/ true);
    /// The names of the types, because `equals` takes two time zones for the same type, but keys and defaults can depend on them.
    for (const auto & column : columns_in_backup.getAllPhysical())
    {
        const auto expected = columns.tryGetPhysical(column.name);
        if (!expected)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The table in the backup has the column {}, which the table {} does not have",
                backQuoteIfNeed(column.name), getStorageID().getNameForLogs());
        if (expected->type->getName() != column.type->getName())
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The column {} has the type {} in the backup, and the type {} in the table {}",
                backQuoteIfNeed(column.name), column.type->getName(), expected->type->getName(), getStorageID().getNameForLogs());
    }

    /// The parts are named by the partition key and sorted by the sorting key, and have an index by the primary key.
    const auto check_key = [&](const char * what, const KeyDescription & in_backup, const KeyDescription & expected)
    {
        const auto format = [](const KeyDescription & description)
        {
            return description.expression_list_ast ? description.expression_list_ast->formatWithSecretsOneLine() : String{};
        };
        if (format(in_backup) != format(expected) || in_backup.reverse_flags != expected.reverse_flags)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The {} key of the table {} is ({}), but in the backup it is ({})",
                what, getStorageID().getNameForLogs(), format(expected), format(in_backup));
    };
    const auto get_key = [&](const IAST * ast, const NamesAndTypesList & additional_columns = {})
    {
        return KeyDescription::getKeyFromAST(get(ast), columns, metadata_snapshot->virtuals, restorer.getContext(), additional_columns);
    };
    /// As in `registerStorageMergeTree`: the version, which is the last argument of this engine, also sorts the rows.
    NamesAndTypesList additional_columns;
    if (definition->engine->name.ends_with("VersionedCollapsingMergeTree"))
    {
        const auto version = definition->engine->arguments && !definition->engine->arguments->children.empty()
            ? tryGetIdentifierName(definition->engine->arguments->children.back()) : std::nullopt;
        if (!version)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The engine in the backup of {} has no version column", getStorageID().getNameForLogs());
        additional_columns.push_back(columns.getPhysical(*version));
    }
    const auto * order_by = definition->order_by ? definition->order_by : definition->primary_key;
    const auto sorting_key = get_key(order_by, additional_columns);
    check_key("partition", get_key(definition->partition_by), metadata_snapshot->getPartitionKey());
    check_key("sorting", sorting_key, metadata_snapshot->getSortingKey());
    check_key("primary",
        definition->primary_key
            ? KeyDescription::getPrimaryKeyFromAST(get(definition->primary_key), sorting_key, columns, metadata_snapshot->virtuals, restorer.getContext())
            : get_key(order_by),
        metadata_snapshot->getPrimaryKey());

    /// A part has the bounds of its times, calculated by the TTL in the backup. With another one, a merge would delete rows too early.
    const auto collect_ttls = [](const ASTPtr & table_ttl, const auto & column_ttls)
    {
        Strings res;
        if (table_ttl)
            res.push_back("TTL " + table_ttl->formatWithSecretsOneLine());
        for (const auto & [name, ttl] : column_ttls)
            res.push_back(fmt::format("{} TTL {}", backQuoteIfNeed(name), ttl->formatWithSecretsOneLine()));
        return fmt::format("{}", fmt::join(res, ", "));
    };
    MapWithMemoryTracking<String, ASTPtr> ttls_in_backup;
    if (list && list->columns)
        for (const auto & child : list->columns->children)
            if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getTTL())
                ttls_in_backup.emplace(column->name, column->getTTL());
    MapWithMemoryTracking<String, ASTPtr> ttls;
    for (const auto & column : metadata_snapshot->getColumns())
        if (column.ttl)
            ttls.emplace(column.name, column.ttl);
    const auto in_backup = collect_ttls(get(definition->ttl_table), ttls_in_backup);
    const auto expected = collect_ttls(metadata_snapshot->getTableTTLs().definition_ast, ttls);
    if (in_backup != expected)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The TTL of the table {} is ({}), but in the backup it is ({}). Restore the table with "
            "the TTL of the backup, and change it afterwards with ALTER TABLE", getStorageID().getNameForLogs(), expected, in_backup);

    /// A part without adaptive granularity does not say how many rows a mark has.
    const Field * granularity_in_backup = definition->settings ? definition->settings->changes.tryGet("index_granularity") : nullptr;
    const bool has_same_granularity = granularity_in_backup
        && applyVisitor(FieldVisitorConvertToNumber<UInt64>(), *granularity_in_backup) == (*getSettings())[MergeTreeSetting::index_granularity];

    /// A part that is older than a column has no values for it. The default can read any `ALIAS` or `EPHEMERAL` column.
    const auto get_definition = [](const ColumnDescription & column)
    {
        auto res = column.type->getName();
        if (column.default_desc.expression)
            res += " " + toString(column.default_desc.kind) + " " + column.default_desc.expression->formatIgnoringRedundantParentheses();
        return res;
    };
    DefinitionInBackup result{
        .keep_level = merging_params.mode == MergingParams::Ordinary, .has_same_granularity = has_same_granularity, .has_same_types = true,
        .calculated_differently = {}};
    String different_base;
    for (const auto & column : columns_in_backup)
    {
        const auto * other = columns.tryGet(column.name);
        if (!other || get_definition(column) == get_definition(*other))
            continue;
        const auto reason = fmt::format("{} is '{}' there and '{}' in the backup", backQuoteIfNeed(column.name), get_definition(*other), get_definition(column));
        if (column.default_desc.kind == ColumnDefaultKind::Alias || column.default_desc.kind == ColumnDefaultKind::Ephemeral)
            different_base = reason;
        else
            result.calculated_differently.emplace(column.name, reason);
    }
    if (!different_base.empty())
        for (const auto & column : columns_in_backup.getAllPhysical())
            result.calculated_differently.emplace(column.name, different_base);

    /// `FINAL` takes a part with a level as merged by the rules of this table. An index, a projection or a statistic of the same name can
    /// have another expression, and nothing in the part shows that. Queries would leave out rows.
    return result;
}

void StorageSharedMergeTree::restoreDataFromBackup(
    RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::restoreDataFromBackup");
    const auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;
    if (restorer.getRestoreSettings().restore_broken_parts_as_detached)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} does not support RESTORE with the setting `restore_broken_parts_as_detached`", getName());
    const auto context = restorer.getContext();
    std::optional<std::unordered_set<String>> partition_ids;
    String partitions_as_text;
    if (partitions)
    {
        partition_ids = getPartitionIDsFromQuery(*partitions, context);
        partitions_as_text = fmt::format("{}", fmt::join(SetWithMemoryTracking<String>(partition_ids->begin(), partition_ids->end()), ","));
    }
    /// The other replicas get the parts from the log. They would lack rows if this replica restores only its own partitions.
    const auto restoring = restorer.getRestoreCoordination()->acquireInsertingDataIntoSharedMergeTree(
        zookeeper_info.full_path, {.replica_name = zookeeper_info.replica_name, .partitions = partitions_as_text});
    if (restoring.partitions != partitions_as_text)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The replicas {} and {} of the table {} are in one RESTORE with different partitions. Name all partitions for one of them, and leave "
            "out the other one, which gets the same data", restoring.replica_name, zookeeper_info.replica_name, getStorageID().getNameForLogs());
    if (restoring.replica_name != zookeeper_info.replica_name)
        return;

    PartitionStatement statement(*this, context);
    const auto joined = session->getJoined();
    updater->waitForHead(joined, [&] { statement.checkCancelled(); });
    const bool existed_before = restorer.getTableOfData(*this, data_path_in_backup).existed_before;
    if (!updater->getSnapshot().parts.empty())
    {
        /// The path was written by hand and belongs to a living table. The rows can be the ones of the backup.
        if (!existed_before)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The RESTORE has created the table {}, but there is data at its path {} in Keeper already, so this is a replica of another table. "
                "Restore under another path", getStorageID().getNameForLogs(), zookeeper_info.path);
        if (!restorer.isNonEmptyTableAllowed())
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "Cannot restore the table {} because it already contains some data. If an earlier RESTORE has ended with an error, it can have "
                "succeeded nevertheless, completely or in part. Only if the table has no other rows, run TRUNCATE TABLE to repeat it. With the "
                "settings `structure_only` = 1 or `restore_table_data` = 0 no data is restored, and with `allow_non_empty_tables` = 1 the rows are "
                "added", getStorageID().getNameForLogs());
    }

    FailPointInjection::pauseFailPoint(FailPoints::smt_restore_pause_before_definition);
    const auto metadata_snapshot = getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
    const auto definition = checkDefinitionFromBackup(restorer, data_path_in_backup, metadata_snapshot);

    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> selected;
    bool has_mutations = false;
    const String mutations_name = "mutations";
    for (const auto & name : backup->listFiles(data_path_in_backup, /*recursive=*/ false))
    {
        const auto path = joinBackupPath(data_path_in_backup, name);
        if (name == mutations_name)
        {
            has_mutations = true;
            continue;
        }
        const auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
        if (!info || info->isPatch())
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "{} in the backup is not a part that can be restored", path);
        if (!partition_ids || partition_ids->contains(info->getPartitionId()))
            selected.emplace_back(*info, path);
    }
    if (selected.empty())
        return;
    if (has_mutations)
        checkMutationsInBackup(*backup, joinBackupPath(data_path_in_backup, mutations_name), selected, getStorageID());

    /// Another replica can add the rows of the backup after the check above. Enforce the same condition in the first commit.
    const auto parts = std::make_shared<PartsOfRestore>(
        std::static_pointer_cast<StorageSharedMergeTree>(shared_from_this()), backup, context, joined, metadata_snapshot, definition,
        /*needs_empty_table=*/ !existed_before || !restorer.isNonEmptyTableAllowed(), selected.size());
    for (const auto & [info, path] : selected)
        restorer.addDataRestoreTask([parts, info, path, current_component = Coordination::getCurrentComponent()]
        {
            const auto task_component_guard = Coordination::setCurrentComponent(current_component);
            parts->upload(info, path);
        });
}

}
