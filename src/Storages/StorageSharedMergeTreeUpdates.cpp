#include <Storages/StorageSharedMergeTree.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/MutationsNonDeterministicHelpers.h>
#include <Interpreters/ProcessList.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsLock.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeJobs.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSinkPatch.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <thread>


/// The order of the steps is explained in `ARCHITECTURE.md`, section 7, "Lightweight updates and deletes".
namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char smt_update_pause_before_block_number[];
    extern const char smt_update_pause_after_block_number[];
}

namespace Setting
{
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsBool update_sequential_consistency;
}

namespace
{

/// Each of them has read all rows for nothing.
constexpr size_t max_tries_of_update = 10;

/// Mutations that have a lower number, but are not committed yet. The patch will cover what they write, so the update has to read it.
/// With `wait_for_inserts` also inserts. They can be acknowledged before the update ends, so without this wait, nobody could tell why it has not
/// changed their rows.
void waitForLowerBlocks(
    const SharedMergeTreeSession::Joined & joined, const PartitionIdToMaxBlock & block_numbers, bool wait_for_inserts,
    const std::function<void()> & check_cancelled)
{
    static constexpr auto period = std::chrono::milliseconds(50);
    Strings partitions;
    for (const auto & [partition_id, _] : block_numbers)
        partitions.push_back(partition_id);

    const SharedMergeTreeJobs jobs(joined.table);
    auto is_waiting = [&](const SharedMergeTreeJobs::PartitionState & state)
    {
        return std::ranges::any_of(state.committing_blocks, [&](const CommittingBlock & block)
        {
            return block.number < block_numbers.at(state.partition)
                && (block.op == CommittingBlock::Op::Mutation || (wait_for_inserts && block.op == CommittingBlock::Op::NewPart));
        });
    };
    while (std::ranges::any_of(jobs.read(*joined.keeper, partitions, /*read_operations=*/ true), is_waiting))
    {
        check_cancelled();
        std::this_thread::sleep_for(period);
    }
}

/// What a command changes that nobody can apply while reading. As long as a part has it before it, an update would calculate its values from old
/// ones, and its patch would cover the new ones. A new type of command has to be thought about before it is added here.
std::optional<std::string_view> getObstacle(const MutationCommand & command, const StorageInMemoryMetadata & metadata, const ContextPtr & context)
{
    switch (command.type)
    {
        case MutationCommand::DELETE:
        case MutationCommand::UPDATE:
        {
            const auto result = findFirstNonDeterministicFunction(command, context);
            if (result.subquery || result.nondeterministic_function_name)
                return "has a subquery or a non-deterministic function";
            return {};
        }
        case MutationCommand::DROP_COLUMN:
            /// The patch stores the values that the rows have now. After such a mutation, they have others.
            if (command.isClearOfBlockColumns(metadata))
                return "clears the columns `_block_number` and `_block_offset`";
            /// The mutation calculates such columns again, but a reader still gets their old values.
            if (command.clear)
            {
                const auto & columns = metadata.getColumns();
                const MaterializedColumnDependencies dependencies(columns, context);
                if (!columns.hasPhysical(command.column_name)
                    || std::ranges::any_of(columns.getMaterialized(), [&](const auto & column)
                        { return !dependencies.findColumnsToRecalculate(column.name, {command.column_name}).empty(); }))
                    return "clears a column from which a `MATERIALIZED` column is calculated";
            }
            return {};
        case MutationCommand::MATERIALIZE_COLUMN:
            return "calculates the values of a column again";
        case MutationCommand::MATERIALIZE_TTL:
            if (metadata.hasAnyColumnTTL() || metadata.hasAnyGroupByTTL())
                return "applies a TTL that changes values";
            return {};
        /// Readers apply them.
        case MutationCommand::READ_COLUMN:
        case MutationCommand::RENAME_COLUMN:
        case MutationCommand::APPLY_DELETED_MASK:
        case MutationCommand::APPLY_PATCHES:
        /// They change no values.
        case MutationCommand::MATERIALIZE_INDEX:
        case MutationCommand::MATERIALIZE_PROJECTION:
        case MutationCommand::MATERIALIZE_STATISTICS:
        case MutationCommand::DROP_INDEX:
        case MutationCommand::DROP_PROJECTION:
        case MutationCommand::DROP_STATISTICS:
        case MutationCommand::REWRITE_PARTS:
        case MutationCommand::ALTER_WITHOUT_MUTATION:
        case MutationCommand::EMPTY:
            return {};
    }
}

}

QueryPipeline StorageSharedMergeTree::updateLightweight(const MutationCommands & original_commands, ContextPtr query_context)
{
    if (query_context->getZooKeeperMetadataTransaction())
        throwNotImplemented("lightweight updates in a Replicated database");
    stopDelayingMergesAfterStartup();

    /// Once, so that each try understands the same partitions.
    MutationCommands commands = original_commands;
    resolvePartitionIdsOfScopedCommands(commands, query_context);
    return startLightweightUpdate(commands, query_context, /*failed_tries=*/ 0);
}

QueryPipeline StorageSharedMergeTree::startLightweightUpdate(
    const MutationCommands & commands, const ContextPtr & query_context, size_t failed_tries)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::startLightweightUpdate");
    if (failed_tries == max_tries_of_update)
        throw Exception(ErrorCodes::ABORTED,
            "The lightweight UPDATE has begun {} times, but each time the session with Keeper has ended, or a statement has dropped a partition "
            "with rows to update. Nothing was changed. Repeat the query", failed_tries);

    const auto query_status = query_context->getProcessListElementSafe();
    auto check_cancelled = [&]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    const auto & settings = query_context->getSettingsRef();
    ZooKeeperRetriesControl retries("StorageSharedMergeTree::startLightweightUpdate", log.load(), {
        settings[Setting::keeper_max_retries],
        settings[Setting::keeper_retry_initial_backoff_ms],
        settings[Setting::keeper_retry_max_backoff_ms],
        query_status});
    std::optional<QueryPipeline> pipeline;
    retries.retryLoop([&]
    {
        const auto joined = session->tryGetJoinedForInsert();
        if (!joined)
        {
            retries.setUserError(Exception(
                ErrorCodes::TABLE_IS_READ_ONLY, "The replica is in readonly mode at the moment: {}", session->getReadonlyReason()));
            return;
        }
        try
        {
            while (!pipeline)
            {
                check_cancelled();
                pipeline = tryStartLightweightUpdate(joined, commands, query_context, failed_tries, check_cancelled);
            }
        }
        catch (const Exception & e)
        {
            /// The session has changed while this has waited for the log.
            if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY || session->tryGetJoined() == joined)
                throw;
            retries.setUserError(e);
        }
    });
    return std::move(pipeline).value();
}

std::optional<QueryPipeline> StorageSharedMergeTree::tryStartLightweightUpdate(
    const SharedMergeTreeSession::JoinedPtr & joined, const MutationCommands & commands, const ContextPtr & query_context, size_t failed_tries,
    const CheckCancelled & check_cancelled)
{
    if (!beginStatement(joined, query_context, check_cancelled))
        return QueryPipeline{};
    const auto & table = *joined->table;
    /// An `ALTER` can have changed the TTL since the last look.
    auto check_metadata = [&](const StorageInMemoryMetadata & metadata)
    {
        if (auto result = checkMergesJoinNoRows(metadata); !result)
            throw Exception(std::move(result.error()), ErrorCodes::NOT_IMPLEMENTED);
        checkMergesReadNoUpdatedColumn(metadata, commands.getAllUpdatedColumns());
        checkTTLsReadNoUpdatedColumn(metadata, commands.getAllUpdatedColumns());
    };
    /// The feature cannot be taken away again and shuts out servers of an older version. So a statement that is refused or has nothing to
    /// change must not add it. The same is checked again below, under the lock.
    if (!table.hasLightweightUpdates(*joined->keeper))
    {
        updater->waitForHead(joined, check_cancelled);
        const auto metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        check_metadata(*metadata);
        if (getPartitionsToMutate(table.readMutations(*joined->keeper), commands, query_context, /*commands_run_in_background=*/ false).empty())
        {
            SharedMergeTreeDatabaseEntry::markWithoutCommit(query_context->getOnClusterEntry(), *session);
            return QueryPipeline{};
        }
        table.enableLightweightUpdates(*joined->keeper, joined->epoch);
    }

    SharedMergeTreeUpdateHolder holder;
    holder.joined = joined;
    holder.lock = getLockForLightweightUpdateInKeeper(commands, query_context, joined->keeper, table.tablePath());

    /// Another server can have acknowledged rows in a partition that this one does not know yet.
    updater->waitForHead(joined, check_cancelled);
    const auto metadata_handle = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    holder.metadata_snapshot = metadata_handle;
    check_metadata(*holder.metadata_snapshot);
    FailPointInjection::pauseFailPoint(FailPoints::smt_update_pause_before_block_number);
    /// Before the block numbers, see below.
    const auto view = table.readMutations(*joined->keeper);
    const auto partitions = getPartitionsToMutate(view, commands, query_context, /*commands_run_in_background=*/ false);
    if (partitions.empty())
    {
        SharedMergeTreeDatabaseEntry::markWithoutCommit(query_context->getOnClusterEntry(), *session);
        return QueryPipeline{};
    }

    const auto fence = session->makeFence(*joined);
    holder.id = fence.toString();
    holder.update = table.allocateUpdate(std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, partitions, fence);
    FailPointInjection::pauseFailPoint(FailPoints::smt_update_pause_after_block_number);

    const auto & numbers = holder.update->blockNumbers();
    const auto block_numbers = std::make_shared<PartitionIdToMaxBlock>(numbers.begin(), numbers.end());
    waitForLowerBlocks(*joined, *block_numbers, query_context->getSettingsRef()[Setting::update_sequential_consistency], check_cancelled);

    /// All earlier updates of these columns are committed, because this one has the lock. So their patches are read.
    updater->waitForHead(joined, check_cancelled);
    /// And all mutations with a lower number are known now, except those of an `ALTER` that is committed later. The commit refuses the patch then.
    const auto snapshot = updater->getSnapshot(NameSet(partitions.begin(), partitions.end()));
    const auto & mutations = snapshot.mutations;
    for (const auto & [partition_id, block_number] : *block_numbers)
    {
        const auto in_partition = mutations->getByPartition().find(partition_id);
        if (in_partition == mutations->getByPartition().end())
            continue;
        for (const auto & [version, entry] : in_partition->second)
        {
            if (version >= block_number)
                break;
            const bool is_done = std::ranges::none_of(snapshot.parts, [&](const auto & part)
            {
                return part.info.getPartitionId() == partition_id
                    && (part.info.getDataVersion() < version
                        || (entry->isAlterMutation() && part.record->metadata_version < entry->alter_version));
            });
            if (is_done)
                continue;
            for (const auto & command : entry->commands)
                if (const auto obstacle = getObstacle(command, *holder.metadata_snapshot, query_context))
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "Cannot execute a lightweight update, because the mutation {} is not finished, and it {}. Wait until it finishes, or kill it",
                        entry->znode_name, *obstacle);
        }
    }

    auto update_context = Context::createCopy(query_context);
    /// Only the rows below the block numbers, and nothing from a partition without one.
    update_context->setPartitionIdToMaxBlock(getStorageID().uuid, block_numbers);
    /// Otherwise the new values could be calculated from ones that an earlier update or mutation has replaced, and the patch would cover its change.
    /// Mutations with a higher number are not applied, because of the block numbers.
    update_context->setSetting("apply_patch_parts", Field(true));
    update_context->setSetting("apply_mutations_on_fly", Field(true));
    /// Updates currently don't work with parallel replicas.
    update_context->setSetting("max_parallel_replicas", Field(1));
    /// The analysis of the predicate can have left one from before the block numbers.
    discardSharedStorageSnapshot(update_context);

    auto [pipeline, patch_metadata] = updateLightweightImpl(commands, update_context);
    /// The mutation of an `ALTER` can have a lower number than the update, although it was committed later. Readers would take the patch for
    /// newer than a `RENAME COLUMN` that it does not know. The commit checks the version of the structure, so this only saves the client an error.
    if (patch_metadata.metadata->getMetadataVersion() != holder.metadata_snapshot->getMetadataVersion())
    {
        LOG_DEBUG(log, "The table was altered before the update {} has read it, trying again", holder.id);
        return {};
    }

    auto begin_again = [this, commands, query_context, failed_tries]
    {
        LOG_INFO(log, "A lightweight update has to begin again, because its session has ended or a partition was dropped");
        auto next = startLightweightUpdate(commands, query_context, failed_tries + 1);
        if (!next.initialized())
            return;
        next.setProcessListElement(query_context->getProcessListElement());
        CompletedPipelineExecutor(next).execute();
    };
    pipeline.complete(std::make_shared<SharedMergeTreeSinkPatch>(
        *this, std::move(patch_metadata), std::move(holder), update_context, std::move(begin_again)));
    return std::move(pipeline);
}

}
