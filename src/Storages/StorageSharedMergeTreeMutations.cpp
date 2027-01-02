#include <Storages/StorageSharedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Storages/IndicesDescription.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/ReadColumns.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/thread_local_rng.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <fmt/ranges.h>


/// `ALTER ... UPDATE`, `DELETE` and similar for `SharedMergeTree`.

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int CANNOT_KILL;
    extern const int CANNOT_UPDATE_COLUMN;
    extern const int KEEPER_EXCEPTION;
    extern const int LOGICAL_ERROR;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNFINISHED;
}

namespace FailPoints
{
    extern const char smt_alter_passes_over_mutations[];
    extern const char smt_forget_done_mutations_early[];
    extern const char smt_mutation_pause_before_commit[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool count_affected_rows_in_mutations;
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 replicated_max_mutations_in_one_entry;
}

namespace Setting
{
    extern const SettingsUInt64 mutations_sync;
}

using SharedMergeTree::LogEntry;
using Refused = SharedMergeTreeKeeper::Refused;

namespace
{

constexpr UInt64 check_open_blocks_ms = 500;
constexpr UInt64 max_wait_ms = 1000;
constexpr UInt64 forget_mutations_period_ms = 60'000;
constexpr size_t max_forgotten_mutations_in_entry = 100;
/// A query takes the parts first and the mutations a moment later. If a mutation is forgotten in between, a part that is still old would be
/// read as if there was nothing to change in it. And a client can still wait for the mutation.
constexpr time_t min_age_of_forgotten_mutation = 300;
/// Every replica finds out for itself that a mutation is done, and all of them do so at about the same time.
constexpr time_t max_wait_for_positions_after_mutation = 60;

/// The lowest versions of the parts of each partition.
struct FirstVersions
{
    UnorderedMapWithMemoryTracking<String, Int64> data;
    UnorderedMapWithMemoryTracking<String, Int64> metadata;
};

FirstVersions getFirstVersions(const SharedMergeTreePartsUpdater::Snapshot & snapshot)
{
    auto add = [](auto & versions, const String & partition, Int64 version)
    {
        auto [it, inserted] = versions.emplace(partition, version);
        if (!inserted)
            it->second = std::min(it->second, version);
    };

    FirstVersions result;
    for (const auto & part : snapshot.parts)
    {
        const auto partition = part.info.getPartitionId();
        add(result.data, partition, part.info.getDataVersion());
        add(result.metadata, partition, part.record->metadata_version);
    }
    return result;
}

/// The name of a patch part from before this mutation of an `ALTER`. The mutation does not change it, but whoever applies the patch needs the
/// mutation: it says which column the patch means after a `RENAME COLUMN`.
std::optional<String> findPatchBefore(const SharedMergeTreePartsUpdater::Snapshot & snapshot, const ReplicatedMergeTreeMutationEntry & entry)
{
    if (entry.isAlterMutation())
        for (const auto & patch : snapshot.patches)
            if (patch.record->metadata_version < entry.alter_version)
                return patch.record->name;
    return {};
}

/// Whether nothing is lost if parts that the mutation of an `ALTER` has not reached stay as they are. A new kind of command has to be
/// thought about before it is added here. For example, a part finds the files of an index by its name, so after `DROP INDEX` they could be
/// taken for those of a new index.
bool canForgetBeforeItIsDone(const MutationCommands & commands)
{
    return std::ranges::all_of(commands, [](const auto & command)
    {
        /// Readers go by the type in the part.
        return command.type == MutationCommand::READ_COLUMN || command.type == MutationCommand::MATERIALIZE_TTL;
    });
}

/// The file of an automatic index has the name of its column. It would stay in the part and answer for the next column with this name. An index
/// over the changed column is calculated again by a merge or by `MATERIALIZE INDEX`.
void addDropsOfAutomaticIndexes(const MutationCommand & command, const NamesAndTypesList & columns, MutationCommands & commands)
{
    if (command.type != MutationCommand::DROP_COLUMN && command.type != MutationCommand::RENAME_COLUMN && command.type != MutationCommand::READ_COLUMN)
        return;

    auto add_drop = [&](const String & column)
    {
        const String index = IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column;
        commands.push_back({.type = MutationCommand::DROP_INDEX, .index_name = index, .column_name = index});
    };
    add_drop(command.column_name);
    /// The members of a `Nested`.
    for (const auto & column : columns)
        if (column.name.starts_with(command.column_name + "."))
            add_drop(column.name);
}

/// Whether `versions` has a number below the one of the mutation in one of its partitions.
bool hasLower(const auto & versions, const ReplicatedMergeTreeMutationEntry & mutation)
{
    return std::ranges::any_of(mutation.block_numbers, [&](const auto & number)
    {
        const auto it = versions.find(number.first);
        return it != versions.end() && it->second < number.second;
    });
}

/// Whether a part still needs the mutation. For the one of an `ALTER` the number is not enough: a part that was inserted with the old structure
/// can have a higher one, see `SharedMergeTreeMutations::findMissedAlter`.
bool isNeeded(const ReplicatedMergeTreeMutationEntry & mutation, const FirstVersions & versions)
{
    return hasLower(versions.data, mutation)
        || (mutation.isAlterMutation() && std::ranges::any_of(mutation.block_numbers, [&](const auto & number)
        {
            const auto it = versions.metadata.find(number.first);
            return it != versions.metadata.end() && it->second < mutation.alter_version;
        }));
}

NameSet getWrittenColumns(const MutationCommands & commands)
{
    NameSet res;
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::READ_COLUMN || command.type == MutationCommand::DROP_COLUMN
            || command.type == MutationCommand::MATERIALIZE_COLUMN)
            res.insert(command.column_name);
        if (const auto alter = command.ast(); alter && alter->update_assignments)
            for (const auto & assignment : alter->update_assignments->children)
                res.insert(assignment->as<const ASTAssignment &>().column_name);
    }
    return res;
}

/// Of columns and subcolumns, and also of functions' parameters.
IdentifierNameSet getNamesInTTLs(const StorageInMemoryMetadata & metadata)
{
    IdentifierNameSet res;
    if (const auto & ttl = metadata.getTableTTLs().definition_ast)
        ttl->collectIdentifierNames(res);
    for (const auto & column : metadata.getColumns())
        if (column.ttl)
            column.ttl->collectIdentifierNames(res);
    return res;
}

/// Columns that get new values.
struct ChangedColumns
{
    const ColumnsDescription & columns;
    NameSet names;

    /// Also if the column is calculated from a changed one.
    bool contains(const String & column) const
    {
        SharedMergeTree::ReadColumns read(columns);
        read.add(column);
        return std::ranges::any_of(read.get(), [&](const auto & entry) { return names.contains(entry.first); });
    }

    bool containsColumnOfSubcolumnIn(const auto & read_names) const
    {
        return std::ranges::any_of(read_names, [&](const String & name)
        {
            const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
            return column && column->isSubcolumn() && contains(column->getNameInStorage());
        });
    }
};

/// `MutateTask` compares names to find out what depends on a column that it writes, so it misses an index or a TTL that reads only a subcolumn,
/// such as `a.x` of a `Tuple` or `a.size0` of an `Array`. The index is left out of the new part, and a merge or `MATERIALIZE INDEX` builds it
/// again. The times of all TTLs are calculated from the new values.
/// A TTL that has cleared a column is finished for the whole part, so it is also calculated if the column gets new values.
/// `patched_columns` are those of the patch parts that the mutation applies. No command names them.
void addCommandsForDependentData(const StorageInMemoryMetadata & metadata, NameSet patched_columns, MutationCommands & commands)
{
    const auto & columns = metadata.getColumns();
    /// A patch part from before a `RENAME COLUMN` has the old name.
    for (const auto & command : commands)
        if (command.type == MutationCommand::RENAME_COLUMN && patched_columns.contains(command.column_name))
            patched_columns.insert(command.rename_to);
    ChangedColumns changed{columns, getWrittenColumns(commands)};
    changed.names.merge(patched_columns);

    bool executes_ttl = std::ranges::contains(commands, MutationCommand::MATERIALIZE_TTL, &MutationCommand::type);
    const auto ttl_names = getNamesInTTLs(metadata);
    if (!executes_ttl
        && (changed.containsColumnOfSubcolumnIn(ttl_names)
            || std::ranges::any_of(columns, [&](const auto & column) { return column.ttl && changed.contains(column.name); })))
    {
        commands.push_back({.type = MutationCommand::MATERIALIZE_TTL});
        executes_ttl = true;
    }
    /// The TTL of a column clears its values.
    if (executes_ttl || std::ranges::any_of(ttl_names, [&](const auto & name) { return changed.names.contains(name); }))
        for (const auto & column : columns)
            if (column.ttl)
                changed.names.insert(column.name);

    for (const auto & index : metadata.getSecondaryIndices())
        if (changed.containsColumnOfSubcolumnIn(index.expression->getRequiredColumns()))
            commands.push_back({.type = MutationCommand::DROP_INDEX, .index_name = index.name, .column_name = index.name});
}

}

/// The parts keep the bounds of a TTL from before the update, also after a merge has applied the patch. So rows would be deleted too early or never.
void StorageSharedMergeTree::checkTTLsReadNoUpdatedColumn(const StorageInMemoryMetadata & metadata, const NameSet & updated_columns)
{
    if (ChangedColumns{metadata.getColumns(), updated_columns}.containsColumnOfSubcolumnIn(getNamesInTTLs(metadata)))
        throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN,
            "Cannot execute a lightweight update of columns {}, because a TTL expression depends on a subcolumn of them "
            "and a lightweight update does not recalculate TTL. Use ALTER TABLE ... UPDATE with alter_update_mode = 'heavy' instead",
            fmt::join(updated_columns, ", "));
}

std::expected<void, PreformattedMessage> StorageSharedMergeTree::supportsLightweightUpdate() const
{
    if (auto supports = MergeTreeData::supportsLightweightUpdate(); !supports)
        return supports;
    const auto metadata = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false);
    return checkMergesJoinNoRows(*metadata);
}

/// A patch finds its rows by `_block_number` and `_block_offset`. If a merge makes one row of several, it has the numbers of one of them. A patch
/// that is committed while such a merge runs would change the joined row, or find no row at all.
std::expected<void, PreformattedMessage> StorageSharedMergeTree::checkMergesJoinNoRows(const StorageInMemoryMetadata & metadata) const
{
    const bool is_coalescing = merging_params.mode == MergingParams::Coalescing;
    if (!is_coalescing && !metadata.hasAnyGroupByTTL())
        return {};
    return std::unexpected(PreformattedMessage::create(
        "Lightweight updates are not supported for tables with {}, because its merges make one row of several",
        is_coalescing ? "the CoalescingMergeTree engine" : "TTL ... GROUP BY"));
}

/// A merge of a `Replacing` table chooses one row of several by the version. One that runs already compares the version from before the update, so it
/// can remove the row that is the newest one for readers since. With `CLEANUP` the same holds for the mark of deleted rows.
void StorageSharedMergeTree::checkMergesReadNoUpdatedColumn(const StorageInMemoryMetadata & metadata, const NameSet & updated_columns) const
{
    if (merging_params.mode != MergingParams::Replacing)
        return;
    const ChangedColumns changed{metadata.getColumns(), updated_columns};
    auto check = [&](const String & name)
    {
        const auto column = metadata.getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
        if (column && changed.contains(column->getNameInStorage()))
            throw Exception(ErrorCodes::CANNOT_UPDATE_COLUMN,
                "Cannot execute a lightweight update of columns {}, because merges choose rows by the column {}. "
                "Use ALTER TABLE ... UPDATE with alter_update_mode = 'heavy' instead", fmt::join(updated_columns, ", "), backQuote(name));
    };
    check(merging_params.version_column);
    if ((*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
        check(merging_params.is_deleted_column);
}

/// A new update of such a column is refused, but the TTL can be younger than the update. If a merge that did not apply the patch has calculated
/// its bounds, they are from the old values, and all rows would be deleted by them.
bool StorageSharedMergeTree::haveInputsOfTTL(const DataPartsVector & patches, const StorageInMemoryMetadata & metadata) const
{
    if (patches.empty() || !metadata.hasAnyTTL())
        return false;
    SharedMergeTree::ReadColumns inputs(metadata.getColumns());
    for (const auto & name : getNamesInTTLs(metadata))
        inputs.add(name);
    return std::ranges::any_of(patches, [&](const auto & patch)
    {
        /// Its columns can have other names since then.
        if (patch->getMetadataVersion() < metadata.getMetadataVersion() && updater->getMutations()->hasAlterMutations())
            return true;
        return std::ranges::any_of(patch->getColumns(), [&](const auto & column)
        {
            const auto * description = metadata.getColumns().tryGet(column.name);
            return inputs.get().contains(column.name) || (description && description->ttl);
        });
    });
}

/// The order of a TTL and a mutation matters if one of them reads what the other one writes. A TTL that deletes rows writes nothing that stays,
/// so only a mutation that writes one of its inputs holds it back. The TTL of a column changes values, and `GROUP BY` changes rows. The
/// predicate of a mutation can read them: a row that the user has deleted would stay, because its value was cleared first. So every mutation
/// holds back such a TTL. A patch part that is not applied yet counts like a mutation.
bool StorageSharedMergeTree::isTTLHeldBack(const MergeTreePartInfo & info, const StorageInMemoryMetadata & metadata) const
{
    /// Also for a projection, whose metadata has no version.
    if (!metadata.hasAnyTTL())
        return false;
    auto mutations = updater->getMutations();
    /// Before the patches.
    const auto patches_generation = updater->getPatchesGeneration();
    if (mutations->empty() && !updater->getPatchesCount())
        return false;

    const auto version = metadata.getMetadataVersion();
    std::lock_guard lock(ttl_holders_mutex);
    if (ttl_holders_version != version || ttl_holders_mutations != mutations || ttl_holders_patches != patches_generation)
    {
        const bool changes_rows = metadata.hasAnyColumnTTL() || metadata.hasAnyGroupByTTL();
        SharedMergeTree::ReadColumns inputs(metadata.getColumns());
        for (const auto & name : getNamesInTTLs(metadata))
            inputs.add(name);
        auto is_holder = [&](const ReplicatedMergeTreeMutationEntry & entry)
        {
            return changes_rows || std::ranges::any_of(getWrittenColumns(entry.commands), [&](const auto & name) { return inputs.get().contains(name); });
        };

        UnorderedMapWithMemoryTracking<String, Int64> holders;
        for (const auto & [_, entry] : mutations->getEntries())
        {
            if (!is_holder(*entry))
                continue;
            for (const auto & [partition_id, block_number] : entry->block_numbers)
            {
                auto & last = holders[partition_id];
                last = std::max(last, block_number);
            }
        }
        if (updater->getPatchesCount())
        {
            for (const auto & patch : updater->getSnapshot().patches)
            {
                /// As long as it is not open, nobody knows its columns. A patch can have the old name of a column, but not of one that a TTL
                /// reads: an update of such a column is refused, a `RENAME COLUMN` of it too, and a `MODIFY TTL` waits for the mutation of an
                /// earlier `RENAME COLUMN`, which has applied all patches from before it.
                if (!changes_rows && patch.part
                    && std::ranges::none_of(patch.part->getColumns(), [&](const auto & column) { return inputs.get().contains(column.name); }))
                    continue;
                auto & last = holders[patch.info.getOriginalPartitionId()];
                last = std::max(last, patch.info.getDataVersion());
            }
        }
        ttl_holders = std::move(holders);
        ttl_holders_version = version;
        ttl_holders_mutations = std::move(mutations);
        ttl_holders_patches = patches_generation;
    }
    const auto it = ttl_holders.find(info.getPartitionId());
    return it != ttl_holders.end() && it->second > info.getDataVersion();
}

Strings StorageSharedMergeTree::getPartitionsToMutate(
    const SharedMergeTreeKeeper::MutationsView & view, const MutationCommands & commands, const ContextPtr & query_context,
    bool commands_run_in_background) const
{
    std::unordered_set<String> analyzed;
    const auto affected = getPartitionIdsAffectedByCommands(commands, query_context, commands_run_in_background, &analyzed);
    if (!affected)
        return view.partitions;

    const bool has_predicate = std::ranges::any_of(commands, [](const auto & command)
    {
        auto alter = command.ast();
        return alter && !alter->partition && !alter->partitions && alter->predicate;
    });
    Strings result;
    for (const auto & partition : view.partitions)
        /// A predicate says nothing about a partition whose parts this server has not seen yet.
        if (affected->contains(partition) || (has_predicate && !analyzed.contains(partition)))
            result.push_back(partition);
    return result;
}

Int64 StorageSharedMergeTree::commitMutation(
    ReplicatedMergeTreeMutationEntry & mutation, const Schema * schema, std::optional<Int32> only_version, const WaitForMutations & wait_for_mutations,
    SharedMergeTreeDatabaseEntry & database_entry, const ContextPtr & query_context, const CheckCancelled & check_cancelled)
{
    /// The interpreter has checked the commands against this one.
    const auto checked_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false);
    Int32 checked_version = only_version.value_or(checked_metadata->getMetadataVersion());
    while (true)
    {
        check_cancelled();
        const auto joined = session->getJoined();
        const auto & table = *joined->table;

        const auto metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        if (!only_version && metadata->getMetadataVersion() != checked_version)
        {
            /// Otherwise a mutation could name a column that was dropped in the meantime, and would never end.
            auto validation_context = Context::createCopy(query_context);
            validation_context->setAnalyzingBackgroundExpressions(true);
            MutationsInterpreter(
                std::static_pointer_cast<MergeTreeData>(shared_from_this()), metadata, mutation.commands, validation_context,
                MutationsInterpreter::Settings(false)).validate();
            checked_version = metadata->getMetadataVersion();
        }

        const auto view = table.readMutations(*joined->keeper);
        if (wait_for_mutations)
        {
            /// The replica knows all mutations of `view` after this. With a newer one, the commit is refused.
            updater->waitForHead(joined, check_cancelled);
            if (wait_for_mutations())
                continue;
        }
        const auto partitions = getPartitionsToMutate(view, mutation.commands, query_context, /*commands_run_in_background=*/ true);
        const auto fence = session->makeFence(*joined);
        const auto commit = table.allocateMutation(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, view, partitions, fence);
        if (!commit)
        {
            LOG_DEBUG(log, "Another mutation or a new partition was faster than the mutation {}, trying again", view.mutations.next);
            continue;
        }

        mutation.znode_name = commit->mutationID();
        mutation.block_numbers = commit->blockNumbers();
        mutation.create_time = time(nullptr);
        LogEntry entry;
        entry.type = schema ? "alter" : "mutation";
        if (schema)
        {
            entry.metadata = schema->metadata;
            entry.columns = schema->columns;
            entry.metadata_version = schema->version;
        }
        entry.epoch = joined->epoch.epoch;
        entry.id = fence.toString();
        entry.replica = session->getIdentity().replica;
        entry.created = mutation.create_time;
        entry.mutation = SharedMergeTree::Mutation{mutation.znode_name, mutation.toString()};
        entry.resolved = joined->attempts->getResolved();

        FailPointInjection::pauseFailPoint(FailPoints::smt_mutation_pause_before_commit);
        const auto result = commit->send(entry, updater->pinFloor(), checked_version, database_entry.getRequests(*joined));

        std::optional<Int64> sequence;
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            sequence = committed->sequence;
        else if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
            sequence = waitForOutcome(*joined, entry.type, unknown->error, [&](auto & keeper) { return commit->resolve(keeper); }, check_cancelled);
        else
        {
            const auto & refused = std::get<Refused>(result);
            switch (refused.reason)
            {
                case Refused::Reason::Mutations:
                case Refused::Reason::Fence:
                    break;
                case Refused::Reason::Metadata:
                    if (only_version)
                        throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER, "Another ALTER of the table was faster. Repeat the query");
                    /// The new structure has to be known here before the commands can be checked again. An `ALTER` changes the node
                    /// together with the log. If the log has nothing new, every further try would be refused too.
                    updater->waitForHead(joined, check_cancelled);
                    if (const auto newest = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
                        newest->getMetadataVersion() == checked_version)
                        throw Exception(ErrorCodes::KEEPER_EXCEPTION,
                            "The mutation was not created, because Keeper has refused it at the path {}, but the log has no newer structure than "
                            "the version {}", refused.path, checked_version);
                    break;
                case Refused::Reason::Replaced:
                    recovery->throwReplaced();
                case Refused::Reason::Epoch:
                    updater->handleClosedEpoch(*joined);
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The mutation was not created, because the replica has lost its epoch {}", joined->epoch.epoch);
                default:
                    throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The mutation was not created, because Keeper has refused it at the path {}: {}",
                        refused.path, Coordination::errorMessage(refused.code));
            }
        }
        if (sequence)
        {
            updater->acknowledge(*sequence, entry.id, SharedMergeTreePartsUpdater::Durability::Keeper);
            LOG_INFO(log, "Created the mutation {} with the log entry {}, block numbers: {}",
                mutation.znode_name, *sequence, mutation.getBlockNumbersForLogs());
            return *sequence;
        }
        LOG_DEBUG(log, "The mutation {} was not committed, trying again with new block numbers", mutation.znode_name);
    }
}

void StorageSharedMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::mutate");
    const auto query_status = query_context->getProcessListElementSafe();
    auto check_cancelled = [&]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    if (!beginStatement(session->getJoined(), query_context, check_cancelled))
        return;
    delayMutationOrThrowIfNeeded(nullptr, query_context);

    ReplicatedMergeTreeMutationEntry mutation;
    mutation.source_replica = session->getIdentity().replica;
    mutation.commands = commands;
    /// So every replica, and every retry here, understands the same partitions.
    resolvePartitionIdsOfScopedCommands(mutation.commands, query_context);

    SharedMergeTreeDatabaseEntry database_entry(query_context, hasRecovery());
    const auto entry = commitMutation(
        mutation, /*schema=*/ nullptr, /*only_version=*/ {}, /*wait_for_mutations=*/ {}, database_entry, query_context, check_cancelled);
    try
    {
        updater->waitForEntry(entry, check_cancelled);
        if (finishStatement(database_entry, entry, query_context))
            waitForDoneMutation(mutation.znode_name, query_context->getSettingsRef()[Setting::mutations_sync], check_cancelled);
    }
    catch (Exception & e)
    {
        /// With `UPDATE ... SET v = v + 1`, a client that repeats the statement would add 2.
        e.addMessage("The mutation {} was created nevertheless, see system.mutations", mutation.znode_name);
        throw;
    }
}

void StorageSharedMergeTree::waitForDoneMutation(const String & id, UInt64 mutations_sync, const CheckCancelled & check_cancelled)
{
    if (!mutations_sync)
        return;

    LOG_INFO(log, "Waiting for the mutation {}", id);
    Int64 done_position = -1;
    {
        std::unique_lock lock(mutation_statuses_mutex);
        const auto failures_before = mutation_failures;
        while (true)
        {
            check_cancelled();
            std::optional<MergeTreeMutationStatus> status;
            const auto it = mutation_statuses.find(id);
            if (updater->getMutations()->getEntries().contains(id) || (it != mutation_statuses.end() && it->second.is_done))
            {
                status.emplace();
                if (it != mutation_statuses.end())
                {
                    status->is_done = it->second.is_done;
                    status->latest_failed_part = it->second.latest_failed_part;
                    status->latest_fail_reason = it->second.latest_fail_reason;
                    done_position = it->second.done_position;
                }
            }
            checkMutationStatus(status, {id});
            if (status->is_done)
                break;
            /// It reads the parts, and their lock is never taken after this one.
            lock.unlock();
            throwIfHeldBack(id, failures_before);
            lock.lock();
            /// It can have been done meanwhile, and nobody notifies again.
            if (const auto own = mutation_statuses.find(id); own == mutation_statuses.end() || !own->second.is_done)
                mutation_statuses_changed.wait_for(lock, std::chrono::milliseconds(max_wait_ms));
        }
    }
    /// Otherwise it would run again after a recovery, and until then queries would see the rows that it has deleted.
    waitForRecovery(done_position);
    if (mutations_sync >= 2)
        waitForActiveReplicas(done_position, check_cancelled);
}

void StorageSharedMergeTree::throwIfHeldBack(const String & id, UInt64 failures_before) const
{
    const auto mutations = updater->getMutations();
    const auto & entries = mutations->getEntries();
    const auto own = entries.find(id);
    if (own == entries.end())
        return;
    const auto & own_blocks = own->second->block_numbers;

    struct Failure
    {
        String mutation_id;
        String part;
        String partition;
        String reason;
    };
    VectorWithMemoryTracking<Failure> failures;
    {
        std::lock_guard lock(mutation_statuses_mutex);
        for (const auto & [earlier_id, earlier] : entries)
        {
            const auto it = mutation_statuses.find(earlier_id);
            if (it == mutation_statuses.end() || it->second.is_done || it->second.latest_fail_reason.empty()
                || it->second.latest_failure <= failures_before)
                continue;
            const auto & part = it->second.latest_failed_part;
            const auto partition = MergeTreePartInfo::fromPartName(part, format_version).getPartitionId();
            const auto own_block = own_blocks.find(partition);
            const auto earlier_block = earlier->block_numbers.find(partition);
            if (own_block != own_blocks.end() && earlier_block != earlier->block_numbers.end() && earlier_block->second < own_block->second)
                failures.push_back({earlier_id, part, partition, it->second.latest_fail_reason});
        }
    }

    for (const auto & failure : failures)
    {
        /// The status keeps the error until the whole mutation is done, also if another replica has mutated the part meanwhile, or if the part was
        /// merged or dropped. Then it has another name or is gone, and the error does not hold anybody back.
        const auto snapshot = updater->getSnapshot({failure.partition});
        if (std::ranges::none_of(snapshot.parts, [&](const auto & part) { return part.record->name == failure.part; }))
            continue;
        throw Exception(ErrorCodes::UNFINISHED,
            "The mutation {} was accepted, but it has to wait for the earlier mutation {}, which fails for the part {}: {} "
            "The mutation {} is not lost and goes on when the earlier one is done, or was given up with KILL MUTATION. Do not repeat the statement, "
            "otherwise it is applied twice", id, failure.mutation_id, failure.part, failure.reason, id);
    }
}

bool StorageSharedMergeTree::waitForMutationsBeforeAlter(
    bool only_of_alters, std::chrono::steady_clock::time_point deadline, const CheckCancelled & check_cancelled)
{
    fiu_do_on(FailPoints::smt_alter_passes_over_mutations, { return false; });

    bool has_waited = false;
    const auto mutations = updater->getMutations();
    for (const auto & [id, entry] : mutations->getEntries())
    {
        if (only_of_alters && !entry->isAlterMutation())
            continue;

        std::unique_lock lock(mutation_statuses_mutex);
        while (true)
        {
            check_cancelled();
            const auto it = mutation_statuses.find(id);
            /// Or it was killed.
            if ((it != mutation_statuses.end() && it->second.is_done) || !updater->getMutations()->getEntries().contains(id))
                break;
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
                    "The ALTER has to wait for the {} {}, which is not done yet. Repeat the query when it is done, see system.mutations{}",
                    entry->isAlterMutation() ? "mutation of an earlier ALTER" : "earlier mutation", id,
                    it == mutation_statuses.end() || it->second.latest_fail_reason.empty() ? "" : ". Its last error: " + it->second.latest_fail_reason);
            has_waited = true;
            mutation_statuses_changed.wait_until(lock, std::min(deadline, now + std::chrono::milliseconds(max_wait_ms)));
        }
    }
    return has_waited;
}

void StorageSharedMergeTree::runMutationsTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::runMutationsTask");
    bool try_again = true;
    bool has_too_many = false;
    try
    {
        /// Without a session there is nothing to do. The next one schedules this again.
        const auto joined = session->tryGetJoined();
        try_again = joined && findDoneMutations(joined);
        has_too_many = joined && forgetDoneMutations();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot find out which mutations are done, will try again", LogsLevel::information);
    }
    if (try_again)
        mutations_task->scheduleAfter(check_open_blocks_ms);
    else if (has_too_many)
        /// Not all replicas at the same time.
        mutations_task->scheduleAfter(forget_mutations_period_ms / 2 + thread_local_rng() % forget_mutations_period_ms);
}

bool StorageSharedMergeTree::findDoneMutations(const SharedMergeTreeSession::JoinedPtr & joined)
{
    auto snapshot = updater->getSnapshot();
    const auto & entries = snapshot.mutations->getEntries();

    VectorWithMemoryTracking<SharedMergeTreeMutations::EntryPtr> unfinished;
    {
        std::lock_guard lock(mutation_statuses_mutex);
        std::erase_if(mutation_statuses, [&](const auto & status) { return !entries.contains(status.first); });
        for (const auto & [id, entry] : entries)
            if (auto it = mutation_statuses.find(id); it == mutation_statuses.end() || !it->second.is_done)
                unfinished.push_back(entry);
    }

    /// Without a request, as long as this server knows a part that is not mutated.
    const auto known_versions = getFirstVersions(snapshot);
    std::erase_if(unfinished, [&](const auto & entry) { return isNeeded(*entry, known_versions); });
    if (unfinished.empty())
        return false;

    NameSet partitions;
    for (const auto & entry : unfinished)
        for (const auto & [partition, _] : entry->block_numbers)
            partitions.insert(partition);

    /// The order is important. A block that is not open any more was either committed, and then its part is in the log, or it will
    /// never exist. And every later block has a higher number than the mutation.
    const auto open_blocks = joined->table->readFirstOpenBlocks(*joined->keeper, Strings(partitions.begin(), partitions.end()));
    snapshot = updater->applyToHeadInBackground(joined, partitions);
    const auto versions = getFirstVersions(snapshot);

    bool waits_for_block = false;
    bool has_done = false;
    const auto now = time(nullptr);
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & entry : unfinished)
    {
        /// The next entry that changes these parts schedules the task again.
        if (isNeeded(*entry, versions))
            continue;
        if (hasLower(open_blocks, *entry))
        {
            waits_for_block = true;
            continue;
        }
        auto & status = mutation_statuses[entry->znode_name];
        status.is_done = true;
        status.finish_time = now;
        status.done_position = snapshot.last_removal;
        has_done = true;
        LOG_INFO(log, "The mutation {} is done", entry->znode_name);
    }
    mutation_statuses_changed.notify_all();
    /// For the statements on other replicas that wait for all of them.
    if (has_done)
        updater->publishPosition(snapshot.last_removal);
    return waits_for_block;
}

bool StorageSharedMergeTree::canStatementsWaitForPosition() const
{
    const auto mutations = updater->getMutations();
    const auto now = time(nullptr);
    std::lock_guard lock(mutation_statuses_mutex);
    return std::ranges::any_of(mutations->getEntries(), [&](const auto & entry)
    {
        const auto it = mutation_statuses.find(entry.first);
        return it == mutation_statuses.end() || !it->second.is_done || now < it->second.finish_time + max_wait_for_positions_after_mutation;
    });
}

Strings StorageSharedMergeTree::getPartitionsWithMutations(UInt64 max_bytes)
{
    /// Usually all that this function does.
    if (updater->getMutations()->empty() || !max_bytes)
        return {};

    const auto now = SharedMergeTreeMergeHints::getTime();
    const auto snapshot = updater->getSnapshot();
    NameSet partitions;
    for (const auto & part : snapshot.parts)
    {
        const auto partition_id = part.info.getPartitionId();
        if (part.part && !partitions.contains(partition_id) && part.record->bytes <= max_bytes
            && (snapshot.mutations->getNextMutationVersion(partition_id, part.info.getDataVersion())
                || snapshot.mutations->findMissedAlter(part.info, part.record->metadata_version))
            && !merge_hints.isPostponed(part.record->name, now)
            && !merge_hints.isPartitionPostponed(partition_id, now, SharedMergeTreeMergeHints::Work::Mutation))
            partitions.insert(partition_id);
    }
    Strings result(partitions.begin(), partitions.end());
    /// As for merges.
    std::ranges::shuffle(result, thread_local_rng);
    return result;
}

std::optional<SharedMergeTreeMergeTask::Selected> StorageSharedMergeTree::selectMergeAfterMissedAlter(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, UInt64 max_bytes, const CheckCancelled & check_cancelled)
{
    auto has_missed_alter = [&](const SharedMergeTreePartsUpdater::Snapshot & snapshot, const SharedMergeTreePartsUpdater::PartState & part)
    {
        return part.part && part.record->bytes <= max_bytes && snapshot.mutations->findMissedAlter(part.info, part.record->metadata_version);
    };
    const auto known = updater->getSnapshot({partition_id});
    if (std::ranges::none_of(known.parts, [&](const auto & part) { return has_missed_alter(known, part); }))
        return {};

    auto selected = selectMerge(joined, partition_id, [&](const MergeCandidates & candidates) -> std::expected<MergeSelectorChoices, SelectMergeFailure>
    {
        const auto now = SharedMergeTreeMergeHints::getTime();
        for (const auto & part : candidates.snapshot->parts)
        {
            if (!has_missed_alter(*candidates.snapshot, part) || merge_hints.isPostponed(part.record->name, now)
                || !candidates.predicate->canUsePartInMerges(part.record->name, part.info))
                continue;
            auto ranges = constructPartsRanges({{part.part}}, candidates.metadata_snapshot, getStoragePolicy(), time(nullptr));
            return MergeSelectorChoices{MergeSelectorChoice{.range = std::move(ranges.at(0)), .range_patches = {}, .merge_type = MergeType::Regular}};
        }
        return std::unexpected(SelectMergeFailure{
            SelectMergeFailure::Reason::CANNOT_SELECT, PreformattedMessage::create("No part has to be merged alone after an ALTER")});
    }, check_cancelled, /*in_schedule_pool=*/ true);
    if (!selected)
        return {};
    LOG_DEBUG(log, "The part {} was inserted with the structure from before an ALTER, so it is merged alone", selected->job.inputs.front());
    return std::move(*selected);
}

std::optional<SharedMergeTreeMergeTask::Selected> StorageSharedMergeTree::selectMutation(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, UInt64 max_bytes, const CheckCancelled & check_cancelled)
{
    const auto settings = getSettings();
    SharedMergeTreeMergeTask::Selected res;
    res.table_lock = lockForShare(RWLockImpl::NO_QUERY, (*settings)[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled, /*in_schedule_pool=*/ true, /*for_mutations=*/ true);
    res.metadata_snapshot = candidates.metadata_snapshot;
    res.read_time = candidates.read_time;
    const auto now = SharedMergeTreeMergeHints::getTime();
    for (const auto & listed : candidates.predicate->getPartition(partition_id).jobs)
        merge_hints.onListedJob(listed.job, now);

    SetWithMemoryTracking<Int64> patches;
    for (const auto & patch : candidates.snapshot->patches)
        patches.insert(patch.info.getDataVersion());

    /// All replicas see the same parts, so each of them begins with another one.
    VectorWithMemoryTracking<const SharedMergeTreePartsUpdater::PartState *> parts;
    for (const auto & part : candidates.snapshot->parts)
        if (part.part && part.record->bytes <= max_bytes && !merge_hints.isPostponed(part.record->name, now)
            && !candidates.predicate->getMutations().findMissedAlter(part.info, part.record->metadata_version))
            parts.push_back(&part);
    std::ranges::shuffle(parts, thread_local_rng);

    const SharedMergeTreePartsUpdater::PartState * source = nullptr;
    std::optional<Int64> version;
    for (const auto * part : parts)
    {
        version = candidates.predicate->chooseMutationVersion(
            part->record->name, part->info, patches, (*settings)[MergeTreeSetting::replicated_max_mutations_in_one_entry]);
        if (version)
        {
            source = part;
            break;
        }
    }
    if (!source)
        return {};

    /// The mutation applies these patches, too.
    NameSet patched_columns;
    for (const auto & patch : candidates.snapshot->patches)
    {
        if (patch.info.getDataVersion() <= source->info.getDataVersion() || patch.info.getDataVersion() > *version)
            continue;
        if (!patch.part)
        {
            LOG_DEBUG(log, "The part {} is not mutated now, because the patch part {} is not open yet", source->record->name, patch.record->name);
            return {};
        }
        for (const auto & column : patch.part->getColumns())
            patched_columns.insert(column.name);
    }

    const auto & mutations = candidates.predicate->getMutations();
    const auto metadata_version = res.metadata_snapshot->getMetadataVersion();
    auto passed_over_alter = mutations.findPassedOverAlter(source->info, source->record->metadata_version, *version, metadata_version);
    fiu_do_on(FailPoints::smt_alter_passes_over_mutations, { passed_over_alter = nullptr; });
    if (passed_over_alter)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The part {} with the metadata version {} cannot be mutated to the version {} with the metadata version {}, because the "
            "mutation {} of an ALTER comes later",
            source->record->name, source->record->metadata_version, *version, metadata_version, passed_over_alter->znode_name);

    const bool count_affected_rows = (*settings)[MergeTreeSetting::count_affected_rows_in_mutations];
    /// `REMOVE TTL` waits for the mutations of earlier `ALTER`s, but not for a `MATERIALIZE TTL`. Without any TTL there is nothing to calculate,
    /// and the interpreter would refuse the command, so the part could never pass this mutation.
    const bool has_ttl = res.metadata_snapshot->hasAnyTTL();
    auto commands = std::make_shared<MutationCommands>();
    res.mutation.emplace();
    for (const auto & entry : mutations.getEntriesFor(source->info, *version))
    {
        res.mutation->ids.push_back(entry->znode_name);
        for (size_t i = 0; i < entry->commands.size(); ++i)
        {
            if (!has_ttl && entry->commands[i].type == MutationCommand::MATERIALIZE_TTL)
                continue;
            auto & command = commands->emplace_back(entry->commands[i]);
            if (count_affected_rows)
                command.command_identifier = MutationCommandIdentifier{parse<UInt64>(entry->znode_name), i};
            addDropsOfAutomaticIndexes(entry->commands[i], source->part->getColumns(), *commands);
        }
        if (entry->isAlterMutation())
            res.mutation->alter_version = entry->alter_version;
    }
    addCommandsForDependentData(*res.metadata_snapshot, std::move(patched_columns), *commands);
    res.mutation->commands = std::move(commands);
    res.mutation->source = source->record;

    const auto & record = *source->record;
    res.job.inputs.push_back(record.name);
    res.removed.push_back({record.uid, record.name, record.own_blobs, record.own_bytes, record.deps});

    res.future_part = std::make_shared<FutureMergedMutatedPart>();
    res.future_part->part_info = source->info;
    res.future_part->part_info.mutation = *version;
    res.future_part->parts.push_back(source->part);
    res.future_part->name = source->part->getNewName(res.future_part->part_info);
    res.future_part->part_format = source->part->getFormat();
    res.reserved_space = reserveSpace(record.bytes);
    res.future_part->updatePath(*this, res.reserved_space.get());

    res.attempt = tryStartPart(joined, 'm', {
        MutateTask::TEMP_DIRECTORY_PREFIX + res.future_part->name,
        /// If no row is left, and if nothing changes.
        EMPTY_PART_TMP_PREFIX + res.future_part->name,
        MutateTask::CLONE_DIRECTORY_PREFIX + res.future_part->name});
    /// An earlier job that has lost its session needs a moment to stop.
    if (!res.attempt)
        return {};

    res.job.type = "mutate";
    res.job.uid = res.attempt->uid();
    res.job.target = res.future_part->name;
    res.job.created = time(nullptr);
    try
    {
        res.assignment = tryAssign(candidates, partition_id, res.job);
    }
    catch (Exception & e)
    {
        merge_hints.onFailed(res.job, SharedMergeTreeMergeHints::getTime());
        e.addMessage("while the mutation of {} into {} ({}) was assigned", record.name, res.job.target, res.job.uid);
        throw;
    }
    if (res.assignment)
        LOG_TRACE(log, "Selected the part {} for the mutations {}, the new version is {}", record.name, fmt::join(res.mutation->ids, ", "), *version);
    return res;
}

void StorageSharedMergeTree::onPartMutationFailed(const Strings & ids, const String & part_name) noexcept
{
    try
    {
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        const auto reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        const auto code = getCurrentExceptionCode();
        const auto mutations = updater->getMutations();
        std::lock_guard lock(mutation_statuses_mutex);
        ++mutation_failures;
        for (const auto & id : ids)
        {
            /// It was killed in the meantime.
            if (!mutations->getEntries().contains(id))
                continue;
            auto & status = mutation_statuses[id];
            status.latest_failed_part = part_name;
            status.latest_fail_time = time(nullptr);
            status.latest_fail_reason = reason;
            status.latest_fail_error_code_name = ErrorCodes::getName(code);
            status.latest_failure = mutation_failures;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remember why a mutation has failed");
    }
    mutation_statuses_changed.notify_all();
}

void StorageSharedMergeTree::onPartMutated(const Strings & ids, const String & part_name) noexcept
{
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & id : ids)
    {
        auto it = mutation_statuses.find(id);
        if (it == mutation_statuses.end() || it->second.latest_failed_part != part_name)
            continue;
        it->second.latest_failed_part.clear();
        it->second.latest_fail_time = 0;
        it->second.latest_fail_reason.clear();
        it->second.latest_fail_error_code_name.clear();
    }
}

scope_guard StorageSharedMergeTree::countAffectedRows(const AffectedRowsByMutationCommandsMap & affected_rows)
{
    if (affected_rows.empty())
        return {};

    const auto mutations = updater->getMutations();
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : mutations->getEntries())
    {
        const auto number = parse<UInt64>(id);
        for (auto it = affected_rows.lower_bound({number, 0}); it != affected_rows.end() && it->first.mutation_number == number; ++it)
        {
            auto & counts = mutation_statuses[id].affected_rows_by_command;
            counts.resize(entry->commands.size());
            counts.at(it->first.command_index) += it->second;
        }
    }

    return [this, affected_rows]
    {
        std::lock_guard uncount_lock(mutation_statuses_mutex);
        for (auto & [id, status] : mutation_statuses)
            for (size_t i = 0; i < status.affected_rows_by_command.size(); ++i)
                if (const auto it = affected_rows.find({parse<UInt64>(id), i}); it != affected_rows.end())
                    status.affected_rows_by_command[i] -= std::min(status.affected_rows_by_command[i], it->second);
    };
}

bool StorageSharedMergeTree::forgetMutations(const Strings & ids, const CheckCancelled & check_cancelled)
{
    bool was_removed_by_another = false;
    while (true)
    {
        const auto joined = session->getJoined();
        updater->waitForHead(joined, check_cancelled);
        const auto mutations = updater->getMutations();
        if (!std::ranges::all_of(ids, [&](const auto & id) { return mutations->getEntries().contains(id); }))
            return false;

        const auto fence = session->makeFence(*joined);
        LogEntry entry;
        entry.type = "forget mutation";
        entry.epoch = joined->epoch.epoch;
        entry.id = fence.toString();
        entry.replica = session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.forget_mutations.assign(ids.begin(), ids.end());
        entry.resolved = joined->attempts->getResolved();

        const auto & table = *joined->table;
        const auto commit = table.createAttempt(std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, fence, entry.type);
        Coordination::Requests removals;
        for (const auto & id : ids)
            removals.push_back(zkutil::makeRemoveRequest(table.mutationsPath() + "/" + id, -1));
        const auto result = commit->send(entry, updater->pinFloor(), removals);

        std::optional<Int64> sequence;
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            sequence = committed->sequence;
        else if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
            sequence = waitForOutcome(*joined, entry.type, unknown->error, [&](auto & keeper) { return commit->resolve(keeper); }, check_cancelled);
        else
        {
            const auto & refused = std::get<Refused>(result);
            /// Another replica was faster. Its entry has to be applied here, too, because the caller waits for the position of this replica.
            /// Then the mutation is gone. If it is not, the log knows nothing of the removal.
            if (refused.extra_index && refused.code == Coordination::Error::ZNONODE && !std::exchange(was_removed_by_another, true))
                continue;
            if (refused.reason == Refused::Reason::Replaced)
                recovery->throwReplaced();
            if (refused.reason == Refused::Reason::Epoch)
                updater->handleClosedEpoch(*joined);
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The mutations {} were not removed, because Keeper has refused it at the path {}: {}",
                fmt::join(ids, ", "), refused.path, Coordination::errorMessage(refused.code));
        }
        if (!sequence)
            continue;

        /// When it is applied, every replica stops its running jobs of these mutations.
        updater->acknowledge(*sequence, entry.id, SharedMergeTreePartsUpdater::Durability::Keeper);
        updater->waitForEntry(*sequence, check_cancelled);
        LOG_INFO(log, "Removed the mutations {} with the log entry {}", fmt::join(ids, ", "), *sequence);
        return true;
    }
}

CancellationCode StorageSharedMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::killMutation");
    auto check_cancelled = [&]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };
    /// Readers and merges learn from the mutation of an `ALTER` how to read a part that it has not reached. Without it, a renamed column
    /// would be read as defaults. Once all parts have the new structure, no other one can be added.
    updater->waitForHead(session->getJoined(), check_cancelled);
    const auto snapshot = updater->getSnapshot();
    const auto & entries = snapshot.mutations->getEntries();
    if (const auto it = entries.find(mutation_id); it != entries.end() && it->second->isAlterMutation() && !canForgetBeforeItIsDone(it->second->commands))
    {
        for (const auto & part : snapshot.parts)
            if (part.record->metadata_version < it->second->alter_version)
                throw Exception(ErrorCodes::CANNOT_KILL,
                    "The mutation {} belongs to an ALTER and has not reached the part {} yet. Without it, the values of dropped or renamed "
                    "columns of the part would be lost or come back. Wait until it is done, or detach the part with DETACH PART if the mutation fails each time",
                    mutation_id, part.record->name);
        if (const auto patch = findPatchBefore(snapshot, *it->second))
            throw Exception(ErrorCodes::CANNOT_KILL,
                "The mutation {} belongs to an ALTER, and the lightweight UPDATE of the patch part {} was made before it. Without the mutation, "
                "this UPDATE would be lost for a dropped or renamed column. Run ALTER TABLE ... APPLY PATCHES first", mutation_id, *patch);
    }
    const bool was_there = forgetMutations({mutation_id}, check_cancelled);
    /// Also if it was gone, because an earlier statement can have removed it without being confirmed.
    waitForRecovery(updater->getPosition());
    return was_there ? CancellationCode::CancelSent : CancellationCode::NotFound;
}

bool StorageSharedMergeTree::forgetDoneMutations()
{
    const size_t to_keep = (*getSettings())[MergeTreeSetting::finished_mutations_to_keep];
    auto min_age = min_age_of_forgotten_mutation;
    fiu_do_on(FailPoints::smt_forget_done_mutations_early, { min_age = 0; });

    Strings ids;
    {
        const auto snapshot = updater->getSnapshot();
        const auto & mutations = snapshot.mutations;
        const auto now = time(nullptr);
        std::lock_guard lock(mutation_statuses_mutex);
        VectorWithMemoryTracking<std::pair<String, time_t>> done;
        for (const auto & [id, entry] : mutations->getEntries())
            /// Readers and merges need it for the patches from before it, although it does not change them.
            if (const auto it = mutation_statuses.find(id); it != mutation_statuses.end() && it->second.is_done && !findPatchBefore(snapshot, *entry))
                done.emplace_back(id, it->second.finish_time);
        if (done.size() <= to_keep)
            return false;

        for (const auto & [id, finish_time] : done | std::views::take(std::min(done.size() - to_keep, max_forgotten_mutations_in_entry)))
            if (finish_time + min_age <= now)
                ids.push_back(id);
    }
    if (!ids.empty())
        forgetMutations(ids, [&]
        {
            if (shutdown_called)
                throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
        });
    return true;
}

std::vector<MergeTreeMutationStatus> StorageSharedMergeTree::getMutationsStatus() const
{
    const auto snapshot = updater->getSnapshot();
    MapWithMemoryTracking<String, Names> parts_in_progress;
    {
        std::lock_guard lock(merges_mutex);
        for (const auto * merge : running_merges)
            for (const auto & id : merge->getMutationIDs())
                parts_in_progress[id].push_back(merge->getJob().inputs.front());
    }

    std::vector<MergeTreeMutationStatus> result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : snapshot.mutations->getEntries())
    {
        MergeTreeMutationStatus status;
        VectorWithMemoryTracking<UInt64> affected_rows(entry->commands.size());
        status.id = id;
        status.create_time = entry->create_time;
        status.block_numbers = entry->block_numbers;
        if (const auto it = mutation_statuses.find(id); it != mutation_statuses.end())
        {
            status.is_done = it->second.is_done;
            status.finish_time = it->second.finish_time;
            status.latest_failed_part = it->second.latest_failed_part;
            status.latest_fail_time = it->second.latest_fail_time;
            status.latest_fail_reason = it->second.latest_fail_reason;
            status.latest_fail_error_code_name = it->second.latest_fail_error_code_name;
            std::ranges::copy(it->second.affected_rows_by_command, affected_rows.begin());
        }
        /// Only the ones of this server. A part that was mutated already can still be in the list for a moment.
        if (!status.is_done && parts_in_progress.contains(id))
            status.parts_in_progress_names = parts_in_progress.at(id);
        if (!status.is_done)
            for (const auto & part : snapshot.parts)
                if (const auto it = entry->block_numbers.find(part.info.getPartitionId());
                    it != entry->block_numbers.end()
                        && (part.info.getDataVersion() < it->second
                            || (entry->isAlterMutation() && part.record->metadata_version < entry->alter_version)))
                    status.parts_to_do_names.push_back(part.record->name);

        for (size_t i = 0; i < entry->commands.size(); ++i)
        {
            status.command = entry->commands[i].ast_text;
            status.affected_rows = affected_rows[i];
            result.push_back(status);
        }
    }
    return result;
}

std::map<std::string, MutationCommands> StorageSharedMergeTree::getUnfinishedMutationCommands() const
{
    const auto mutations = updater->getMutations();
    std::map<std::string, MutationCommands> result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : mutations->getEntries())
        if (const auto it = mutation_statuses.find(id); it == mutation_statuses.end() || !it->second.is_done)
            result.emplace(id, entry->commands);
    return result;
}

MutationCounters StorageSharedMergeTree::getMutationCounters() const
{
    const auto mutations = updater->getMutations();
    MutationCounters result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : mutations->getEntries())
        if (const auto it = mutation_statuses.find(id); it == mutation_statuses.end() || !it->second.is_done)
            incrementMutationsCounters(result, entry->commands);
    return result;
}

}
