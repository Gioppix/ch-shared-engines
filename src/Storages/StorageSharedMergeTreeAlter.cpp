#include <Storages/StorageSharedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <DataTypes/NestedUtils.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabaseReplicatedHelpers.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/checkAlterOfDerivedData.h>
#include <Storages/SharedMergeTree/checkColumnsBesideNested.h>
#include <Storages/Statistics/Statistics.h>
#include <base/sleep.h>
#include <Common/assert_cast.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>


/// `ALTER` of a `SharedMergeTree`.

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ASSIGN_ALTER;
    extern const int CORRUPTED_DATA;
    extern const int KEEPER_EXCEPTION;
    extern const int METADATA_MISMATCH;
    extern const int READONLY_SETTING;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_alter_pause_before_commit[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsString disk;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsSeconds shared_merge_tree_orphaned_objects_lifetime;
    extern const MergeTreeSettingsString storage_policy;
}

namespace Setting
{
    extern const SettingsBool allow_nondeterministic_mutations;
    extern const SettingsBool allow_suspicious_primary_key;
    extern const SettingsUInt64 alter_sync;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool materialize_ttl_after_modify;
}

using SharedMergeTree::LogEntry;
using SharedMergeTree::Position;

namespace
{

constexpr UInt64 min_retry_ms = 100;
constexpr UInt64 max_retry_ms = 1000;
constexpr UInt64 definition_retry_ms = 1000;
/// The worker of a `Replicated` database cannot be stopped while it waits here. It tries again later.
constexpr UInt64 max_replay_wait_ms = 10'000;

/// All TTL expressions of the table and of its columns.
Strings getTTLs(const StorageInMemoryMetadata & metadata)
{
    Strings result;
    if (const auto & ttl = metadata.getTableTTLs().definition_ast)
        result.push_back(" " + ttl->formatWithSecretsOneLine());
    for (const auto & [column, ttl] : metadata.getColumns().getColumnTTLs())
        result.push_back(column + " " + ttl->formatWithSecretsOneLine());
    std::ranges::sort(result);
    return result;
}

/// `prepare` puts the column in the place of a subcolumn. But the codec has to be checked with the type of the subcolumn.
AlterCommands getCommandsToValidate(AlterCommands commands)
{
    for (auto & command : commands)
    {
        if (command.subcolumn_name.empty())
            continue;
        command.column_name = Nested::concatenateName(command.column_name, command.subcolumn_name);
        command.subcolumn_name.clear();
    }
    return commands;
}

/// Whether an `ALTER` of an existing column can change which values a mutation reads from it. Only what is listed here cannot, so that
/// nothing is forgotten.
bool canChangeValues(ColumnDescription before, ColumnDescription after)
{
    for (auto * column : {&before, &after})
    {
        column->comment.clear();
        column->codec = nullptr;
        column->subcolumn_codecs = {};
        column->settings.clear();
        column->statistics.clear();
        column->ttl = nullptr;
    }
    /// Two types can be equal and have different names, for example with another time zone.
    return before != after || before.type->getName() != after.type->getName();
}

/// In an `ALTER` that also changes the structure. The comments of columns are a part of what it commits.
bool isLocal(const AlterCommand & command)
{
    return command.isSettingsAlter() || command.type == AlterCommand::COMMENT_TABLE;
}

}

void StorageSharedMergeTree::checkAlterIsPossible(const AlterCommands & commands, ContextPtr query_context) const
{
    /// The history from before could not be recovered, see "Recovery on or off" in `RECOVERY.md`.
    for (const auto & command : commands)
        if (command.settings_changes.tryGet(recovery_setting_name) || command.settings_resets.contains(recovery_setting_name))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The setting `{}` decides only when a table is created whether it can be recovered from the object storage. "
                "To change this, create a new table and copy the rows", recovery_setting_name);

    MergeTreeData::checkAlterIsPossible(commands, query_context);

    const auto old_settings = getSettings();
    const auto old_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);

    auto new_settings = getDefaultSettings();
    StorageInMemoryMetadata new_metadata = *old_metadata;
    /// Otherwise `ADD STATISTICS` would be refused if the column has the same type already by `auto_statistics_types`.
    removeImplicitStatistics(new_metadata.columns);
    commands.apply(new_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets], new_settings.get());
    if (const auto changes = new_metadata.getSettingsChanges())
        new_settings->applyChanges(changes->as<const ASTSetQuery &>().changes, query_context, /*is_loading_from_existing_metadata=*/ true);

    checkDefinition(new_metadata, *new_settings);
    if (hasRecovery() && (*new_settings)[MergeTreeSetting::shared_merge_tree_orphaned_objects_lifetime].totalSeconds()
        != (*old_settings)[MergeTreeSetting::shared_merge_tree_orphaned_objects_lifetime].totalSeconds())
        checkLifetimeWithRecovery(*new_settings);
    SharedMergeTree::checkAlterOfDerivedData(commands, *old_metadata, new_metadata, query_context);
    if ((*old_settings)[MergeTreeSetting::share_nested_offsets])
        SharedMergeTree::checkColumnsBesideNested(commands, *old_metadata, new_metadata);

    /// The disk is a part of the table: all replicas have to use the same object storage. The policy does not count if the table has a `disk`,
    /// see `getStoragePolicy`. Then it can be the default of this server in the new settings only, because loading a table resets it.
    auto get_storage = [](const MergeTreeSettings & settings)
    {
        const auto & disk = settings[MergeTreeSetting::disk];
        return std::make_pair(disk.changed, disk.changed ? disk.value : settings[MergeTreeSetting::storage_policy].value);
    };
    if (get_storage(*new_settings) != get_storage(*old_settings))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not support a change of its storage policy or its disk", getName());

    /// These two are in the structure of the table in Keeper. With another value, this server could not attach the table again.
    if ((*new_settings)[MergeTreeSetting::index_granularity] != (*old_settings)[MergeTreeSetting::index_granularity]
        || (*new_settings)[MergeTreeSetting::index_granularity_bytes] != (*old_settings)[MergeTreeSetting::index_granularity_bytes])
        throw Exception(ErrorCodes::READONLY_SETTING,
            "{} does not support a change of the settings `index_granularity` and `index_granularity_bytes`", getName());
}

void StorageSharedMergeTree::alter(
    const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::alter");
    if (commands.areNonReplicatedAlterCommands())
        alterLocally(commands, query_context, table_lock_holder);
    else
        alterSchema(commands, query_context, table_lock_holder, ddl_guard);
}

bool StorageSharedMergeTree::changesDefinitionInDatabase(const ContextPtr & query_context) const
{
    const auto transaction = query_context->getZooKeeperMetadataTransaction();
    if (!transaction || !transaction->isInitialQuery())
        return false;
    const auto database = getReplicatedDatabase();
    return database && getReplicatedDatabaseZooKeeperPath(database) == transaction->getDatabaseZooKeeperPath();
}

void StorageSharedMergeTree::checkDefinitionInDatabase(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context) const
{
    const auto transaction = query_context->getZooKeeperMetadataTransaction();
    const auto table_id = getStorageID();
    const auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    /// A single shard has missed nothing. If they differ, the table was altered outside of the database, and this statement corrects the definition.
    if (const auto cluster = assert_cast<const DatabaseReplicated &>(*database).tryGetCluster(); cluster && cluster->getShardsInfo().size() == 1)
        return;

    const auto database_path = transaction->getDatabaseZooKeeperPath();
    const auto text = transaction->getZooKeeper()->get(
        zkutil::joinZooKeeperPath(database_path, "metadata", escapeForFileName(table_id.table_name)));
    const auto stored = DatabaseReplicated::parseQueryFromMetadataInZooKeeper(
        getContext(), table_id.database_name, database_path, table_id.table_name, text);
    /// The second look is for texts of an older version, which can have written the same structure in another way.
    if (hasStructure(stored, metadata) || haveSameStructure(stored, database->getCreateTableQuery(table_id.table_name, query_context)))
        return;

    const auto own = stored->clone();
    applyMetadataChangesToCreateQuery(own, metadata, getContext(), /*validate_new_create_query=*/ false);
    throw Exception(ErrorCodes::METADATA_MISMATCH,
        "The table {} has another structure in the shard {} than in the definition of the Replicated database, so the shard has missed an ALTER, "
        "or the table was altered outside of the database. This statement would remove the missed change from the definition, too, and a new shard would never get it. First repeat the missed "
        "ALTER with IF NOT EXISTS or IF EXISTS on a server of a shard that has it. The definition of the database: {}. The one of this shard: {}",
        table_id.getNameForLogs(), getReplicatedDatabaseShardName(database), stored->formatForErrorMessage(), own->formatForErrorMessage());
}

void StorageSharedMergeTree::checkDependencies(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context) const
{
    const auto table_id = getStorageID();
    const auto name = table_id.getQualifiedName();
    const auto definition = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, query_context);
    applyMetadataChangesToCreateQuery(definition, metadata, query_context);
    /// As in `writeDefinition`, where the current database is the one of the server.
    const auto context = getContext();
    const auto referential = getDependenciesFromCreateQuery(context, name, definition, context->getCurrentDatabase()).dependencies;
    const auto loading = getLoadingDependenciesFromCreateQuery(context, name, definition);
    DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(name, referential, loading);
}

void StorageSharedMergeTree::alterLocally(
    const AlterCommands & commands, const ContextPtr & query_context, AlterLockHolder & table_lock_holder)
{
    /// As in `ReplicatedMergeTree`. So this works without Keeper too.
    const auto table_id = getStorageID();
    auto publish = [&](const StorageInMemoryMetadata & metadata, bool run_sanity_checks)
    {
        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(metadata);
        }
        /// The last one, because it also changes what depends on the settings in the metadata.
        changeSettings(metadata.getSettingsChanges(), table_lock_holder, run_sanity_checks);
    };

    /// This replica writes the definition that new replicas of the database get. It must not take a structure back that is newer than the one it
    /// has applied.
    if (changesDefinitionInDatabase(query_context))
    {
        const auto query_status = query_context->getProcessListElementSafe();
        updater->waitForHead(session->getJoined(), [&]
        {
            if (query_status)
                query_status->checkTimeLimit(OverflowMode::THROW);
        });
        const auto current = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        checkDefinitionInDatabase(*current, query_context);
    }

    StorageInMemoryMetadata old_metadata;
    StorageInMemoryMetadata new_metadata;
    bool is_published = false;
    try
    {
        {
            std::lock_guard lock(metadata_mutex);
            const auto old_settings = getSettings();
            const auto current = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
            old_metadata = *current;
            new_metadata = old_metadata;
            removeImplicitStatistics(new_metadata.columns);
            const auto default_settings = getDefaultSettings();
            commands.apply(new_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets], default_settings.get());
            const auto statistics_types = getNewImplicitStatisticsTypes(new_metadata, *old_settings).first;
            addImplicitStatistics(new_metadata.columns, statistics_types);
            checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, query_context);

            is_published = true;
            publish(new_metadata, /*run_sanity_checks=*/ true);
        }
        /// If an `ALTER` of another replica was applied since, `writeDefinition` writes the newer structure after this.
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(
            query_context, table_id, new_metadata, /*validate_new_create_query=*/ true);
    }
    catch (...)
    {
        if (is_published)
        {
            std::lock_guard lock(metadata_mutex);
            const auto current = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
            /// The structure of a newer entry stays.
            if (current->getMetadataVersion() != old_metadata.getMetadataVersion())
            {
                const auto old_changes = old_metadata.getSettingsChanges();
                const auto old_comment = old_metadata.comment;
                old_metadata = *current;
                old_metadata.setComment(old_comment);
                old_metadata.setSettingsChanges(old_changes);
            }
            publish(old_metadata, /*run_sanity_checks=*/ false);
        }
        throw;
    }

    /// What runs in the background uses the new settings at once, and not only when it looks the next time.
    if (!commands.isCommentAlter())
    {
        cleaner->wakeup();
        background_operations_assignee.trigger();
    }
}

void StorageSharedMergeTree::alterSchema(
    const AlterCommands & commands, const ContextPtr & query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard)
{
    const auto & query_settings = query_context->getSettingsRef();
    const auto query_status = query_context->getProcessListElementSafe();
    auto check_cancelled = [&]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    const auto joined = session->getJoined();
    /// Here, so that it is also in the entry if there is nothing to do.
    if (!beginStatement(joined, query_context, check_cancelled))
        return;
    updater->waitForHead(joined, check_cancelled);

    /// The interpreter has checked the commands against the metadata that the query saw first. They must not be applied to another one.
    const auto checked_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false);
    const auto old_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    if (checked_metadata->getMetadataVersion() != old_metadata->getMetadataVersion())
        throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER,
            "The table was altered by another query in the meantime (metadata version {}, but this query was checked against {}). Repeat the query",
            old_metadata->getMetadataVersion(), checked_metadata->getMetadataVersion());
    /// With `enable_shared_storage_snapshot_in_query = 0` the query keeps no metadata, so both are the same, whatever the interpreter has seen.
    /// The commit checks that it is still this version.
    getCommandsToValidate(commands).validate(shared_from_this(), query_context);
    checkAlterIsPossible(commands, query_context);

    /// Both keep that they are prepared.
    auto schema_commands = commands;
    std::erase_if(schema_commands, isLocal);
    auto local_commands = commands;
    std::erase_if(local_commands, std::not_fn(isLocal));

    const auto settings = getSettings();
    const auto default_settings = getDefaultSettings();
    auto new_metadata = std::make_shared<StorageInMemoryMetadata>(*old_metadata);
    /// What depends on the settings of this server is not in Keeper.
    removeImplicitStatistics(new_metadata->columns);
    const auto old_columns = new_metadata->columns.toString(/*include_comments=*/ true);
    schema_commands.apply(*new_metadata, query_context, (*settings)[MergeTreeSetting::share_nested_offsets], default_settings.get());
    if (!query_settings[Setting::allow_suspicious_primary_key] && sortingKeyChanged(old_metadata->sorting_key, new_metadata->sorting_key))
        verifySortingKey(new_metadata->sorting_key);

    const ReplicatedMergeTreeTableMetadata old_text(*this, old_metadata);
    ReplicatedMergeTreeTableMetadata new_text(*this, new_metadata);
    /// No `ALTER` changes these. The text of the primary key would be another one after `MODIFY ORDER BY`, although the key is the same.
    new_text.primary_key = old_text.primary_key;
    new_text.partition_key = old_text.partition_key;
    const Schema schema{
        .metadata = new_text.toString(),
        .columns = new_metadata->columns.toString(/*include_comments=*/ true),
        .version = old_metadata->getMetadataVersion() + 1};

    /// What has to be done with the parts that exist.
    ReplicatedMergeTreeMutationEntry mutation;
    mutation.commands = schema_commands.getMutationCommands(
        *old_metadata, query_settings[Setting::materialize_ttl_after_modify], query_context,
        /*with_alters=*/ false, (*settings)[MergeTreeSetting::share_nested_offsets]);
    for (const auto & column : SharedMergeTree::getColumnsLeftInParts(schema_commands, *old_metadata, *new_metadata))
    {
        auto drop = make_intrusive<ASTAlterCommand>();
        drop->type = ASTAlterCommand::DROP_COLUMN;
        drop->column = drop->children.emplace_back(make_intrusive<ASTIdentifier>(column)).get();
        mutation.commands.push_back(*MutationCommand::parse(*drop, /*parse_alter_commands=*/ true));
    }

    const bool changes_structure = schema.metadata != old_text.toString() || schema.columns != old_columns;
    /// `CLEAR COLUMN` and `CLEAR INDEX`. The mutation of a new structure has to reach every part. Otherwise the parts of the other partitions
    /// could never be detached and attached again, see `tryAttachPart`.
    const bool is_in_partition = !mutation.commands.empty() && std::ranges::all_of(mutation.commands, &MutationCommand::has_partition);
    if (changes_structure && is_in_partition)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "CLEAR ... IN PARTITION cannot be in one ALTER with a change of the structure. Use two statements");

    SharedMergeTreeDatabaseEntry database_entry(query_context, hasRecovery());
    /// For example, `ADD COLUMN IF NOT EXISTS` can have nothing to do.
    std::optional<Int64> entry;
    if (changes_structure || !mutation.commands.empty())
    {
        /// This is what every replica will do with it. Nobody could apply an entry that cannot be read.
        const auto change = getMetadataWithSchema(schema, old_metadata);
        checkDefinition(change.metadata, *settings);
        checkMetadataDoesNotExceedMaxQuerySize(getStorageID(), change.metadata, query_context);
        checkDependencies(change.metadata, query_context);
        if (changesDefinitionInDatabase(query_context))
        {
            checkDefinitionInDatabase(*old_metadata, query_context);
            const auto table_id = getStorageID();
            const auto definition = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, query_context);
            applyMetadataChangesToCreateQuery(definition, change.metadata, query_context);
            database_entry.setDefinition(table_id.table_name, getObjectDefinitionFromCreateQuery(definition));
        }
        /// A mutation is executed with the current structure, and in that a later `ALTER` can have renamed a column, or added a new one with
        /// the name of the one that was dropped. So the mutations of earlier `ALTER`s have to be done, as in the other engines, and an
        /// `ALTER` that needs a mutation itself waits for every other mutation too. One that is done stays done, and the commit checks
        /// that nothing new has come first.
        UInt64 max_wait_for_mutations_ms = query_settings[Setting::lock_acquire_timeout].totalMilliseconds();
        if (isSecondaryDDLReplay(query_context))
            max_wait_for_mutations_ms = std::min(max_wait_for_mutations_ms, max_replay_wait_ms);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(max_wait_for_mutations_ms);
        /// The interpreter has done it too, but with the mutations that this replica knew then. An `UPDATE` that reads a column would never
        /// end after the column was dropped, for example an `ALIAS`.
        auto check_mutations = [&]
        {
            const auto unfinished = getUnfinishedMutationCommands();
            for (const auto & command : schema_commands)
                checkDropOrRenameCommandDoesntAffectInProgressMutations(command, unfinished, query_context);
            checkAlterDoesntReorderInProgressMutationReads(schema_commands, unfinished, *old_metadata, change.metadata, query_context);
        };
        if (mutation.commands.empty())
        {
            /// A part that is older than a column has no values for it, and each job calculates them with the expression of its own time. So a
            /// `DELETE WHERE c = 5` would keep its rows if the default of `c` changed before it ran. This can also happen through another column
            /// whose expression reads this one, so no mutation is left out. The same with a type that changes without a mutation: the default of
            /// an `Enum` is its lowest value, and `toHour` depends on the time zone.
            const bool changes_values = std::ranges::any_of(old_metadata->columns, [&](const auto & column)
            {
                const auto * changed = change.metadata.columns.tryGet(column.name);
                return changed && canChangeValues(column, *changed);
            });
            /// Again if there is a new mutation.
            auto wait_and_check = [&]
            {
                waitForMutationsBeforeAlter(/*only_of_alters=*/ !changes_values, deadline, check_cancelled);
                check_mutations();
            };
            entry = commitAlter(joined, schema, wait_and_check, database_entry, check_cancelled);
        }
        else
        {
            if (!query_settings[Setting::allow_nondeterministic_mutations])
                if (const auto column = MutationsInterpreter::findNonDeterministicVirtualColumn(
                        shared_from_this(), mutation.commands, query_context, std::make_shared<StorageInMemoryMetadata>(change.metadata)))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The ALTER may rebuild a projection that reads the virtual column '{}', which is not deterministic. "
                        "See the setting allow_nondeterministic_mutations", *column);

            delayMutationOrThrowIfNeeded(nullptr, query_context);
            mutation.source_replica = session->getIdentity().replica;
            resolvePartitionIdsOfScopedCommands(mutation.commands, query_context);
            if (is_in_partition)
            {
                /// It changes values and not the structure, like an `UPDATE`. But an unfinished `UPDATE` of the same column would win if it
                /// is applied while reading.
                auto check_earlier = [&]
                {
                    check_mutations();
                    return false;
                };
                entry = commitMutation(
                    mutation, /*schema=*/ nullptr, schema.version - 1, check_earlier, database_entry, query_context, check_cancelled);
            }
            else
            {
                mutation.alter_version = schema.version;
                /// A job of an earlier mutation would run with the new structure, but without the commands of this mutation. It would take a
                /// renamed column for one that was dropped.
                auto wait_for_mutations = [&] { return waitForMutationsBeforeAlter(/*only_of_alters=*/ false, deadline, check_cancelled); };
                entry = commitMutation(
                    mutation, &schema, schema.version - 1, wait_for_mutations, database_entry, query_context, check_cancelled);
            }
        }
    }

    try
    {
        if (!local_commands.empty())
        {
            /// They can name a new column.
            if (entry)
                updater->waitForEntry(*entry, check_cancelled);
            alterLocally(local_commands, query_context, table_lock_holder);
        }

        /// `writeDefinition` needs the guard, and other statements do not have to wait for the rest.
        table_lock_holder.unlock();
        ddl_guard.reset();
        if (!entry)
        {
            SharedMergeTreeDatabaseEntry::markWithoutCommit(query_context->getOnClusterEntry(), *session);
            /// An earlier statement can have done everything without being confirmed.
            if (const auto transaction = query_context->getZooKeeperMetadataTransaction())
                commitBeforeReport(transaction);
            else
                waitForRecovery(updater->getPosition());
            return;
        }

        updater->waitForEntry(*entry, check_cancelled);
        if (!finishStatement(database_entry, *entry, query_context))
            return;
        const auto alter_sync = query_settings[Setting::alter_sync].value;
        if (alter_sync)
        {
            std::unique_lock lock(metadata_mutex);
            const auto generation = schema_generation;
            while (written_generation < generation)
            {
                check_cancelled();
                definition_written.wait_for(lock, std::chrono::milliseconds(definition_retry_ms));
            }
        }
        if (!mutation.commands.empty())
            waitForDoneMutation(mutation.znode_name, alter_sync, check_cancelled);
        else if (alter_sync == 2)
            waitForActiveReplicas(*entry, check_cancelled);
    }
    catch (Exception & e)
    {
        if (entry)
            e.addMessage("The ALTER was committed nevertheless, as the log entry {}", *entry);
        throw;
    }
}

Int64 StorageSharedMergeTree::commitAlter(
    const SharedMergeTreeSession::JoinedPtr & joined, const Schema & schema, const CheckMutations & check_mutations,
    SharedMergeTreeDatabaseEntry & database_entry, const CheckCancelled & check_cancelled)
{
    while (true)
    {
        check_cancelled();
        const auto & table = *joined->table;
        const auto view = table.readMutations(*joined->keeper);
        /// The replica knows all mutations of `view` after this. With a newer one, the commit is refused.
        updater->waitForHead(joined, check_cancelled);
        check_mutations();

        const auto fence = session->makeFence(*joined);
        LogEntry entry;
        entry.type = "alter";
        entry.epoch = joined->epoch.epoch;
        entry.id = fence.toString();
        entry.replica = session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.metadata = schema.metadata;
        entry.columns = schema.columns;
        entry.metadata_version = schema.version;
        entry.resolved = joined->attempts->getResolved();

        const auto commit = table.createAttempt(std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, fence, entry.type);
        FailPointInjection::pauseFailPoint(FailPoints::smt_alter_pause_before_commit);
        Coordination::Requests extra{
            zkutil::makeSetRequest(table.metadataPath(), schema.metadata, schema.version - 1),
            zkutil::makeSetRequest(table.columnsPath(), schema.columns, -1),
            zkutil::makeCheckRequest(table.mutationsPath(), view.version)};
        const auto & database_requests = database_entry.getRequests(*joined);
        extra.insert(extra.end(), database_requests.begin(), database_requests.end());
        const auto result = commit->send(entry, updater->pinFloor(), extra);

        auto finish = [&](Int64 sequence)
        {
            updater->acknowledge(sequence, entry.id, SharedMergeTreePartsUpdater::Durability::Keeper);
            LOG_INFO(log, "Altered the table to the metadata version {} with the log entry {}", schema.version, sequence);
            return sequence;
        };

        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            return finish(committed->sequence);

        if (const auto * refused = std::get_if<SharedMergeTreeKeeper::Refused>(&result))
        {
            if (refused->extra_index == 0 && refused->code == Coordination::Error::ZBADVERSION)
                throw Exception(ErrorCodes::CANNOT_ASSIGN_ALTER, "Another ALTER of the table was faster. Repeat the query");
            if (refused->extra_index == 2 && refused->code == Coordination::Error::ZBADVERSION)
            {
                LOG_DEBUG(log, "There is a new mutation, checking the ALTER again");
                continue;
            }
            if (refused->reason == SharedMergeTreeKeeper::Refused::Reason::Replaced)
                recovery->throwReplaced();
            if (refused->reason == SharedMergeTreeKeeper::Refused::Reason::Epoch)
            {
                updater->handleClosedEpoch(*joined);
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "The table was not altered, because the replica has lost its epoch {}", joined->epoch.epoch);
            }
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The table was not altered, because Keeper has refused it at the path {}: {}",
                refused->path, Coordination::errorMessage(refused->code));
        }

        const auto & error = std::get<SharedMergeTreeKeeper::Unknown>(result).error;
        if (const auto sequence = waitForOutcome(*joined, entry.type, error, [&](auto & keeper) { return commit->resolve(keeper); }, check_cancelled))
            return finish(*sequence);
        throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The table was not altered, because the request to Keeper has failed: {}",
            getExceptionMessage(error, /*with_stacktrace=*/ false));
    }
}

std::optional<Int64> StorageSharedMergeTree::waitForOutcome(
    const SharedMergeTreeSession::Joined & joined, const String & type, const std::exception_ptr & error, const ResolveCommit & resolve,
    const CheckCancelled & check_cancelled) const
{
    const auto message = getExceptionMessage(error, /*with_stacktrace=*/ false);
    LOG_INFO(log, "The reply to the commit of a log entry of the type '{}' was lost: {}", type, message);
    for (UInt64 retry_ms = min_retry_ms;; retry_ms = std::min(2 * retry_ms, max_retry_ms))
    {
        try
        {
            check_cancelled();
            const auto current = session->tryGetJoined();
            /// After another join, nobody can prove anything about the old epoch any more.
            if (current && current->epoch.epoch != joined.epoch.epoch)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The replica has lost its epoch {}", joined.epoch.epoch);
            if (current)
                return resolve(*current->keeper);
        }
        catch (const Coordination::Exception &)
        {
            tryLogCurrentException(log, fmt::format("Still unknown whether the log entry of the type '{}' was committed", type), LogsLevel::information);
        }
        catch (...)
        {
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Unknown whether the statement was executed (log entry of the type '{}'), because the reply of Keeper was lost: {}. "
                "It is not asked any more: {}",
                type, message, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        }
        sleepForMilliseconds(retry_ms);
    }
}

void StorageSharedMergeTree::waitForActiveReplicas(Int64 entry, const CheckCancelled & check_cancelled) const
{
    while (true)
    {
        check_cancelled();
        const auto joined = session->getJoined();
        const auto & table = *joined->table;
        const auto epochs = joined->keeper->getChildren(zkutil::parentZooKeeperPath(table.epochPath(joined->epoch.epoch)));

        Strings paths;
        for (const auto & epoch : epochs)
        {
            paths.push_back(table.activePath(epoch));
            paths.push_back(table.positionPath(epoch));
        }
        /// A replica that is gone, or has no session at the moment, is not waited for.
        std::optional<String> waits_for;
        auto nodes = joined->keeper->tryGet(paths);
        for (size_t i = 0; i < paths.size() && !waits_for; i += 2)
            if (nodes[i].error == Coordination::Error::ZOK && nodes[i + 1].error == Coordination::Error::ZOK
                && SharedMergeTree::parseRecord<Position>(nodes[i + 1].data).applied < entry)
                waits_for = paths[i + 1];
        if (!waits_for)
            return;

        /// The watch fires when the position is written or removed. If it was written since, there is no need to wait.
        const auto event = std::make_shared<Poco::Event>();
        String data;
        if (joined->keeper->tryGet(*waits_for, data, /*stat=*/ nullptr, event)
            && SharedMergeTree::parseRecord<Position>(data).applied < entry)
            event->tryWait(max_retry_ms);
    }
}

StorageSharedMergeTree::SchemaChange StorageSharedMergeTree::getMetadataWithSchema(
    const Schema & schema, const StorageMetadataPtr & current) const
{
    const auto columns = ColumnsDescription::parse(schema.columns);
    const auto metadata = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        schema.metadata, columns, current->add_minmax_index_for_numeric_columns, current->add_minmax_index_for_string_columns, getContext());
    const auto diff = ReplicatedMergeTreeTableMetadata(*this, current).checkAndFindDiff(
        metadata, current->columns, current->virtuals, getStorageID().getNameForLogs(), getContext());

    auto current_columns = current->columns;
    removeImplicitStatistics(current_columns);

    SchemaChange result{
        .metadata = diff.getNewMetadata(columns, current->virtuals, getContext(), *current),
        .has_changed = !diff.empty() || columns != current_columns};
    result.metadata.setMetadataVersion(schema.version);
    const auto statistics_types = getNewImplicitStatisticsTypes(result.metadata, *getSettings()).first;
    addImplicitStatistics(result.metadata.columns, statistics_types);
    return result;
}

void StorageSharedMergeTree::takeSettingsAndComments(const ASTPtr & create_query, const ContextPtr & query_context)
{
    const auto & create = create_query->as<const ASTCreateQuery &>();
    const auto current = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    const auto get_text = [](const IAST * comment) { return comment ? comment->as<const ASTLiteral &>().value.safeGet<String>() : String{}; };

    AlterCommands commands;
    if (const auto comment = get_text(create.comment); comment != current->comment)
    {
        auto & command = commands.emplace_back();
        command.type = AlterCommand::COMMENT_TABLE;
        command.comment = comment;
    }
    for (const auto & child : create.columns_list->columns->children)
    {
        const auto & declaration = child->as<const ASTColumnDeclaration &>();
        const auto comment = get_text(declaration.getComment().get());
        const auto * column = current->columns.tryGet(declaration.name);
        if (!column || column->comment == comment)
            continue;
        auto & command = commands.emplace_back();
        command.type = AlterCommand::COMMENT_COLUMN;
        command.column_name = declaration.name;
        command.comment = comment;
    }

    /// No `ALTER` can change these, see `checkAlterIsPossible`.
    const std::array<std::string_view, 5> fixed{
        "storage_policy", "disk", "index_granularity", "index_granularity_bytes", recovery_setting_name};
    const auto own_settings = current->getSettingsChanges();
    const auto & own = own_settings ? own_settings->as<const ASTSetQuery &>().changes : SettingsChanges{};
    const auto & stored = create.storage && create.storage->settings ? create.storage->settings->changes : SettingsChanges{};
    AlterCommand modify;
    modify.type = AlterCommand::MODIFY_SETTING;
    for (const auto & change : stored)
        if (const auto * value = own.tryGet(change.name); !std::ranges::contains(fixed, change.name) && (!value || *value != change.value))
            modify.settings_changes.push_back(change);
    if (!modify.settings_changes.empty())
        commands.push_back(std::move(modify));
    AlterCommand reset;
    reset.type = AlterCommand::RESET_SETTING;
    for (const auto & change : own)
        if (!std::ranges::contains(fixed, change.name) && !stored.tryGet(change.name))
            reset.settings_resets.insert(change.name);
    if (!reset.settings_resets.empty())
        commands.push_back(std::move(reset));

    if (commands.empty())
        return;
    LOG_INFO(log, "Takes {} changes of settings and comments from the definition in the database, because this replica has skipped them", commands.size());
    const auto timeout = query_context->getSettingsRef()[Setting::lock_acquire_timeout];
    const auto ddl_guard = DatabaseCatalog::instance().getDDLGuardForStorage(shared_from_this(), timeout);
    if (!ddl_guard)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Another statement is changing the table for too long");
    auto table_lock_holder = lockForAlter(timeout);
    commands.prepare(*current, (*getSettings())[MergeTreeSetting::share_nested_offsets]);
    checkAlterIsPossible(commands, query_context);
    alterLocally(commands, query_context, table_lock_holder);
}

bool StorageSharedMergeTree::updateFromReplicatedDefinition(
    const ASTPtr & create_query, const ContextPtr & query_context, UInt64 timeout_ms, const std::function<void()> & check_stopped)
{
    const auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::updateFromReplicatedDefinition");
    /// Right after a start, the table can still have the structure of its file. The comment of a column that it does not know yet would be lost.
    repeatInSession(timeout_ms, check_stopped, [&](const auto & joined, const auto & check) { updater->waitForHead(joined, check); });
    takeSettingsAndComments(create_query, query_context);
    const auto current = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    return hasStructure(create_query, *current);
}

void StorageSharedMergeTree::checkSchema(const Schema & schema) const
{
    const auto current = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    getMetadataWithSchema(schema, current);
}

void StorageSharedMergeTree::applySchema(const Schema & schema, bool is_new)
{
    {
        std::lock_guard lock(metadata_mutex);
        const auto current = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
        const auto version = current->getMetadataVersion();
        /// The structure was applied before, but the rest of the entry has failed.
        if (is_new && schema.version == version)
            return;
        if (is_new && schema.version != version + 1)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "An ALTER to the metadata version {} follows the version {}", schema.version, version);

        auto change = getMetadataWithSchema(schema, current);
        if (!is_new && !change.has_changed)
        {
            /// Otherwise each restart would undo the comments that were changed only on this server.
            if (schema.version != version)
            {
                change.metadata = *current;
                change.metadata.setMetadataVersion(schema.version);
                setInMemoryMetadata(change.metadata);
            }
            return;
        }

        /// It was checked by whoever has written it. A replica must not refuse it because of its own settings. Or because the sorting key has
        /// got a column that is not new: a recovered table is back at the key before the `ALTER` that was lost.
        auto previous = *current;
        previous.sorting_key = change.metadata.sorting_key;
        setPropertiesAndResetSerializationHints(change.metadata, previous, /*attach=*/ true);
        ++schema_generation;
        LOG_INFO(log, "Changed the metadata version from {} to {}", version, schema.version);
    }
    definition_task->schedule();
}

void StorageSharedMergeTree::writeDefinition()
{
    {
        std::lock_guard lock(metadata_mutex);
        if (written_generation == schema_generation)
            return;
    }

    try
    {
        /// A `Replicated` database keeps the checksum of all definitions of this server in Keeper. With another one it would take this replica
        /// for a lost one at the next start. So it has to be corrected together with the definition, but only while the worker of the database
        /// has a session. This task must not wait for that with the guard in its hands.
        auto can_be_written = [this]
        {
            return DatabaseCatalog::instance().getDatabase(getStorageID().database_name)->canExecuteReplicatedMetadataAlter();
        };
        const auto guard = !can_be_written() ? nullptr : DatabaseCatalog::instance().tryGetDDLGuardForStorage(
            shared_from_this(), (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations],
            [this] { return !shutdown_called; });
        if (guard && can_be_written())
        {
            StorageInMemoryMetadata metadata;
            UInt64 generation = 0;
            {
                std::lock_guard lock(metadata_mutex);
                const auto current = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
                metadata = *current;
                generation = schema_generation;
            }
            const auto table_id = getStorageID();
            const auto database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
            auto context = getContext();
            if (database->getEngineName() == "Replicated")
            {
                auto database_context = Context::createCopy(context);
                database_context->makeQueryContext();
                database_context->initZooKeeperMetadataTransaction(std::make_shared<ZooKeeperMetadataTransaction>(
                    context->getDefaultOrAuxiliaryZooKeeper(getReplicatedDatabaseZooKeeperName(database)),
                    getReplicatedDatabaseZooKeeperPath(database), /*is_initial_query_=*/ false, /*task_path_=*/ ""));
                context = database_context;
            }
            database->alterTable(context, table_id, metadata, /*validate_new_create_query=*/ false);
            {
                std::lock_guard lock(metadata_mutex);
                written_generation = generation;
            }
            definition_written.notify_all();
            return;
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot write the definition of the table after an ALTER");
    }
    /// After `shutdown` this does nothing. The next start takes the structure from Keeper again.
    definition_task->scheduleAfter(definition_retry_ms);
}

StorageSharedMergeTree::ChangedStructure StorageSharedMergeTree::getChangedStructure(
    const SharedMergeTreeSession::JoinedPtr & joined, const StorageInMemoryMetadata & written_with, const CheckCancelled & check_cancelled)
{
    updater->waitForHead(joined, check_cancelled);
    /// In this order, because the updater shows a mutation before the structure of its `ALTER`.
    const auto current = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    ChangedStructure result{.metadata = current, .alters = {}};
    auto alters = updater->getMutations()->getCommandsOfAlters(written_with.getMetadataVersion(), result.metadata->getMetadataVersion());
    /// But `activate` shows the structure first. If it had run between the two lines above, an `ALTER` could be missing here unnoticed.
    updater->checkCurrent(joined);
    if (!alters)
        throw Exception(ErrorCodes::METADATA_MISMATCH,
            "Columns of the table were changed during the insert, and the mutation that did it is not known any more. Repeat the query");

    /// The commands decide, and not the difference of the structures: after `DROP COLUMN c` and `ADD COLUMN c` they are equal, but readers
    /// apply the mutation of the first one to every part that was written before it. And the mutation itself never reaches this part, because
    /// its block number is higher.
    /// Without any, the part is as good as every older one, except that nobody would apply a new TTL to it, and rows can have been removed by
    /// the old one.
    if (!alters->empty() || getTTLs(written_with) != getTTLs(*result.metadata))
        result.alters = std::move(alters);
    return result;
}

}
