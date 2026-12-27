#include <Storages/StorageSharedMergeTree.h>

#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/Statistics/Statistics.h>
#include <Common/Exception.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


/// `ALTER` of a `SharedMergeTree`.

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int READONLY_SETTING;
    extern const int SUPPORT_IS_DISABLED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsString disk;
    extern const MergeTreeSettingsUInt64 index_granularity;
    extern const MergeTreeSettingsUInt64 index_granularity_bytes;
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsString storage_policy;
}

void StorageSharedMergeTree::checkAlterIsPossible(const AlterCommands & commands, ContextPtr query_context) const
{
    /// The history from before could not be recovered, see "Recovery on or off" in `RECOVERY.md`.
    for (const auto & command : commands)
        if (command.settings_changes.tryGet(recovery_setting_name) || command.settings_resets.contains(recovery_setting_name))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The setting `{}` decides only when a table is created whether it can be recovered from the object storage. "
                "To change this, create a new table and copy the rows", recovery_setting_name);

    if (!commands.areNonReplicatedAlterCommands())
        throwNotImplemented("ALTER, except of settings and comments,");

    MergeTreeData::checkAlterIsPossible(commands, query_context);

    const auto old_settings = getSettings();
    auto new_settings = getDefaultSettings();
    const auto old_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    StorageInMemoryMetadata new_metadata = *old_metadata;
    commands.apply(new_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets], new_settings.get());
    if (const auto changes = new_metadata.getSettingsChanges())
        new_settings->applyChanges(changes->as<const ASTSetQuery &>().changes, query_context, /*is_loading_from_existing_metadata=*/ true);

    checkDefinition(new_metadata, *new_settings);

    /// The disk is a part of the table: all replicas have to use the same object storage.
    if ((*new_settings)[MergeTreeSetting::storage_policy].value != (*old_settings)[MergeTreeSetting::storage_policy].value
        || (*new_settings)[MergeTreeSetting::disk].value != (*old_settings)[MergeTreeSetting::disk].value)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not support a change of its storage policy or its disk", getName());

    /// These two are in the structure of the table in Keeper. With another value, this server could not attach the table again.
    if ((*new_settings)[MergeTreeSetting::index_granularity] != (*old_settings)[MergeTreeSetting::index_granularity]
        || (*new_settings)[MergeTreeSetting::index_granularity_bytes] != (*old_settings)[MergeTreeSetting::index_granularity_bytes])
        throw Exception(ErrorCodes::READONLY_SETTING,
            "{} does not support a change of the settings `index_granularity` and `index_granularity_bytes`", getName());
}

void StorageSharedMergeTree::alter(
    const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & /*ddl_guard*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::alter");

    /// Settings and comments belong to this server only, as in `ReplicatedMergeTree`. So this works without Keeper too.
    if (!commands.areNonReplicatedAlterCommands())
        throwNotImplemented("ALTER, except of settings and comments,");

    const auto table_id = getStorageID();
    const auto old_settings = getSettings();
    const auto old_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    StorageInMemoryMetadata new_metadata = *old_metadata;

    removeImplicitStatistics(new_metadata.columns);
    const auto default_settings = getDefaultSettings();
    commands.apply(new_metadata, query_context, (*old_settings)[MergeTreeSetting::share_nested_offsets], default_settings.get());
    const auto statistics_types = getNewImplicitStatisticsTypes(new_metadata, *old_settings).first;
    addImplicitStatistics(new_metadata.columns, statistics_types);
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, query_context);

    auto publish = [&](const StorageInMemoryMetadata & metadata, bool run_sanity_checks)
    {
        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
            setInMemoryMetadata(metadata);
        }
        /// The last one, because it also changes what depends on the settings in the metadata.
        changeSettings(metadata.getSettingsChanges(), table_lock_holder, run_sanity_checks);
    };

    try
    {
        publish(new_metadata, /*run_sanity_checks=*/ true);
        DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(
            query_context, table_id, new_metadata, /*validate_new_create_query=*/ true);
    }
    catch (...)
    {
        publish(*old_metadata, /*run_sanity_checks=*/ false);
        throw;
    }

    /// What runs in the background uses the new settings at once, and not only when it looks the next time.
    if (!commands.isCommentAlter())
    {
        cleaner->wakeup();
        background_operations_assignee.trigger();
    }
}

}
