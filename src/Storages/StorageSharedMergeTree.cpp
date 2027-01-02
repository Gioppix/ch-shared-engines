#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/StorageSharedMergeTree.h>

#include <Backups/RestorerFromBackup.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabaseReplicatedHelpers.h>
#include <Databases/IDatabase.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Memory/MetadataStorageFromMemory.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/StoragePolicy.h>
#include <IO/ReadSettings.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTCreateQuery.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/DropBlockedException.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQueue.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/MergeTree/checkProjectionContents.h>
#include <Storages/PartitionCommands.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeGarbageReader.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRestore.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/SharedMergeTree/getAttachQuery.h>
#include <Storages/SharedMergeTree/getTTLHashes.h>
#include <Storages/SharedMergeTree/releaseLostTables.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTablesCleaner.h>
#include <Storages/SharedMergeTree/UncertainInserts.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfileEventsScope.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/DateLUTImpl.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/formatReadable.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/EnumReflection.h>
#include <base/getFQDNOrHostName.h>

#include <boost/algorithm/string/case_conv.hpp>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeSmallFilesLeftOutOfLongLog;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int AZURE_BLOB_STORAGE_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int S3_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_WAS_NOT_DROPPED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsSeconds shared_merge_tree_dropped_parts_lifetime;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_bytes_of_small_files_in_log;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_log_entries;
    extern const MergeTreeSettingsSeconds shared_merge_tree_orphaned_objects_lifetime;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_recovery_period_seconds;
    extern const MergeTreeSettingsBool table_disk;
    extern const MergeTreeSettingsBool table_readonly;
}

namespace FailPoints
{
    extern const char smt_lose_part_object[];
    extern const char smt_open_part_fail[];
    extern const char smt_select_pause_before_read[];
    extern const char smt_snapshot_pause_after_parts[];
    extern const char smt_snapshot_pause_before_parts[];
    extern const char smt_write_part_object_twice[];
}

namespace ServerSetting
{
    extern const ServerSettingsString shared_merge_tree_root_path;
}

namespace Setting
{
    extern const SettingsBool check_query_verify_projection_deleted_rows;
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsUInt64 select_sequential_consistency;
}

using namespace SharedMergeTree;

namespace
{

/// The number of key prefixes over which the objects of a new table are spread.
constexpr UInt64 shards_of_new_table = 16;
/// The shutdown of a server must not take long because of commits whose outcome is unknown.
constexpr UInt64 max_resolve_on_shutdown_ms = 3000;
/// Much longer than the few requests to the object storage need.
constexpr UInt64 max_wait_for_proof_ms = 30'000;

struct PartValidationTasks final : public IStorage::DataValidationTasksBase
{
    PartValidationTasks(MergeTreeData::DataPartsVector parts_, ContextPtr context_) : parts(std::move(parts_)), context(std::move(context_)) {}

    size_t size() const override { return parts.size() - std::min(next.load(), parts.size()); }

    const MergeTreeData::DataPartsVector parts;
    const ContextPtr context;
    std::atomic<size_t> next = 0;
};

/// For a function that does not get the context of the query.
std::function<void()> getCheckCancelled()
{
    const auto query_context = CurrentThread::tryGetQueryContext();
    return [query_status = query_context ? query_context->getProcessListElementSafe() : nullptr]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
    };
}

SharedMergeTreeSession::Identity getIdentity(const TableZnodeInfo & info, const StorageID & table_id, const ContextPtr & context)
{
    return {
        .zookeeper_name = info.zookeeper_name,
        .table_path = info.path,
        .root = context->getServerSettings()[ServerSetting::shared_merge_tree_root_path],
        .replica = info.replica_name,
        .server = getHexUIntLowercase(ServerUUID::get().toUnderType()),
        .table_uuid = getHexUIntLowercase(table_id.uuid.toUnderType()),
        .host = getFQDNOrHostName(),
        .data_directory = SharedMergeTreeSession::getDataDirectoryID(context->getPath()),
    };
}

}

StorageSharedMergeTree::StorageSharedMergeTree(
    const TableZnodeInfo & zookeeper_info_,
    LoadingStrictnessLevel mode,
    const StorageID & table_id_,
    const String & relative_data_path_,
    const StorageInMemoryMetadata & metadata_,
    ContextMutablePtr context_,
    const MergingParams & merging_params_,
    std::unique_ptr<MergeTreeSettings> settings_,
    const ZooKeeperRetriesInfo & create_query_zookeeper_retries_info,
    const String & create_query_without_secrets_,
    const ZooKeeperMetadataTransactionPtr & database_transaction,
    bool is_filled_by_create)
    : MergeTreeData(
        table_id_,
        metadata_,
        context_,
        /*date_column_name=*/ "",
        merging_params_,
        std::move(settings_),
        /*require_part_metadata=*/ true,
        mode)
    , zookeeper_info(zookeeper_info_)
    , create_query_without_secrets(create_query_without_secrets_)
    , loading_mode(mode)
    , writer(*this)
    , merger_mutator(*this)
{
    if (isFreshDefinition(mode))
        checkDefinition(metadata_, *getSettings());

    initializeOverlay(relative_data_path_);

    /// The tree of files is always empty here. If this file was missing, it would be written to object storage.
    overlay_disk->createDirectories(relative_data_path_);
    auto tx = overlay_disk->getMetadataStorage()->createTransaction();
    tx->writeInlineDataToFile(
        (std::filesystem::path(relative_data_path_) / FORMAT_VERSION_FILE_NAME).string(),
        toString(MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING.toUnderType()));
    tx->commit(NoCommitOptions{});

    initializeDirectoriesAndFormatVersion(relative_data_path_, /*attach=*/ true, /*date_column_name=*/ "");
    loadDataParts(/*skip_sanity_checks=*/ false, /*expected_parts=*/ {});

    definition_task = getContext()->getSchedulePool()->createTask(
        table_id_, table_id_.getFullTableName() + " (StorageSharedMergeTree, definition)", [this] { writeDefinition(); });
    definition_task->deactivate();
    mutations_task = getContext()->getSchedulePool()->createTask(
        table_id_, table_id_.getFullTableName() + " (StorageSharedMergeTree, mutations)", [this] { runMutationsTask(); });
    mutations_task->deactivate();
    cleaner = std::make_unique<SharedMergeTreeCleaner>(*this, table_id_, getContext());
    recovery = std::make_unique<SharedMergeTreeRecovery>(*this, table_id_, getContext());
    new_parts_loader = std::make_unique<SharedMergeTreeNewPartsLoader>(*this, overlay_disk, log.load());
    updater = std::make_unique<SharedMergeTreePartsUpdater>(*this, table_id_, getContext());
    session = std::make_unique<SharedMergeTreeSession>(
        getContext(), table_id_, getIdentity(zookeeper_info, table_id_, getContext()),
        SharedMergeTreeSession::Callbacks
        {
            .check_table = [this](const auto & table, auto check) { checkTable(table, check); },
            .check_object_storage = [this](const auto & table) { checkObjectStorage(table); },
            .get_recovery_objects = [this](const auto & incarnation) { return getRecoveryObjects(incarnation); },
            .get_recovery_index = [this](const auto & path) { return getRecoveryIndex(path); },
            .check_recovery = [this](auto & keeper, const auto & table, Int64 marker_czxid)
            {
                return recovery->check(keeper, table, marker_czxid);
            },
            .prove_keeper = [this](const auto & keeper, const auto & table, const auto & check_cancelled)
            {
                return proveKeeper(keeper, table, check_cancelled);
            },
            .wait_for_recovery = [this](const auto & check_cancelled)
            {
                if (const auto position = updater->getPosition(); position > SharedMergeTreeRecovery::first_join_entry)
                    recovery->waitForEntry(position, check_cancelled);
            },
            .finish_recovery = [this](const auto & keeper, const auto & opened, const auto & check_cancelled)
            {
                return recovery->finishDroppedTable(keeper, *opened.table, opened.marker_czxid, check_cancelled);
            },
            .has_recovery_problem = [this] { return recovery->hasProblem(); },
            .find_foreign_deletion = [this](const auto & joined) { return recovery->findForeignDeletion(joined, getCheckCancelled()); },
            .load = [this](const auto & joined) { return updater->load(joined); },
            .activate = [this](const auto & joined) { updater->activate(joined); },
            .resume = [this](const auto & joined) { return updater->resume(joined); },
            .wake = [this]
            {
                mutations_task->schedule();
                /// While there is no session, a table waits longer and longer between two looks for a merge, up to 10 minutes.
                background_operations_assignee.trigger();
            },
            .get_max_log_entries = [this] { return getMaxLogEntries(); },
            .find_lost_entries = [this](auto & keeper, const auto & table) { return updater->findLostEntries(keeper, table); },
            .deactivate = [this](bool can_read) { updater->deactivate(can_read); },
            .check_database_replica = [this]
            {
                const auto database = getReplicatedDatabase();
                if (!database)
                    return;
                if (isReplicatedDatabaseReplicaRegistered(database))
                    return;
                const auto name = DatabaseReplicated::getFullReplicaName(
                    getReplicatedDatabaseShardName(database), getReplicatedDatabaseReplicaName(database));
                const auto path = zkutil::joinZooKeeperPath(getReplicatedDatabaseZooKeeperPath(database), "replicas", name);
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "This server is not registered in the Replicated database {} any more: the node {} in Keeper is missing, is marked as "
                    "dropped, or belongs to another database. Otherwise a DROP TABLE on another server would not reach this table, and its "
                    "data would stay for ever. If the node is marked, let SYSTEM DROP DATABASE REPLICA finish on another server. "
                    "Then use SYSTEM RESTORE DATABASE REPLICA {} first",
                    backQuoteIfNeed(database->getDatabaseName()), path, backQuoteIfNeed(database->getDatabaseName()));
            },
            .get_database_replica = [this]() -> std::optional<DatabaseReplica>
            {
                const auto database = getReplicatedDatabase();
                if (!database)
                    return {};
                return DatabaseReplica{
                    .path = getReplicatedDatabaseZooKeeperPath(database),
                    .shard = getReplicatedDatabaseShardName(database),
                    .replica = getReplicatedDatabaseReplicaName(database)};
            },
        });

    /// Before the definition is written on this server: `ATTACH` never takes a name that it does not find.
    if (!expectsExistingState(mode))
    {
        auto definition = getDefinition();
        if (database_transaction)
            definition.database_entry = database_transaction->getEntryOfDefinition();
        definition.must_be_new = is_filled_by_create;
        session->create(definition, create_query_zookeeper_retries_info);
    }
}

DatabasePtr StorageSharedMergeTree::getReplicatedDatabase() const
{
    const auto table_id = getStorageID();
    /// `RENAME DATABASE` changes the catalog before the name in this table, so the name can lead to nothing for a moment.
    /// The UUID leads to the database as soon as the table is attached, and no database is renamed before that.
    auto database = table_id.hasUUID() ? DatabaseCatalog::instance().tryGetByUUID(table_id.uuid).first : nullptr;
    if (!database)
        database = DatabaseCatalog::instance().getDatabase(table_id.database_name);
    return database->getEngineName() == "Replicated" ? database : nullptr;
}

StorageSharedMergeTree::~StorageSharedMergeTree()
{
    try
    {
        shutdown(/*is_drop=*/ false);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void StorageSharedMergeTree::checkDefinition(const StorageInMemoryMetadata & metadata_, const MergeTreeSettings & settings) const
{
    if (metadata_.hasUniqueKey())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not support UNIQUE KEY", getName());

    if (metadata_.hasAnyMoveTTL())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} has only one disk, so it does not support TTL ... TO DISK and TTL ... TO VOLUME", getName());

    /// Such a table can only have parts that consist of many files.
    if (!canUsePolymorphicParts())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} needs adaptive granularity, so the setting `index_granularity_bytes` cannot be 0", getName());

    const std::initializer_list<std::pair<bool, std::string_view>> unsupported_settings =
    {
        {settings[MergeTreeSetting::allow_remote_fs_zero_copy_replication], "allow_remote_fs_zero_copy_replication"},
        {settings[MergeTreeSetting::leader_election], "leader_election"},
        {settings[MergeTreeSetting::table_disk], "table_disk"},
        {settings[MergeTreeSetting::table_readonly], "table_readonly"},
    };
    for (const auto & [enabled, name] : unsupported_settings)
    {
        if (enabled)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not support the setting `{}`", getName(), name);
    }
}

void StorageSharedMergeTree::initializeOverlay(const String & relative_data_path_)
{
    const auto policy = MergeTreeData::getStoragePolicy();
    const auto disks = policy->getDisks();
    if (disks.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} needs a storage policy with exactly one disk, but the policy {} has {}",
            getName(), policy->getName(), disks.size());

    const auto disk = std::dynamic_pointer_cast<DiskObjectStorage>(disks.front());
    if (!disk || disk->isReadOnly())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "{} stores its data in object storage. The disk {} is not a writable disk of an object storage",
            getName(), disks.front()->getName());

    part_directories = std::make_shared<SharedMergeTreePartDirectories>(
        relative_data_path_, (std::filesystem::path(disk->getObjectStorage()->getCommonKeyPrefix()) / "").string());
    overlay_disk = disk->wrapWithMemoryMetadata(
        [directories = part_directories](const std::string & path) { return directories->createKey(path); },
        SharedMergeTreePartDirectories::getMaxInlineBytes);

    overlay_policy = std::make_shared<StoragePolicy>(
        policy->getName(), Volumes{std::make_shared<SingleDiskVolume>(policy->getVolume(0)->getName(), overlay_disk)}, /*move_factor=*/ 0.0);
}

StoragePolicyPtr StorageSharedMergeTree::getStoragePolicy() const
{
    return overlay_policy ? overlay_policy : MergeTreeData::getStoragePolicy();
}

String StorageSharedMergeTree::getObjectPath(const String & key) const
{
    return (std::filesystem::path(overlay_disk->getObjectStorage()->getCommonKeyPrefix()) / key).string();
}

SharedMergeTreeRecoveryObjects StorageSharedMergeTree::getRecoveryIndex(const String & table_path) const
{
    return {
        overlay_disk->getObjectStorage(), getObjectPath(fmt::format("recovery_index/{}/", getRecoveryIndexName(table_path))),
        getContext()->getReadSettings(), getContext()->getWriteSettings()};
}

SharedMergeTreeRecoveryObjects StorageSharedMergeTree::getRootObjects(const String & root_id) const
{
    return {
        overlay_disk->getObjectStorage(), getObjectPath(fmt::format("recovery_cross/{}/", root_id)),
        getContext()->getReadSettings(), getContext()->getWriteSettings()};
}

String StorageSharedMergeTree::getDefinitionWithoutSecrets() const
{
    const auto table_id = getStorageID();
    if (const auto database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name))
    {
        const auto query = database->tryGetCreateTableQuery(table_id.table_name, getContext());
        /// Another table can have taken the name in the meantime.
        if (const auto * create = query ? query->as<ASTCreateQuery>() : nullptr; create && create->uuid == table_id.uuid)
            return SharedMergeTree::getDefinition(*create);
    }
    /// A `CREATE`, `DROP` or `RENAME` is running.
    return create_query_without_secrets;
}

SharedMergeTreeRecoveryObjects StorageSharedMergeTree::getRecoveryObjects(const String & incarnation) const
{
    return {
        overlay_disk->getObjectStorage(), getObjectPath(fmt::format("recovery/{}/", incarnation)),
        getContext()->getReadSettings(), getContext()->getWriteSettings()};
}

SharedMergeTreeSession::Definition StorageSharedMergeTree::getDefinition() const
{
    const auto storage = overlay_disk->getObjectStorage();
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);

    SharedMergeTreeSession::Definition definition;
    definition.location.object_storage = boost::algorithm::to_lower_copy(String(magic_enum::enum_name(storage->getType())));
    definition.location.endpoint = storage->getDescription();
    definition.location.bucket = storage->getObjectsNamespace();
    definition.location.prefix = storage->getCommonKeyPrefix();
    definition.shards = shards_of_new_table;
    definition.metadata = ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString();
    definition.columns = metadata_snapshot->getColumns().toString(/*include_comments=*/ true);

    definition.token_window = (*getSettings())[MergeTreeSetting::replicated_deduplication_window];
    definition.create_query = create_query_without_secrets;
    definition.has_recovery = (*getSettings())[MergeTreeSetting::shared_merge_tree_recovery_period_seconds] != 0;
    definition.write_table_object = [this, storage, has_recovery = definition.has_recovery](const TableObject & object)
    {
        if (has_recovery)
        {
            /// Not before: the table can exist already, without recovery.
            checkLifetimeWithRecovery(*getSettings());
            try
            {
                getRecoveryObjects(object.incarnation).checkConditionalWritesOnce();
            }
            catch (Exception & e)
            {
                e.addMessage("while checking whether the table can be recovered from the object storage. "
                    "With `shared_merge_tree_recovery_period_seconds = 0` it is created without this");
                throw;
            }
        }

        auto out = storage->writeObject(
            StoredObject(getObjectPath(fmt::format("recovery/{}/table", object.incarnation))),
            WriteMode::Rewrite, /*attributes=*/ {}, DBMS_DEFAULT_BUFFER_SIZE, getContext()->getWriteSettings());
        writeString(serializeRecord(object), *out);
        out->finalize();
    };
    definition.remove_table_object = [this, storage](const TableObject & object)
    {
        const auto path = getObjectPath(fmt::format("recovery/{}/table", object.incarnation));
        try
        {
            SharedMergeTree::removeObjects(storage, {StoredObject(path)});
        }
        catch (...)
        {
            /// It does no harm: nothing refers to this incarnation.
            tryLogCurrentException(log, fmt::format("Cannot remove the object {} of a table that was not created", path));
        }
    };
    return definition;
}

void StorageSharedMergeTree::checkObjectStorage(const SharedMergeTreeKeeper & table) const
{
    const auto & marker = table.getMarker();
    const auto & registry = table.getRegistry();
    const auto storage = overlay_disk->getObjectStorage();

    if (registry.bucket != storage->getObjectsNamespace() || getObjectPath("") != (std::filesystem::path(registry.prefix) / "").string())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The table at {} has its data in the bucket '{}' with the prefix '{}', but the disk {} uses the bucket '{}' with the prefix '{}'",
            zookeeper_info.path, registry.bucket, registry.prefix,
            overlay_disk->getName(), storage->getObjectsNamespace(), storage->getCommonKeyPrefix());

    /// Two addresses can lead to the same service, so this is allowed. But a bucket that is copied to another service under the
    /// same name passes all checks, and then the replicas would not see each other's data.
    if (registry.endpoint != storage->getDescription())
        LOG_WARNING(log, "The table at {} was created with the object storage at {}, but the disk {} uses {}. Both must be the same service",
            zookeeper_info.path, registry.endpoint, overlay_disk->getName(), storage->getDescription());

    /// The names can be equal in two different services, so compare what is stored there.
    const auto path = getObjectPath(fmt::format("recovery/{}/table", marker.incarnation));
    const auto object = getRecoveryObjects(marker.incarnation).tryRead<TableObject>("table", /*is_expected=*/ true);
    if (!object)
    {
        /// Of a table that was dropped and cleaned, this is what is left.
        if (getRecoveryObjects(marker.incarnation).tryRead<IncarnationEnd>(incarnation_end_name))
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
                "The object storage says that the table {} was dropped or recovered, but Keeper still has it at {}, for example because it was restored "
                "from an older snapshot. The data of the table is gone", marker.incarnation, zookeeper_info.path);
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
            "The object {} of the table at {} does not exist on the disk {}. Either the disk uses another object storage than the other replicas, or data was lost",
            path, zookeeper_info.path, overlay_disk->getName());
    }

    if (object->incarnation != marker.incarnation || object->table_path != zookeeper_info.path || object->root != marker.root
        || object->root_id != marker.root_id || object->shards != marker.shards)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {} describes another table than the one at {}", path, zookeeper_info.path);
}

void StorageSharedMergeTree::checkLifetimeWithRecovery(const MergeTreeSettings & settings) const
{
    static constexpr auto min_seconds = SharedMergeTreeRecovery::min_orphans_lifetime_seconds;
    const Int64 seconds = settings[MergeTreeSetting::shared_merge_tree_orphaned_objects_lifetime].totalSeconds();
    if (seconds < min_seconds)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting `shared_merge_tree_orphaned_objects_lifetime` is {}, but a table that can be recovered from the object storage needs at "
            "least {} seconds, one day. If Keeper loses entries, the objects of the last inserts belong to no part until somebody recovers the table. "
            "Only a table that is created with `shared_merge_tree_recovery_period_seconds = 0` can have a shorter time",
            seconds, min_seconds);
}

void StorageSharedMergeTree::checkTable(const SharedMergeTreeKeeper::OpenResult & table, SharedMergeTreeSession::StructureCheck check) const
{
    checkObjectStorage(*table.table);

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);

    /// The table decides, because the default can change after it was created. But nobody shall believe in a recovery that is not there.
    const UInt64 recovery_period = (*getSettings())[MergeTreeSetting::shared_merge_tree_recovery_period_seconds];
    if (std::ranges::contains(metadata_snapshot->settings_changes_names, recovery_setting_name)
        && (recovery_period != 0) != table.table->hasRecovery())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The table at {} was created {} recovery from the object storage, and this cannot be changed, so the setting `{}` cannot be {} here",
            zookeeper_info.path, table.table->hasRecovery() ? "with" : "without", recovery_setting_name, recovery_period);

    if (check == SharedMergeTreeSession::StructureCheck::Equal && table.table->hasRecovery())
        checkLifetimeWithRecovery(*getSettings());

    /// An older replica can have missed an `ALTER`. It takes the structure from Keeper, see `applySchema`.
    if (check == SharedMergeTreeSession::StructureCheck::Immutable)
        return;

    /// A `Replicated` database repeats a `CREATE` from its log when other replicas have already executed a later `ALTER`. And it creates a table
    /// from the newest definition when this shard has not executed the last `ALTER` yet. Only what no `ALTER` can change has to be equal.
    if (loading_mode == LoadingStrictnessLevel::SECONDARY_CREATE
        || (expectsExistingState(loading_mode) && getReplicatedDatabase()))
    {
        checkSchema({.metadata = table.metadata, .columns = table.columns, .version = table.metadata_version});
        return;
    }

    const auto columns = ColumnsDescription::parse(table.columns);
    auto throw_different = [&]
    {
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "The structure of the table at {} is different from the local one. Local columns:\n{}\nColumns in Keeper:\n{}",
            zookeeper_info.path, metadata_snapshot->getColumns().toString(/*include_comments=*/ true), table.columns);
    };
    const auto metadata = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        table.metadata, columns,
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());
    /// First the columns, because the keys in Keeper can have some that are not in the local table. Comparing the keys would only say that these
    /// are unknown.
    const bool has_same_columns = columns == metadata_snapshot->getColumns();
    const auto has_same_metadata = [&](bool strict_check)
    {
        return ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).checkEquals(
            metadata, metadata_snapshot->columns, metadata_snapshot->virtuals, getStorageID().getNameForLogs(), getContext(),
            /*check_index_granularity=*/ true, strict_check);
    };
    if (check == SharedMergeTreeSession::StructureCheck::EqualUnlessRecovered)
    {
        if (has_same_columns && has_same_metadata(/*strict_check=*/ false))
            return;
        /// An `ALTER` that was lost together with Keeper was never confirmed, but this server can have applied it. The join takes the structure
        /// of the recovered table, as from a table that was altered before.
        if (table.table->hasRecovery()
            && getRecoveryObjects(table.table->getMarker().incarnation).tryRead<SharedMergeTree::Predecessors>("predecessors"))
        {
            checkSchema({table.metadata, table.columns, table.metadata_version});
            return;
        }
    }
    if (!has_same_columns || !has_same_metadata(/*strict_check=*/ true))
        throw_different();
}

void StorageSharedMergeTree::startup()
{
    LOG_TRACE(log, "Starting up table");
    startOutdatedAndUnexpectedDataPartsLoadingTask();

    /// `shutdown` sets the flag before it stops the tasks, so either it stops what was started above, or it is seen here.
    if (shutdown_called)
    {
        stopOutdatedAndUnexpectedDataPartsLoadingTask();
        return;
    }

    cleaner->start();
    recovery->start();
    updater->start();
    session->start();
    /// A join can have changed the definition already.
    definition_task->activateAndSchedule();
    mutations_task->activateAndSchedule();
    background_operations_assignee.start();

    /// It goes on after this table is dropped, because this can be the last one of the server.
    SharedMergeTreeDroppedTablesCleaner::instance().add(getContext(), getLocation(), overlay_disk->getObjectStorage());
}

SharedMergeTreeDroppedTablesCleaner::Location StorageSharedMergeTree::getLocation() const
{
    const auto storage = overlay_disk->getObjectStorage();
    return {
        .zookeeper_name = zookeeper_info.zookeeper_name,
        .root = getContext()->getServerSettings()[ServerSetting::shared_merge_tree_root_path],
        .endpoint = storage->getDescription(),
        .bucket = storage->getObjectsNamespace(),
        .prefix = storage->getCommonKeyPrefix()};
}

void StorageSharedMergeTree::showSignOfLife() const
{
    SharedMergeTreeDroppedTablesCleaner::instance().addSignOfLife(getContext(), getLocation(), overlay_disk->getObjectStorage());
}

namespace
{

std::optional<SharedMergeTreeSession::RecoveryProblem> toProblem(const SharedMergeTreeMarks::Comparison & comparison, bool has_recovery)
{
    const auto obstacle = SharedMergeTreeMarks::findObstacle(comparison, has_recovery);
    if (!obstacle)
        return {};
    const bool is_older = comparison.age == SharedMergeTreeMarks::Age::Older;
    return SharedMergeTreeSession::RecoveryProblem{.reason = *obstacle, .is_keeper_behind = is_older, .ends_by_itself = !is_older};
}

}

std::optional<SharedMergeTreeSession::RecoveryProblem> StorageSharedMergeTree::findMarksObstacle(const SharedMergeTreeSession::Joined & current) const
{
    const auto marks = SharedMergeTreeDroppedTablesCleaner::instance().getMarks(getLocation());
    const auto comparison = marks->compareSometimes(current.keeper, getRootObjects(current.table->getMarker().root_id));
    return toProblem(comparison, current.table->hasRecovery());
}

void StorageSharedMergeTree::checkMarks(const SharedMergeTreeSession::Joined & current) const
{
    if (const auto problem = findMarksObstacle(current))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "{}", problem->reason);
}

std::optional<time_t> StorageSharedMergeTree::getTimeOfNewestMark(const SharedMergeTreeSession::Joined & current) const
{
    const auto marks = SharedMergeTreeDroppedTablesCleaner::instance().getMarks(getLocation());
    const auto comparison = marks->compare(current.keeper, getRootObjects(current.table->getMarker().root_id));
    if (const auto obstacle = SharedMergeTreeMarks::findObstacle(comparison, current.table->hasRecovery()))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "{}", *obstacle);
    if (comparison.age == SharedMergeTreeMarks::Age::Current && !comparison.time)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The object storage does not say when an object was written, so nobody knows the age of others");
    return comparison.time;
}

std::optional<SharedMergeTreeSession::RecoveryProblem> StorageSharedMergeTree::proveKeeper(
    const zkutil::ZooKeeperPtr & keeper, const SharedMergeTreeKeeper & table, const std::function<void()> & check_cancelled) const
{
    /// One request can be repeated for an hour. Without a query, nobody else would stop it, and a drop that waits holds up all others.
    const auto check = [check_cancelled, watch = Stopwatch()]
    {
        check_cancelled();
        if (watch.elapsedMilliseconds() >= max_wait_for_proof_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                "The object storage has not answered for {} ms, so it is not proven that Keeper has not started with an older copy of its data",
                max_wait_for_proof_ms);
    };
    const ThreadGroupSwitcher switcher(
        SharedMergeTreeRecovery::makeStoppableGroup(getContext(), check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
    const auto marks = SharedMergeTreeDroppedTablesCleaner::instance().getMarks(getLocation());
    const auto comparison = marks->compareAtOnce(
        keeper, getRootObjects(table.getMarker().root_id), /*has_to_begin=*/ table.hasRecovery(), check);
    return toProblem(comparison, table.hasRecovery());
}

void StorageSharedMergeTree::shutdown(bool is_drop)
{
    std::lock_guard lock(shutdown_mutex);
    shutdown_called = true;
    /// Whoever stops the table holds its `DDLGuard`. The task sees the flag while it waits for that.
    if (definition_task)
        definition_task->deactivate();
    if (mutations_task)
        mutations_task->deactivate();

    if (cleaner)
        cleaner->stop();
    if (recovery)
        recovery->stop();
    merger_mutator.merges_blocker.cancelForever();
    stopMerges([](const auto &) { return true; });
    /// Waits for the merges in the background. A commit whose reply was lost is handed over to the updater.
    background_operations_assignee.finish();
    {
        /// An `OPTIMIZE` can still hand over a commit with an unknown outcome when it ends.
        std::unique_lock merges_lock(merges_mutex);
        merge_ended.wait(merges_lock, [this] { return running_merges.empty(); });
    }

    /// Afterwards nobody can ask any more, and the objects would stay. After the time limit no new question begins, but one that has
    /// begun can still take as long as Keeper needs.
    if (updater)
        updater->resolveCommits(max_resolve_on_shutdown_ms);
    /// Everything here can be repeated, because a late `startup` can overtake the first call.
    if (session)
        session->stop();
    if (new_parts_loader)
        new_parts_loader->stop();
    if (updater)
        updater->stop();
    /// Leaving the table closes the epoch too, and while it is open, nobody can take the name in between.
    if (session)
        session->disconnect(/*close_epoch=*/ !is_drop && updater && !updater->isAnyPartInUse());

    stopOutdatedAndUnexpectedDataPartsLoadingTask();
    background_streaming_assignee.finish();
    background_moves_assignee.finish();
}

void StorageSharedMergeTree::drop()
{
    shutdown(/*is_drop=*/ true);

    /// `DatabaseCatalog` calls this on one of its threads, also for `SYNC`, and calls it again if the drop is postponed.
    const auto query_context = CurrentThread::tryGetQueryContext();
    const auto query_status = query_context ? query_context->getProcessListElementSafe() : nullptr;
    try
    {
        session->leave([&]
        {
            if (query_status)
                query_status->checkTimeLimit();
            if (DatabaseCatalog::instance().isShuttingDown())
                throw Exception(ErrorCodes::ABORTED, "The server is shutting down. The table is dropped after the next start");
        }, /*wait_for_owner=*/ query_status != nullptr);
    }
    catch (const Exception & e)
    {
        /// Everything else can pass by itself, for example an error of Keeper. The last two are from `checkObjectStorage`.
        if (e.code() != ErrorCodes::CORRUPTED_DATA && e.code() != ErrorCodes::UNKNOWN_FORMAT_VERSION
            && e.code() != ErrorCodes::SUPPORT_IS_DISABLED && e.code() != ErrorCodes::METADATA_MISMATCH
            && e.code() != ErrorCodes::BAD_ARGUMENTS && e.code() != ErrorCodes::FILE_DOESNT_EXIST)
            throw;
        throw DropBlockedException(e);
    }

    /// The default path has the UUID of the table in a parent of its node. Only empty nodes are removed, so not as long as the table
    /// has another replica or another shard, and only the ones that were made from the macro `{uuid}`.
    {
        auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::drop");
        SharedMergeTreeDroppedTable::removeEmptyParents(
            *getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_info.zookeeper_name), zookeeper_info.path, zookeeper_info.path_prefix_for_drop);
    }
    SharedMergeTreeDroppedTablesCleaner::instance().wakeup();

    /// Only the files in memory. The records of all blobs are marked as shared, so nothing is deleted in object storage.
    dropAllData();
}

void StorageSharedMergeTree::restoreReplica(bool is_forced, const ZooKeeperRetriesInfo & retries_info)
{
    const auto check_cancelled = getCheckCancelled();
    const auto describe_structure = [&]
    {
        const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
        return ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).toString()
            + metadata_snapshot->getColumns().toString(/*include_comments=*/ true);
    };
    /// The client gets this message too. Nobody reads the log of a server that works again.
    const auto warn_if_changed = [&, old_structure = describe_structure()]
    {
        if (const auto structure = describe_structure(); structure != old_structure)
            LOG_WARNING(log, "The definition of the table on this server was not the one of the table in Keeper, which counts from now on. If "
                "Keeper has lost its data, probably an ALTER was lost with it. Then repeat this ALTER exactly as it was. Detached parts that were written after it "
                "can only be attached then. Before:\n{}\nNow:\n{}", old_structure, structure);
    };
    /// A statement that fails can have changed it already, and the next one would not see that.
    SCOPE_EXIT_SAFE(warn_if_changed());
    /// The next statement does not look for them again, because the first state of the new table is written only once.
    std::atomic<size_t> damaged_inserts = 0;
    SCOPE_EXIT_SAFE(
        if (damaged_inserts)
            LOG_WARNING(log, "{} of the inserts from the time of the loss had finished, but the table does not offer them as detached parts, because "
                "their objects are missing or damaged. Their clients can have taken them for successful, so let them repeat the inserts. The log "
                "of this server names each one after `Leaving out the insert`. Nothing deletes their objects", damaged_inserts.load());
    );
    auto result = session->restore(check_cancelled);
    while (result.needs_recovery)
    {
        const auto & identity = session->getIdentity();
        SharedMergeTreeRestore restore(
            {.table_path = identity.table_path, .root = identity.root, .replica = identity.replica, .location = getDefinition().location,
             .is_forced = is_forced},
            {.get_keeper = [this] { return session->getKeeper(); },
             .get_recovery_objects = [this](const auto & incarnation) { return getRecoveryObjects(incarnation); },
             .get_recovery_index = [this](const auto & path) { return getRecoveryIndex(path); },
             .get_root_objects = [this](const auto & root_id) { return getRootObjects(root_id); },
             .copy_uncertain_inserts = [&](auto & lost, const auto & reservation, const auto & epoch)
             {
                 return copyUncertainInserts(lost, reservation, epoch, check_cancelled, damaged_inserts);
             },
             .check_cancelled = check_cancelled},
            log.load());
        restore.run(retries_info);
        /// Now it can join like a replica that has only lost its name. The table can also be gone again already.
        result = session->restore(check_cancelled);
    }

    /// Like `CREATE`, see `SharedMergeTreeSession::createOrJoin`.
    recovery->waitForEntry(updater->getPosition(), check_cancelled);

    /// After a restart, nothing but the definition tells whether this is the table that the replica had before. The operator can see it here.
    if (const auto & table = result.table)
        LOG_INFO(log, "SYSTEM RESTORE REPLICA has joined the table {} at {}, created at {}, with {} parts and {} rows",
            table->incarnation, zookeeper_info.path, DateLUT::serverTimezoneInstance().timeToString(table->created_ms / 1000),
            /// Also the ones that are not opened yet, which is all of them now.
            updater->getSnapshot().parts.size(), updater->getTotals().rows);
}

void StorageSharedMergeTree::releaseLostTables()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::releaseLostTables");
    const auto joined = session->getJoined();
    if (const auto problem = proveKeeper(joined->keeper, *joined->table, getCheckCancelled()))
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Cannot release the lost tables. {}", problem->reason);
    const auto released = DB::releaseLostTables(
        *joined->keeper, *joined->table, joined->epoch.marker_czxid, [this](const auto & incarnation) { return getRecoveryObjects(incarnation); });
    LOG_INFO(log, "SYSTEM RELEASE LOST TABLE has released {} lost tables that this one has replaced", released);
    SharedMergeTreeDroppedTablesCleaner::instance().wakeup();
}

void StorageSharedMergeTree::checkTableCanBeRenamed(const StorageID & new_name) const
{
    /// The UUID is a part of the identity of a replica, also if the path does not contain it.
    if (!new_name.hasUUID())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot move {} to a database without UUIDs, such as one with the engine Ordinary", getStorageID().getNameForLogs());

    if (zookeeper_info.renaming_restrictions == RenamingRestrictions::DO_NOT_ALLOW)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot rename {}, because its path in Keeper contains an implicit `database` or `table` macro, "
            "so the path would not fit the name after the next start", getStorageID().getNameForLogs());
}

void StorageSharedMergeTree::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    checkTableCanBeRenamed(new_table_id);
    /// The path of a table in an `Atomic` database consists of its UUID, which stays.
    if (new_path_to_table_data != relative_data_path)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot move the files of {} to {}", getStorageID().getNameForLogs(), new_path_to_table_data);
    renameInMemory(new_table_id);
}

void StorageSharedMergeTree::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t num_streams)
{
    auto plan = MergeTreeDataSelectExecutor(*this).read(
        column_names, storage_snapshot, query_info, local_context, max_block_size, num_streams,
        local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        /*enable_parallel_reading=*/ local_context->canUseParallelReplicasOnFollower());

    if (plan)
        query_plan = std::move(*plan);

    /// The query has its parts and has read nothing yet.
    FailPointInjection::pauseFailPoint(FailPoints::smt_select_pause_before_read);
}

bool StorageSharedMergeTree::supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    /// Otherwise the count can come from a state that such a query must not see.
    if (!updater->isReadable() || query_context->getSettingsRef()[Setting::select_sequential_consistency])
        return false;
    return MergeTreeData::supportsTrivialCountOptimization(storage_snapshot, query_context);
}

std::optional<UInt64> StorageSharedMergeTree::totalRows(ContextPtr) const
{
    return updater->getTotals().rows;
}

std::optional<UInt64> StorageSharedMergeTree::totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr query_context) const
{
    return totalRowsByPartitionPredicateImpl(filter_actions_dag, query_context, *std::get<0>(getPartsForStorageSnapshot(query_context)));
}

std::optional<UInt64> StorageSharedMergeTree::totalBytes(ContextPtr) const
{
    return updater->getTotals().bytes;
}

std::optional<UInt64> StorageSharedMergeTree::totalBytesUncompressed(const Settings &) const
{
    return updater->getTotals().uncompressed_bytes;
}

StorageSnapshotPtr StorageSharedMergeTree::getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const
{
    FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_pause_before_parts);
    auto snapshot = MergeTreeData::getStorageSnapshot(metadata_snapshot, query_context);

    /// Read after the parts, so it has every `ALTER` that they have.
    const auto version = metadata_snapshot->getMetadataVersion();
    const auto altered = updater->getMutations()->getAltered();
    if (altered <= version)
        return snapshot;
    for (const auto & range : *assert_cast<const SnapshotData &>(*snapshot->data).parts)
        if (const auto part_version = range.data_part->getMetadataVersion(); part_version > version)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "The table was altered after the query has read its structure: the part {} has the metadata version {}, but the query {}. "
                "Repeat the query", range.data_part->name, part_version, version);
    return snapshot;
}

DataTTLHashes StorageSharedMergeTree::getTTLHashes(const StorageInMemoryMetadata & metadata) const
{
    /// Also for a projection, whose metadata has no version.
    if (!metadata.hasAnyTTL())
        return {};
    /// The structure of a version never changes.
    const auto version = metadata.getMetadataVersion();
    std::lock_guard lock(ttl_hashes_mutex);
    if (ttl_hashes_version != version)
    {
        ttl_hashes = SharedMergeTree::getTTLHashes(metadata);
        ttl_hashes_version = version;
    }
    return ttl_hashes;
}

UInt64 StorageSharedMergeTree::getQueryConditionCacheSalt(const StorageInMemoryMetadata & metadata) const
{
    SipHash hash;
    hash.update(query_condition_cache_nonce);
    hash.update(metadata.getMetadataVersion());
    return hash.get64();
}

bool StorageSharedMergeTree::hasBoundsOfCurrentTTL(
    const IMergeTreeDataPart & part, const StorageInMemoryMetadata & metadata, DataTTLKind kind) const
{
    const auto hashes = getTTLHashes(metadata);
    if ((hashes.rows.empty() && hashes.columns.empty()) || part.isEmpty())
        return true;
    /// The bounds of a TTL that was removed belong to no TTL. They would only delay the other ones.
    if (hashes.get(kind).empty())
        return !part.ttl_infos.hasBoundsOfDataTTLs(kind);
    return part.getTTLHashes().get(kind) == hashes.get(kind);
}

MergeTreeData::MutationsSnapshotPtr StorageSharedMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & original_params) const
{
    using MutationsSnapshot = ReplicatedMergeTreeQueue::MutationsSnapshot;
    if (original_params.mutations_before_parts)
        FailPointInjection::pauseFailPoint(FailPoints::smt_snapshot_pause_after_parts);

    auto params = original_params;
    const auto mutations = params.mutations_before_parts ? params.mutations_before_parts : updater->getMutations();
    /// A column that was cleared in one partition is read as cleared at once, as in `MergeTree`.
    params.need_alter_mutations |= mutations->hasClearMutations();

    DataPartsVector patches;
    if (params.need_patch_parts && params.patches_of_parts)
        patches = *params.patches_of_parts;
    else if (params.need_patch_parts && !params.mutations_before_parts && updater->getPatchesCount())
    {
        /// For the mutation of a part. The patches that it needs were there when it was selected, and they stay as long as the part is there.
        /// If the part is gone, the mutation cannot be committed.
        for (const auto & [partition_id, version] : *params.max_mutation_versions)
            for (auto & part : updater->getOpenedParts(getCheckCancelled(), partition_id))
            {
                if (!part->info.isPatch())
                    continue;
                /// Patch parts are merged over the number of a mutation only after it was killed, and then its jobs are stopped.
                if (const auto & index = part->getPatchPartIndex();
                    index.getMinDataVersion() <= static_cast<UInt64>(version) && index.getMaxDataVersion() > static_cast<UInt64>(version))
                    throw Exception(ErrorCodes::ABORTED, "The mutation with the block number {} was killed, and the patch part {} is newer", version, part->name);
                patches.push_back(std::move(part));
            }
    }
    /// An `ALTER` that all parts have passed can still be missing in a patch.
    Int64 min_metadata_version = std::min(params.min_part_metadata_version, params.min_patch_metadata_version);
    for (const auto & patch : patches)
        min_metadata_version = std::min<Int64>(min_metadata_version, patch->getMetadataVersion());
    auto snapshot = std::make_shared<MutationsSnapshot>(params, MutationCounters{}, MutationsSnapshot::MutationsByPartititon{}, std::move(patches));

    const bool need_metadata_mutations = min_metadata_version < params.metadata_version && mutations->hasAlterMutations();
    if (params.need_data_mutations || params.need_alter_mutations || need_metadata_mutations)
        for (const auto & [partition_id, in_partition] : mutations->getByPartition())
            snapshot->addMutations(partition_id, in_partition, min_metadata_version);
    return snapshot;
}

std::unique_ptr<MergeTreeSettings> StorageSharedMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getReplicatedMergeTreeSettings());
}

bool StorageSharedMergeTree::isTableReadOnly() const
{
    return !session->tryGetJoined();
}

void StorageSharedMergeTree::explainReadError(const DataPartPtr & data_part) const
{
    if (!data_part || !isObjectStorageNotFoundException(std::current_exception()))
        return;
    const auto & part = data_part->isProjectionPart() ? *data_part->getParentPart() : *data_part;
    /// Only its writer reads it, and its attempt has an epoch of its own.
    if (part.is_temp)
        return;
    std::rethrow_exception(explainMissingObject(part));
}

void StorageSharedMergeTree::reportBrokenPart(DataPartPtr data_part) const
{
    explainReadError(data_part);
    MergeTreeData::reportBrokenPart(std::move(data_part));
}

time_t StorageSharedMergeTree::getAbsoluteDelay() const
{
    /// A readonly replica does not learn about new parts. It can have been behind before that already.
    time_t since = updater->getOldestUnappliedTime() / 1000;
    if (const time_t readonly_since = session->getReadonlyStartTime(); readonly_since && (!since || readonly_since < since))
        since = readonly_since;
    return since ? std::max<time_t>(0, time(nullptr) - since) : 0;
}

UInt64 StorageSharedMergeTree::getObjectsDeletedInLastHour() const
{
    return cleaner->getObjectsDeletedInLastHour();
}

UInt64 StorageSharedMergeTree::getSecondsSinceCleaningIsDue() const
{
    return cleaner->getSecondsSinceDue().value_or(0);
}

UInt64 StorageSharedMergeTree::getRecoveryDelaySeconds() const
{
    return recovery->getDelaySeconds();
}

StorageSharedMergeTree::EpochsStatus StorageSharedMergeTree::getEpochsStatus() const
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::getEpochsStatus");
    EpochsStatus res;
    try
    {
        /// Throws if the replica is readonly.
        const auto joined = session->getJoined();
        res.local_epoch = joined->epoch.epoch;
        res.unresolved = updater->getUnresolvedCount();
        /// The head comes last, so no position is above it.
        const Int64 position = updater->getPosition();
        res.replicas = joined->table->readReplicas(*joined->keeper, joined->epoch);
        res.last_cleaning = joined->table->readLastCleaning(*joined->keeper);
        res.log_head = joined->table->findLogHead(*joined->keeper, joined->epoch, position);
        if (joined->table->hasRecovery())
        {
            const auto recovery_record = parseRecord<Recovery>(joined->keeper->get(joined->table->recoveryPath()));
            const auto missing = joined->table->findEntryAfter(*joined->keeper, recovery_record.position);
            res.recovery_delay = std::max(missing ? SharedMergeTreeRecovery::getSecondsSince(missing->time_ms) : 0, recovery->getDamagedSeconds());
        }
    }
    catch (const Coordination::Exception & e)
    {
        res.exception = e.displayText();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY)
            throw;
        res.exception = e.displayText();
    }
    if (!res.exception.empty())
    {
        const auto & identity = session->getIdentity();
        res.replicas.clear();
        auto & status = res.replicas.emplace_back();
        status.replica = identity.replica;
        status.server = identity.server;
        status.epoch = res.local_epoch;
    }
    return res;
}

std::unique_ptr<SharedMergeTreeGarbageReader> StorageSharedMergeTree::getGarbageReader() const
{
    const auto settings = getSettings();
    /// The same limit as in the cleaner, so that no sum overflows.
    auto to_milliseconds = [](const auto & seconds) { return 1000 * std::min<Int64>(seconds.totalSeconds(), 100LL * 365 * 24 * 3600); };
    return std::make_unique<SharedMergeTreeGarbageReader>(session->getJoined(), SharedMergeTreeGarbageReader::Lifetimes{
        .parts = to_milliseconds((*settings)[MergeTreeSetting::old_parts_lifetime]),
        .dropped_parts = to_milliseconds((*settings)[MergeTreeSetting::shared_merge_tree_dropped_parts_lifetime])});
}

StorageSharedMergeTree::RunningJobs StorageSharedMergeTree::getRunningJobs(const Strings & partition_ids) const
{
    /// Each partition needs three reads.
    constexpr size_t partitions_in_one_read = 100;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::getRunningJobs");
    RunningJobs res;
    try
    {
        /// Throws if the replica is readonly.
        const auto joined = session->getJoined();
        const SharedMergeTreeJobs jobs(joined->table);
        for (size_t start = 0; start < partition_ids.size(); start += partitions_in_one_read)
        {
            const size_t end = std::min(start + partitions_in_one_read, partition_ids.size());
            for (auto & state : jobs.read(*joined->keeper, Strings(partition_ids.begin() + start, partition_ids.begin() + end)))
                for (auto & listed : state.jobs)
                    res.jobs.push_back({state.partition, std::move(listed.job), AttemptID::parse(listed.fence_id).epoch});
        }
        if (res.jobs.empty())
            return res;

        UnorderedMapWithMemoryTracking<String, String> names;
        for (auto & status : joined->table->readReplicas(*joined->keeper, joined->epoch))
            names.emplace(std::move(status.epoch), std::move(status.replica));
        for (auto & running : res.jobs)
        {
            const auto it = names.find(running.replica);
            running.replica = it == names.end() ? "" : it->second;
        }
        return res;
    }
    catch (const Coordination::Exception & e)
    {
        res.exception = e.displayText();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY && !isDamagedRecord(e))
            throw;
        res.exception = e.displayText();
    }
    res.jobs.clear();
    return res;
}

void StorageSharedMergeTree::getReplicaDelays(time_t & out_absolute_delay, time_t & out_relative_delay)
{
    session->getJoined();
    out_absolute_delay = getAbsoluteDelay();
    out_relative_delay = 0;
}

void StorageSharedMergeTree::getStatus(ReplicatedTableStatus & res, bool with_zk_fields)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::getStatus");
    const auto joined = session->tryGetJoined();
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);

    /// Every replica can assign merges.
    res.is_leader = joined != nullptr;
    res.can_become_leader = true;
    res.is_readonly = !joined;
    res.is_session_expired = !joined || joined->keeper->expired();
    res.readonly_start_time = static_cast<UInt32>(session->getReadonlyStartTime());
    res.zookeeper_info = zookeeper_info;
    res.replica_path = zookeeper_info.path + "/members/" + zookeeper_info.replica_name;
    res.columns_version = metadata_snapshot->metadata_version;
    res.absolute_delay = getAbsoluteDelay();
    res.zookeeper_exception = session->getReadonlyReason();
    /// The table works, but nobody would look for the reason why it cannot be recovered any more.
    if (res.zookeeper_exception.empty())
        res.zookeeper_exception = recovery->getLostEntry();
    res.log_pointer = joined ? updater->getPosition() + 1 : 0;
    res.queue.queue_size = static_cast<UInt32>(updater->getUnopenedCount());
    res.queue.last_queue_update = static_cast<UInt32>(updater->getLastUpdateTime());
    res.last_queue_update_exception = updater->getLastFailure();

    if (!with_zk_fields || !joined)
        return;

    try
    {
        const auto & table = *joined->table;
        res.log_max_index = table.findLogHead(*joined->keeper, joined->epoch, updater->getPosition()).value_or(0);

        for (const auto & status : table.readReplicas(*joined->keeper, joined->epoch))
        {
            /// Not the one of this replica, but without it nobody would look for it.
            if (!status.exception.empty())
                res.zookeeper_exception = status.exception;
            const bool is_active = status.state == SharedMergeTreeKeeper::ReplicaStatus::State::Active;
            /// An epoch without a name can have the same replica again.
            if (!res.replica_is_active.emplace(status.replica, is_active).second)
                continue;
            ++res.total_replicas;
            res.active_replicas += is_active;
        }
    }
    catch (const Coordination::Exception & e)
    {
        res.zookeeper_exception = e.displayText();
    }
}

void StorageSharedMergeTree::throwNotImplemented(std::string_view what) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} does not support {} yet", getName(), what);
}

SinkToStoragePtr StorageSharedMergeTree::write(
    const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    /// Throws if the replica stays readonly until somebody acts. Otherwise the sink waits.
    session->tryGetJoinedForInsert();
    return std::make_shared<SharedMergeTreeSink>(
        *this, metadata_snapshot, local_context->getSettingsRef()[Setting::max_partitions_per_insert_block], local_context);
}

SharedMergeTreePartAttemptPtr StorageSharedMergeTree::startPart(
    const SharedMergeTreeSession::JoinedPtr & joined, char kind, const String & directory) const
{
    auto attempt = tryStartPart(joined, kind, {directory});
    if (!attempt)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Two new parts are written to the directory {}", directory);
    return attempt;
}

scope_guard StorageSharedMergeTree::claimTemporaryDataDirectory(const DiskPtr & disk, const String & directory) const
{
    const auto joined = session->tryGetJoined();
    if (!joined)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Cannot write temporary data of a new part, because the table has no session with Keeper");

    auto claim = std::make_shared<scope_guard>(MergeTreeData::claimTemporaryDataDirectory(disk, directory));
    /// Its objects are deleted with the guard. If the server dies before that, they belong to a part that was never committed. The kind
    /// is the one of a merge also for an insert, because after a loss of Keeper, objects of an unknown insert are kept and offered.
    auto attempt = std::shared_ptr<SharedMergeTreePartAttempt>(startPart(joined, 'm', directory));
    return [owned_claim = std::move(claim), owned_attempt = std::move(attempt)]() mutable
    {
        owned_attempt.reset();
        owned_claim.reset();
    };
}

UInt64 StorageSharedMergeTree::getMaxBytesOfSmallFiles() const
{
    const UInt64 max_bytes = (*getSettings())[MergeTreeSetting::shared_merge_tree_max_bytes_of_small_files_in_log];
    if (max_bytes == 0 || !updater->isLogTooLongForSmallFiles())
        return max_bytes;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeSmallFilesLeftOutOfLongLog);
    return 0;
}

void StorageSharedMergeTree::waitForRecovery(Int64 entry) const
{
    recovery->waitForEntry(entry, getCheckCancelled());
}

bool StorageSharedMergeTree::finishStatement(
    const SharedMergeTreeDatabaseEntry & database_entry, Int64 entry, const ContextPtr & query_context) const
{
    /// In a `Replicated` database, the wait for the object storage is a part of the report.
    if (!query_context->getZooKeeperMetadataTransaction())
        waitForRecovery(entry);
    return database_entry.finish();
}

bool StorageSharedMergeTree::hasRecovery() const
{
    return recovery->wasChecked() ? recovery->isOn() : (*getSettings())[MergeTreeSetting::shared_merge_tree_recovery_period_seconds] != 0;
}

void StorageSharedMergeTree::commitBeforeReport(const ZooKeeperMetadataTransactionPtr & transaction) const
{
    if (!transaction || transaction->isExecuted() || !hasRecovery())
        return;
    Coordination::Requests ops;
    transaction->moveOpsBeforeReportTo(ops);
    if (!ops.empty())
        transaction->getZooKeeper()->multi(ops, /*check_session_valid=*/ true);
}

ReplicatedQueryState StorageSharedMergeTree::getReplicatedQueryState(const DistributedQueryEntry & query) const
{
    const auto joined = session->tryGetJoined();
    if (!joined)
        return ReplicatedQueryState::Unknown;
    return SharedMergeTreeDatabaseEntry::isContained(query, *joined) ? ReplicatedQueryState::Contained : ReplicatedQueryState::Needed;
}

bool StorageSharedMergeTree::beginStatement(
    const SharedMergeTreeSession::JoinedPtr & joined, const ContextPtr & query_context, const CheckCancelled & check_cancelled) const
{
    if (SharedMergeTreeDatabaseEntry::begin(query_context, *joined))
        return true;
    const auto transaction = query_context->getZooKeeperMetadataTransaction();
    LOG_INFO(log, "The table contains the statement {} already, so it is only reported",
        transaction ? transaction->getTaskZooKeeperPath() : query_context->getOnClusterEntry()->path);
    /// A replica that reports a statement has its change.
    updater->waitForHead(joined, check_cancelled);
    if (transaction)
        commitBeforeReport(transaction);
    else
        waitForRecovery(updater->getPosition());
    return false;
}

void StorageSharedMergeTree::waitForDurability(UInt64 timeout_ms, const std::function<void()> & check_stopped)
{
    repeatInSession(timeout_ms, check_stopped, [&](const auto & joined, const auto & check)
    {
        /// The entry was committed before anybody asks this, so it is not above the head.
        updater->waitForHead(joined, check);
        recovery->waitForEntry(updater->getPosition(), check);
    });
}

void StorageSharedMergeTree::repeatInSession(
    UInt64 timeout_ms, const std::function<void()> & check_stopped,
    const std::function<void(const SharedMergeTreeSession::JoinedPtr &, const std::function<void()> &)> & step)
{
    const Stopwatch watch;
    const auto check_query = getCheckCancelled();
    const auto check = [&]
    {
        check_stopped();
        check_query();
        if (shutdown_called || is_dropped)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
        if (watch.elapsedMilliseconds() >= timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Waited {} seconds in vain", timeout_ms / 1000);
    };
    size_t failures = 0;
    while (true)
    {
        check();
        /// Throws if somebody has to act first.
        if (const auto joined = session->tryGetJoinedForInsert())
        {
            try
            {
                step(joined, check);
                return;
            }
            catch (...)
            {
                check();
                /// Such an error only costs time. The client must not get it for a query that has succeeded.
                tryLogCurrentException(log, "Cannot wait for the newest state of the table, will try again");
            }
        }
        sleepForMilliseconds(std::min<UInt64>(1000, 100ULL << std::min<size_t>(failures++, 4)));
    }
}

UInt64 StorageSharedMergeTree::getMaxLogEntries() const
{
    return std::max<UInt64>(1, (*getSettings())[MergeTreeSetting::shared_merge_tree_max_log_entries]);
}

SharedMergeTreePartAttemptPtr StorageSharedMergeTree::tryStartPart(
    const SharedMergeTreeSession::JoinedPtr & joined, char kind, const Strings & directories) const
{
    auto attempt = SharedMergeTreePartAttempt::tryStart(
        part_directories, overlay_disk, joined, kind, directories, [this] { updater->schedulePositionWrite(); }, log.load());
    if (!attempt)
        return nullptr;

    [[maybe_unused]] const auto archive_path = std::filesystem::path(relative_data_path) / directories.front() / "data.packed";
    fiu_do_on(FailPoints::smt_write_part_object_twice,
    {
        /// The writer removes this directory and writes the file again.
        overlay_disk->createDirectories(archive_path.parent_path());
        auto out = overlay_disk->writeFile(archive_path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, getWriteSettings());
        writeString("the first version of the file", *out);
        out->finalize();
    });
    fiu_do_on(FailPoints::smt_lose_part_object, { part_directories->createKey(archive_path); });

    return attempt;
}

String StorageSharedMergeTree::getPartDirectory(const String & part_name, const String & uid)
{
    return part_name + "_" + uid;
}

static void mountDirectory(
    DiskObjectStorage & disk, const std::string & directory, VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files)
{
    assert_cast<MetadataStorageFromMemory &>(*disk.getMetadataStorage()).mountDirectory(directory, std::move(files));
}

static ReadSettings disableCaches(ReadSettings settings)
{
    settings.enable_filesystem_cache = false;
    settings.use_page_cache_for_disks_without_file_cache = false;
    settings.use_page_cache_with_distributed_cache = false;
    settings.use_page_cache_for_object_storage = false;
    settings.use_page_cache_for_local_disks = false;
    return settings;
}

PackedFilesHeadPtr StorageSharedMergeTree::readMetadata(const PartRecord & record, const std::string & path, size_t size, const String & hash) const
{
    auto try_read = [&](const ReadSettings & settings)
    {
        auto res = PackedFilesHead::tryRead(overlay_disk, path, settings, size);
        return res && sipHash128String(res->getData().data(), size) == hash ? res : nullptr;
    };

    auto settings = getReadSettings();
    if (auto res = try_read(settings))
        return res;

    /// The bytes can come from a cache of this server. If its copy stayed there, each later attempt would find it again.
    const auto object = overlay_disk->getStorageObjects(path).front().remote_path;
    overlay_disk->getObjectStorage()->removeCacheIfExists(object);
    auto res = try_read(disableCaches(settings));
    if (!res)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The object {} of the part {} ({}) is damaged: the hash of its first {} bytes is not {}, as its record in Keeper says",
            object, record.name, record.uid, size, hash);

    LOG_WARNING(log, "The copy of the object {} of the part {} ({}) in a cache of this server was damaged. The object itself is good",
        object, record.name, record.uid);
    return res;
}

Manifest StorageSharedMergeTree::readManifest(const PartRecord & record) const
{
    /// As a file of the disk, so that the manifest is read through the same caches as the files of a part. Two statements can
    /// attach the same part at the same time, so each reader has a directory of its own.
    const auto directory = std::filesystem::path(relative_data_path)
        / fmt::format("manifest_{}_{}", getPartDirectory(record.name, record.uid), getRandomASCIIString(8));
    const auto path = directory / "manifest";
    VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files;
    files.push_back({"manifest", {StoredObject(getObjectPath(record.manifest->key), path, record.manifest->size)}, {}});
    mountDirectory(*overlay_disk, directory, std::move(files));
    SCOPE_EXIT_MEMORY_SAFE({ overlay_disk->removeRecursive(directory); });

    return parseRecord<Manifest>(readMetadata(record, path, record.manifest->size, record.metadata_hash)->getData());
}

void StorageSharedMergeTree::setBlockNumber(IMergeTreeDataPart & part, Int64 block_number)
{
    part.info.min_block = block_number;
    part.info.max_block = block_number;
    part.setName(part.getNewName(part.info));

    /// With `part_minmax_index_columns = 'with_block_number_offset'`, parts are skipped by the range of `_block_number`. So the index
    /// may never be older than the block number, or queries would leave out the rows of the part.
    const auto metadata_snapshot = part.getMetadataSnapshot();
    const auto settings = part.storage.getSettings();
    const auto columns = getMinMaxColumns(*metadata_snapshot, settings);
    const auto num_key_columns = getMinMaxColumns(*metadata_snapshot, settings, MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY).size();
    const auto old_index = part.getMinMaxIndex();
    if (columns.size() == num_key_columns && old_index->hyperrectangle.size() <= num_key_columns)
        return;
    auto index = std::make_shared<IMergeTreeDataPart::MinMaxIndex>(*old_index);
    if (!index->initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The part {} has no min-max index before its commit", part.name);
    /// The ranges of an earlier request go in any case: the setting can change between two requests. An unknown range skips nothing.
    index->hyperrectangle.erase(index->hyperrectangle.begin() + num_key_columns, index->hyperrectangle.end());
    index->hyperrectangle.resize(columns.size(), Range::createWholeUniverse());
    index->setComputedBlockColumns(part, part.rows_count, metadata_snapshot);
    part.setMinMaxIndex(std::move(index));
}

void StorageSharedMergeTree::moveToFinalDirectory(IMergeTreeDataPart & part, const String & uid)
{
    const auto directory_name = getPartDirectory(part.name, uid);
    part.is_temp = false;
    part.setUniqueName(directory_name);
    part.renameTo(directory_name, /*remove_new_dir_if_exists=*/ false);
}

MergeTreeData::MutableDataPartPtr StorageSharedMergeTree::openPart(
    const PartRecord & record, const std::optional<String> & small_files, bool load_archive)
{
    Stopwatch watch;
    ProfileEvents::Counters counters;
    ProfileEventsScope counters_scope(&counters);

    /// Nothing writes such a part yet, and its record has no hash of the manifest.
    if (record.manifest && record.storage == "packed")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The part {} has packed storage and a manifest, which is not supported", record.name);

    Manifest manifest;
    if (record.manifest)
        manifest = small_files ? parseRecord<Manifest>(*small_files) : readManifest(record);
    const auto & blobs = record.manifest ? manifest.blobs : record.blobs;

    const auto directory_name = getPartDirectory(record.name, record.uid);
    const auto directory = std::filesystem::path(relative_data_path) / directory_name;
    VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files;
    for (const auto & blob : blobs)
        files.push_back({blob.path, {StoredObject(getObjectPath(blob.key), directory / blob.path, blob.size)}, {}});
    for (auto & small_file : manifest.files)
        files.push_back({small_file.path, {}, std::move(small_file.data)});
    if (record.invalidated_columns)
        files.push_back({IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, {}, *record.invalidated_columns});
    mountDirectory(*overlay_disk, directory, std::move(files));

    MutableDataPartPtr part;
    try
    {
        fiu_do_on(FailPoints::smt_open_part_fail,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while the part {} is opened", record.name);
        });

        if (load_archive)
        {
            const auto path = directory / DataPartStorageOnDiskPacked::DATA_FILE_NAME;
            new_parts_loader->load(path, overlay_disk->getFileSize(path));
        }

        const auto volume = std::make_shared<SingleDiskVolume>("volume_" + record.name, overlay_disk, 0);
        auto builder = [&]
        {
            if (record.manifest)
                return getDataPartBuilder(record.name, volume, directory_name, getReadSettings(), PartDirIntent::OpenExisting);

            PackedPartHead head;
            /// All of this comes before anything parses an archive. The loader of projections would only log an exception and go on
            /// without the projection.
            head.data = small_files
                ? PackedFilesHead::create(*small_files)
                : readMetadata(record, directory / DataPartStorageOnDiskPacked::DATA_FILE_NAME, record.metadata_end, record.metadata_hash);
            for (const auto & projection : record.projections)
            {
                const auto name = projection.name + ".proj";
                head.projections.emplace(name, readMetadata(
                    record, directory / name / DataPartStorageOnDiskPacked::DATA_FILE_NAME, projection.metadata_end, projection.metadata_hash));
            }
            const auto part_storage = std::make_shared<DataPartStorageOnDiskPacked>(
                volume, relative_data_path, directory_name, getReadSettings(), /*initialize_=*/ true, head);
            return MergeTreeDataPartBuilder(*this, record.name, part_storage, getReadSettings(), PartDirIntent::OpenExisting);
        }();
        part = builder
            .withPartInfo(MergeTreePartInfo::fromPartName(record.name, format_version))
            .withPartFormatFromDisk()
            .build();
        part->setUniqueName(directory_name);
        part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);
        /// The file in the part can have an older one, see `SharedMergeTreePartAttempt::makeRecord`, or the one of the table from which the
        /// part was copied, which means nothing here.
        part->setMetadataVersion(record.metadata_version);
        part->modification_time = record.created;
        part->setTTLHashes({.rows = record.ttl_hash.value_or(""), .columns = record.column_ttl_hash.value_or("")});
        part->version->loadAndUpdateMetadata();

        if (part->checksums.getTotalChecksumHex() != record.checksum || part->rows_count != record.rows)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The part {} ({}) has {} rows and the checksum {}, but its record in Keeper says {} rows and the checksum {}",
                record.name, record.uid, part->rows_count, part->checksums.getTotalChecksumHex(), record.rows, record.checksum);
    }
    catch (...)
    {
        /// So that the next attempt finds no directory.
        part.reset();
        overlay_disk->removeRecursive(directory);
        throw;
    }

    writePartLog(PartLogElement::DOWNLOAD_PART, {}, watch.elapsed(), record.name, part, /*source_parts=*/ {}, /*merge_entry=*/ nullptr,
        std::make_shared<ProfileEvents::Counters::Snapshot>(counters.getPartiallyAtomicSnapshot()), /*mutation_ids=*/ {}, /*projections_duration_ms=*/ {});
    return part;
}

void StorageSharedMergeTree::takeSchemaOfLostTable(const TableState & lost)
{
    try
    {
        applySchema({lost.metadata, lost.columns, lost.metadata_version}, /*is_new=*/ false);
    }
    catch (Exception & e)
    {
        e.addMessage("The definition of {} is not the one of the lost table. Nothing was recovered yet, so DROP TABLE ... SYNC removes "
            "only this definition, unless the database is `Replicated`. After that, run the statement in `attach_query` of "
            "`system.shared_merge_tree_recoverable` with the name of this replica, and repeat SYSTEM RESTORE REPLICA", getStorageID().getNameForLogs());
        throw;
    }
}

VectorWithMemoryTracking<PartRecord> StorageSharedMergeTree::copyUncertainInserts(
    FoldedState & folded, const Recovering & reservation, const String & epoch, const CheckCancelled & check_cancelled,
    std::atomic<size_t> & damaged)
{
    const auto & lost = folded.state;
    const auto storage = overlay_disk->getObjectStorage();
    const DataLocation source{storage, getObjectPath(""), reservation.source, reservation.shards};
    const DataLocation target{storage, getObjectPath(""), reservation.incarnation, reservation.shards};
    takeSchemaOfLostTable(lost);
    /// The same statement can look for them several times.
    damaged = 0;
    const auto inserts = findUncertainInserts(source, lost, check_cancelled);

    /// Without those whose rows were dropped, because the state forgets them together with the rows.
    UnorderedSetWithMemoryTracking<std::string_view> known_tokens;
    for (const auto & token : lost.tokens)
        known_tokens.insert(token.hash);

    /// The first numbers belong to the parts of the state.
    const UInt64 first_counter = lost.parts.size() + lost.detached.size();
    VectorWithMemoryTracking<std::optional<PartRecord>> records(inserts.size());
    ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::REMOTE_FS_READ_THREAD_POOL);
    for (size_t i = 0; i < inserts.size(); ++i)
        runner.enqueueAndKeepTrack([&, i]
        {
            check_cancelled();
            const auto uid = AttemptID{epoch, 'c', first_counter + i}.toString();
            records[i] = copyUncertainInsert(source, inserts[i], target, uid, known_tokens, damaged);
        });
    for (auto & record : folded.records)
        if (record.unconfirmed && record.unconfirmed->status != "duplicate")
            runner.enqueueAndKeepTrack([&]
            {
                check_cancelled();
                markIfRepeated(record, known_tokens);
            });
    runner.waitForAllToFinishAndRethrowFirstError();

    VectorWithMemoryTracking<PartRecord> result;
    for (auto & record : records)
    {
        if (!record)
            continue;
        /// A later recovery keeps it, and the ones that it finds without it need none: the table never goes back to an older version than this.
        if (record->metadata_version > lost.metadata_version)
            record->unconfirmed->recovered_version = lost.metadata_version;
        result.push_back(std::move(*record));
    }
    LOG_INFO(log, "The table {} has {} inserts that are newer than its last state. Offering {} of them as detached parts",
        reservation.source, inserts.size(), result.size());
    return result;
}

void StorageSharedMergeTree::markIfRepeated(PartRecord & record, const UnorderedSetWithMemoryTracking<std::string_view> & known_tokens) const
{
    try
    {
        const auto tokens = readInsertTokens(*overlay_disk->getObjectStorage(), getObjectPath(""), record);
        if (!tokens.empty() && std::ranges::all_of(tokens, [&](const auto & token) { return known_tokens.contains(token); }))
            record.unconfirmed->status = "duplicate";
    }
    catch (...)
    {
        if (isQueryCancellation(std::current_exception()))
            throw;
        /// The other parts are not read here, either. Without the mark, somebody still has to look for double rows after attaching this one.
        LOG_WARNING(log, "Cannot find out whether the insert in the detached part {} was repeated: {}",
            record.name, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
}

std::optional<PartRecord> StorageSharedMergeTree::copyUncertainInsert(
    const DataLocation & source, const UncertainInsert & insert, const DataLocation & target, const String & uid,
    const UnorderedSetWithMemoryTracking<std::string_view> & known_tokens, std::atomic<size_t> & damaged)
{
    /// Whether an exception can tell something about the part.
    bool is_about_part = false;
    try
    {
        auto manifest = readUncertainInsert(source, insert, log.load(), damaged);
        if (!manifest)
            return {};

        const auto directory_name = "unconfirmed_" + uid;
        const auto directory = std::filesystem::path(relative_data_path) / directory_name;
        VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files;
        for (const auto & blob : manifest->blobs)
            files.push_back({blob.path, {StoredObject(getObjectPath(blob.key), directory / blob.path, blob.size)}, {}});
        for (const auto & small_file : manifest->files)
            files.push_back({small_file.path, {}, small_file.data});
        mountDirectory(*overlay_disk, directory, std::move(files));
        MutableDataPartPtr part;
        SCOPE_EXIT_MEMORY_SAFE({
            part.reset();
            overlay_disk->removeRecursive(directory);
        });

        is_about_part = true;
        const auto volume = std::make_shared<SingleDiskVolume>("volume_" + directory_name, overlay_disk, 0);
        part = getDataPartBuilder("all_0_0_0", volume, directory_name, getReadSettings(), PartDirIntent::OpenExisting)
            .withPartInfo(MergeTreePartInfo("all", 0, 0, 0))
            .withPartFormatFromDisk()
            .build();
        /// Only the part itself tells its partition. The first state of the new table gives it a block number.
        part->partition.load(*part);
        part->info.setPartitionId(part->partition.getID(part->getMetadataSnapshot()->getPartitionKey().sample_block));
        part->setName(part->getNewName(part->info));
        part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);
        /// They are only logged there.
        for (const auto & [name, projection] : part->getProjectionParts())
            if (projection->is_broken)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The projection {} is broken: {}", name, projection->getBrokenReason());

        String text;
        readStringUntilEOF(text, *part->getDataPartStorage().readFile(InsertTokens::file_name, getReadSettings(), std::nullopt));
        const auto tokens = parseRecord<InsertTokens>(text).tokens;
        const bool is_duplicate
            = !tokens.empty() && std::ranges::all_of(tokens, [&](const auto & token) { return known_tokens.contains(token); });

        auto record = describeCopiedPart(*part, *overlay_disk);

        is_about_part = false;
        const auto copied = SharedMergeTree::copyUncertainInsert(source, insert, std::move(*manifest), target, uid);
        is_about_part = true;

        record.uid = uid;
        record.own_blobs = copied.own_blobs;
        record.own_bytes = copied.own_bytes;
        record.unconfirmed = {.status = is_duplicate ? "duplicate" : insert.is_epoch_closed ? "closed" : "open", .written = insert.written};
        if (record.storage == "packed")
        {
            record.blobs = copied.manifest.blobs;
            record.checkOwnKeys(target.incarnation, target.shards);
        }
        else
        {
            const auto key = target.getPath(uid, copied.own_blobs - 1).substr(target.key_prefix.size());
            record.manifest = {key, copied.manifest_text.size()};
            record.metadata_hash = sipHash128String(copied.manifest_text);
            record.checkManifest(copied.manifest);
            record.checkOwnKeys(target.incarnation, target.shards, &copied.manifest);
        }
        /// It checks the record. Later, one that cannot be written would keep the whole table from being recovered, each time again.
        serializeRecord(record);
        LOG_INFO(log, "The insert {} with {} rows has become the detached part {}{}", insert.uid, record.rows, uid,
            is_duplicate ? ". The table knows all of its deduplication tokens, so it probably has the rows already" : "");
        return record;
    }
    catch (...)
    {
        const auto code = getCurrentExceptionCode();
        const auto exception = std::current_exception();
        if (!isQueryCancellation(exception) && isBeingDeleted(source, insert))
        {
            LOG_INFO(log, "Leaving out the insert {}, which has not finished: its objects are being deleted", insert.uid);
            return {};
        }
        /// An error of the server or of the object storage says nothing about the part, and the statement can be repeated.
        if (!is_about_part || isRetryableException(exception) || isQueryCancellation(exception) || code == ErrorCodes::S3_ERROR
            || code == ErrorCodes::AZURE_BLOB_STORAGE_ERROR)
            throw;
        /// The table can be used without it, and nothing deletes its objects. That is also right for a logical error, which would come again
        /// each time: one insert must not keep all other rows from the user.
        LOG_ERROR(log, "Leaving out the insert {}, although it has finished: its objects are not a part that can be used: {}",
            insert.uid, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        ++damaged;
        return {};
    }
}

void StorageSharedMergeTree::forgetPart(MutableDataPartPtr part)
{
    part->setState(DataPartState::DeleteOnDestroy);
}

bool StorageSharedMergeTree::removeUnusedParts()
{
    if (const auto unused_parts = grabOldParts(/*force=*/ true); !unused_parts.empty())
    {
        clearPartsFromFilesystemAndRollbackIfError(unused_parts, "unused");
        for (const auto & part : unused_parts)
            new_parts_loader->onForgotten(part->getDataPartStorage().getPartDirectory());
    }

    auto lock = readLockParts();
    return !getDataPartsStateRange(DataPartState::Outdated).empty();
}

namespace
{

/// Only a plain `SELECT` may leave out inserts that are still being loaded, as if it had come a moment earlier. A statement like
/// `INSERT SELECT` writes down what it has read. A replica that reads for another one has to know the parts that the other one names.
bool needsAllInserts(const Context & context)
{
    const auto query_status = context.getProcessListElementSafe();
    return !query_status || query_status->getQueryKind() != IAST::QueryKind::Select || context.canUseParallelReplicasOnFollower();
}

}

static std::function<void()> getCheckOfTimeLimit(const ContextPtr & local_context)
{
    return [query_status = local_context->getProcessListElementSafe()]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
    };
}

void StorageSharedMergeTree::waitForStateOfQuery(const ContextPtr & local_context, const CheckCancelled & check_cancelled) const
{
    const bool is_sequential = local_context->getSettingsRef()[Setting::select_sequential_consistency];
    /// With the reason, if there is no state to read or if only the newest one is allowed.
    const auto joined = is_sequential || !updater->isReadable() ? session->getJoined() : nullptr;
    updater->waitForQuery(is_sequential, needsAllInserts(*local_context), joined, check_cancelled);
}

MergeTreeData::DataPartsVector StorageSharedMergeTree::getDataPartsVectorForIntrospection(DataPartsKinds kinds, ContextPtr local_context) const
{
    const auto check_cancelled = getCheckOfTimeLimit(local_context);
    waitForStateOfQuery(local_context, check_cancelled);
    auto parts = updater->getOpenedParts(check_cancelled);
    updater->checkReadable();
    std::erase_if(parts, [&](const auto & part) { return !std::ranges::contains(kinds, part->info.getKind()); });
    return parts;
}

std::tuple<RangesInDataPartsPtr, MergeTreeData::DataPartsVectorPtr, SharedMergeTreeMutationsPtr, MergeTreeData::DataPartsVectorPtr>
StorageSharedMergeTree::getPartsForStorageSnapshot(ContextPtr local_context) const
{
    const auto check_cancelled = getCheckOfTimeLimit(local_context);
    /// A mutation in the background takes its parts here too, also on a server that nobody queries.
    if (local_context->getProcessListElementSafe())
        new_parts_loader->onQuery();
    waitForStateOfQuery(local_context, check_cancelled);

    /// After the wait, so that no mutation that the client knows is missing, and before the parts: a mutation that is added later is newer
    /// than this query, but one that is removed later can be needed for the parts.
    auto mutations = updater->getMutations();
    /// Usually all parts are open and none of them is a patch, and then all queries share one list. A part that is added unopened in the
    /// meantime changes the generation, and so does a patch.
    const auto generation = updater->getUnopenedGeneration();
    const auto patches_generation = updater->getPatchesGeneration();
    if (!updater->getUnopenedCount() && !updater->getPatchesCount())
    {
        auto [ranges, parts] = getPossiblySharedVisibleDataPartsRanges(local_context);
        if (generation == updater->getUnopenedGeneration() && patches_generation == updater->getPatchesGeneration())
        {
            updater->checkReadable();
            return {std::move(ranges), std::move(parts), std::move(mutations), nullptr};
        }
    }

    /// The patches from the same list as the parts, see `patches_of_parts`.
    auto parts = updater->getVisibleParts(check_cancelled);
    updater->checkReadable();
    const auto first_patch = std::ranges::stable_partition(parts, [](const auto & part) { return !part->info.isPatch(); }).begin();
    auto patches = std::make_shared<const DataPartsVector>(std::make_move_iterator(first_patch), std::make_move_iterator(parts.end()));
    parts.erase(first_patch, parts.end());
    auto ranges = std::make_shared<const RangesInDataParts>(parts);
    return {std::move(ranges), std::make_shared<const DataPartsVector>(std::move(parts)), std::move(mutations), std::move(patches)};
}

void StorageSharedMergeTree::checkAlterPartitionIsPossible(
    const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot, const Settings & settings, ContextPtr query_context) const
{
    for (const auto & command : commands)
    {
        const bool is_move_to_table = command.type == PartitionCommand::MOVE_PARTITION
            && command.move_destination_type == PartitionCommand::MoveDestinationType::TABLE;
        if (command.type != PartitionCommand::DROP_PARTITION && command.type != PartitionCommand::ATTACH_PARTITION
            && command.type != PartitionCommand::DROP_DETACHED_PARTITION && command.type != PartitionCommand::REPLACE_PARTITION
            && !is_move_to_table)
            throwNotImplemented(command.typeToString());
    }
    /// Only one commit can finish the entry of the database. If the server died before it, another replica would execute all commands again.
    if (commands.size() > 1 && query_context->getZooKeeperMetadataTransaction())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Several commands for partitions in one ALTER are not supported in a Replicated database. Use one ALTER for each of them");
    if (commands.size() > 1)
        checkSeveralAlterCommandsArePossible(query_context);
    MergeTreeData::checkAlterPartitionIsPossible(commands, metadata_snapshot, settings, query_context);
}

void StorageSharedMergeTree::checkSeveralAlterCommandsArePossible(const ContextPtr & query_context) const
{
    SharedMergeTreeDatabaseEntry::checkIsNotOnCluster(query_context, "An ALTER with several commands of different kinds, or with several partitions,");
}

IStorage::DataValidationTasksPtr StorageSharedMergeTree::getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr query_context)
{
    /// Throws if the table has no parts to show, because that does not mean that they are fine.
    auto parts = *std::get<1>(getPartsForStorageSnapshot(query_context));

    if (const auto * partition = std::get_if<ASTPtr>(&check_task_filter))
    {
        const auto partition_id = getPartitionIDFromQuery(*partition, query_context);
        std::erase_if(parts, [&](const auto & part) { return part->info.getPartitionId() != partition_id; });
    }
    else if (const auto * part_name = std::get_if<String>(&check_task_filter))
    {
        std::erase_if(parts, [&](const auto & part) { return part->name != *part_name; });
        if (parts.empty())
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "No such data part '{}' to check in table {}", *part_name, getStorageID().getNameForLogs());
    }
    return std::make_shared<PartValidationTasks>(std::move(parts), std::move(query_context));
}

std::exception_ptr StorageSharedMergeTree::explainMissingObject(const IMergeTreeDataPart & part) const
{
    return session->explainMissingObject(
        fmt::format("{} of the table {}", part.name, getStorageID().getNameForLogs()), updater->tryGetProtector(part));
}

void StorageSharedMergeTree::checkArchiveInMemory(const IMergeTreeDataPart & part) const
{
    const auto * packed = dynamic_cast<const DataPartStorageOnDiskPacked *>(&part.getDataPartStorage());
    const auto archive = packed ? packed->getArchiveInMemory() : nullptr;
    if (!archive)
        return;

    const auto path = std::filesystem::path(packed->getRelativePath()) / DataPartStorageOnDiskPacked::DATA_FILE_NAME;
    const auto object = PackedFilesHead::tryRead(overlay_disk, path, disableCaches(getReadSettings()), archive->getData().size());
    if (!object || object->getData() != archive->getData())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object of the part {} is not the same as the copy in the memory of this server", part.name);
}

std::exception_ptr StorageSharedMergeTree::explainFailedCheck(const IMergeTreeDataPart & part) const
{
    auto explanation = explainMissingObject(part);
    try
    {
        std::rethrow_exception(explanation);
    }
    catch (const Exception & e)
    {
        /// If the epoch was closed, the objects of a good part can be gone, and without Keeper nobody knows. So the statement has to
        /// fail. The interpreter would report other codes as a broken part.
        if (e.code() != ErrorCodes::CORRUPTED_DATA)
            throw Exception(ErrorCodes::ABORTED, "The check of the part {} has no result: {}", part.name, e.message());
    }
    return explanation;
}

CheckResult StorageSharedMergeTree::checkPart(const DataPartPtr & part) const
{
    try
    {
        /// Everything else is read from memory for a tiny part, but only its object lasts.
        checkArchiveInMemory(*part);
        for (const auto & [_, projection] : part->getProjectionParts())
            checkArchiveInMemory(*projection);
        bool is_broken_projection = false;
        checkDataPart(part, /*require_checksums=*/ true, is_broken_projection, /*is_cancelled=*/ [] { return false; }, /*throw_on_broken_projection=*/ true);
        return CheckResult(part->name, true, "");
    }
    catch (...)
    {
        if (isRetryableException(std::current_exception()))
            throw;
        auto error = std::current_exception();
        /// Asks for every error, because `checkDataPart` puts the one of a projection into another exception.
        auto explanation = explainFailedCheck(*part);
        if (isObjectStorageNotFoundException(error))
            error = std::move(explanation);
        tryLogException(error, log, fmt::format("The check of the part {} has failed", part->name));
        return CheckResult(part->name, false, getExceptionMessage(error, /*with_stacktrace=*/ false));
    }
}

std::optional<CheckResult> StorageSharedMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto & tasks = assert_cast<PartValidationTasks &>(*check_task_list);
    const size_t index = tasks.next.fetch_add(1);
    if (index >= tasks.parts.size())
        return {};

    /// Only reports. A part that this server cannot read can be fine for the other replicas.
    const auto & part = tasks.parts[index];
    auto result = checkPart(part);
    if (!tasks.context->getSettingsRef()[Setting::check_query_verify_projection_deleted_rows])
        return result;

    const bool was_fine = result.success;
    result = addProjectionContentsCheck(part, tasks.context, std::move(result));
    if (was_fine && !result.success)
    {
        /// An object that is gone because the epoch was closed looks like a broken projection there.
        try
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA, "{}", result.failure_message);
        }
        catch (...)
        {
            /// Ok: the explanation needs a current exception, because it quotes its message.
            explainFailedCheck(*part);
        }
    }
    return result;
}

bool StorageSharedMergeTree::waitForProcessingQueue(UInt64 max_wait_milliseconds, SyncReplicaMode, std::unordered_set<String>)
{
    /// All modes are the same here: there is no queue between the log and the parts, and which replica has written an entry
    /// makes no difference.
    if (!updater->waitForHead(session->getJoined(), getCheckCancelled(), max_wait_milliseconds))
        return false;
    updater->show(updater->getPosition());
    return true;
}

PartitionIdToMaxBlock StorageSharedMergeTree::getMaxAddedBlocks() const
{
    updater->waitForHead(session->getJoined(), getCheckCancelled());
    PartitionIdToMaxBlock res;
    for (const auto & part : updater->getSnapshot().parts)
    {
        auto & max_block = res[part.info.getPartitionId()];
        max_block = std::max(max_block, part.info.max_block);
    }
    return res;
}

std::optional<SharedMergeTreeSession::MemberObservation> StorageSharedMergeTree::observeReplica(
    const String & replica, const QueryStatusPtr & query_status) const
{
    if (replica == zookeeper_info.replica_name)
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Cannot drop the local replica {}. Run this on another server. "
            "DROP TABLE removes this replica, too, but in a Replicated database it drops the table on all servers", replica);
    if (query_status)
        query_status->checkTimeLimit();

    SharedMergeTreeSession::MemberObservation observed;
    if (!session->observeMember(replica, observed))
        return {};
    return observed;
}

bool StorageSharedMergeTree::dropReplica(
    const String & replica, SharedMergeTreeSession::MemberObservation & observed, const QueryStatusPtr & query_status)
{
    return session->removeMember(replica, observed, [&]
    {
        if (query_status)
            query_status->checkTimeLimit();
    });
}

CursorPromotersMap StorageSharedMergeTree::buildPromoters()
{
    throwNotImplemented("streaming queries");
}

void StorageSharedMergeTree::dropPartsNoWaitNoThrow(const Strings &)
{
    LOG_ERROR(log, "{} does not support the removal of parts yet, so nothing is removed", getName());
}

void StorageSharedMergeTree::attachRestoredParts(MutableDataPartsVector &&, const ContextPtr &, const std::optional<ZooKeeperRetriesInfo> &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts of a backup are attached by `restoreDataFromBackup`");
}

}
