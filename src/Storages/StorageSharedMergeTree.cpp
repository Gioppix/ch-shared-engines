#include <Storages/StorageSharedMergeTree.h>

#include <Backups/RestorerFromBackup.h>
#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/StoragePolicy.h>
#include <IO/ReadSettings.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/PartitionCommands.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <base/EnumReflection.h>
#include <base/getFQDNOrHostName.h>

#include <boost/algorithm/string/case_conv.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int NOT_IMPLEMENTED;
    extern const int TABLE_WAS_NOT_DROPPED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsBool table_disk;
    extern const MergeTreeSettingsBool table_readonly;
}

namespace ServerSetting
{
    extern const ServerSettingsString shared_merge_tree_root_path;
}

namespace Setting
{
    extern const SettingsUInt64 select_sequential_consistency;
}

using namespace SharedMergeTree;

namespace
{

/// The number of key prefixes over which the objects of a new table are spread.
constexpr UInt64 shards_of_new_table = 16;

constexpr size_t max_table_object_size = 1 << 20;

struct EmptyMutationsSnapshot final : public MergeTreeData::MutationsSnapshotBase
{
    using MutationsSnapshotBase::MutationsSnapshotBase;

    MutationCommands getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr &) const override { return {}; }
    std::shared_ptr<MergeTreeData::IMutationsSnapshot> cloneEmpty() const override { return std::make_shared<EmptyMutationsSnapshot>(); }
    NameSet getColumnsChangedOnFly() const override { return {}; }
};

struct EmptyDataValidationTasks final : public IStorage::DataValidationTasksBase
{
    size_t size() const override { return 0; }
};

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
    const ZooKeeperRetriesInfo & create_query_zookeeper_retries_info)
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
{
    if (isFreshDefinition(mode))
        checkDefinition(metadata_);

    initializeOverlay();

    /// The tree of files is always empty here. If this file was missing, it would be written to object storage.
    overlay_disk->createDirectories(relative_data_path_);
    auto tx = overlay_disk->getMetadataStorage()->createTransaction();
    tx->writeInlineDataToFile(
        (std::filesystem::path(relative_data_path_) / FORMAT_VERSION_FILE_NAME).string(),
        toString(MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING.toUnderType()));
    tx->commit(NoCommitOptions{});

    initializeDirectoriesAndFormatVersion(relative_data_path_, /*attach=*/ true, /*date_column_name=*/ "");
    loadDataParts(/*skip_sanity_checks=*/ false, /*expected_parts=*/ {});

    session = std::make_unique<SharedMergeTreeSession>(
        getContext(), table_id_, getIdentity(zookeeper_info, table_id_, getContext()),
        [this](const SharedMergeTreeKeeper::OpenResult & table) { checkTable(table); });

    /// Before the definition is written on this server: `ATTACH` never takes a name that it does not find.
    if (!expectsExistingState(mode))
        session->create(getDefinition(), create_query_zookeeper_retries_info);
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

void StorageSharedMergeTree::checkDefinition(const StorageInMemoryMetadata & metadata_) const
{
    const auto settings = getSettings();

    if (metadata_.hasUniqueKey())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not support UNIQUE KEY", getName());

    if (metadata_.hasAnyMoveTTL())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} has only one disk, so it does not support TTL ... TO DISK and TTL ... TO VOLUME", getName());

    const std::initializer_list<std::pair<bool, std::string_view>> unsupported_settings =
    {
        {(*settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication], "allow_remote_fs_zero_copy_replication"},
        {(*settings)[MergeTreeSetting::leader_election], "leader_election"},
        {(*settings)[MergeTreeSetting::table_disk], "table_disk"},
        {(*settings)[MergeTreeSetting::table_readonly], "table_readonly"},
    };
    for (const auto & [enabled, name] : unsupported_settings)
    {
        if (enabled)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not support the setting `{}`", getName(), name);
    }
}

void StorageSharedMergeTree::initializeOverlay()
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

    /// Without an attempt there is no key, so a file that is not part of a new data part cannot be written.
    overlay_disk = disk->wrapWithMemoryMetadata([](const std::string & path) -> ObjectStorageKey
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SharedMergeTree cannot write the file {}", path);
    });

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

    definition.write_table_object = [this, storage](const TableObject & object)
    {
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

void StorageSharedMergeTree::checkTable(const SharedMergeTreeKeeper::OpenResult & table) const
{
    const auto & marker = table.table->getMarker();
    const auto & registry = table.table->getRegistry();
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
    if (!storage->tryGetObjectMetadata(path, /*with_tags=*/ false))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST,
            "The object {} of the table at {} does not exist on the disk {}. Either the disk uses another object storage than the other replicas, or data was lost",
            path, zookeeper_info.path, overlay_disk->getName());

    const auto object = parseRecord<TableObject>(
        storage->readSmallObjectAndGetObjectMetadata(StoredObject(path), getContext()->getReadSettings(), max_table_object_size).data);
    if (object.incarnation != marker.incarnation || object.table_path != zookeeper_info.path || object.root != marker.root
        || object.root_id != marker.root_id || object.shards != marker.shards)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {} describes another table than the one at {}", path, zookeeper_info.path);

    /// Strict, since the structure of a table cannot change yet.
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    const auto columns = ColumnsDescription::parse(table.columns);
    const auto metadata = ReplicatedMergeTreeTableMetadata::parseAndNormalize(
        table.metadata, columns,
        metadata_snapshot->add_minmax_index_for_numeric_columns,
        metadata_snapshot->add_minmax_index_for_string_columns,
        getContext());
    const bool is_metadata_equal = ReplicatedMergeTreeTableMetadata(*this, metadata_snapshot).checkEquals(
        metadata, metadata_snapshot->columns, metadata_snapshot->virtuals, getStorageID().getNameForLogs(), getContext());

    if (!is_metadata_equal || columns != metadata_snapshot->getColumns())
        throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS,
            "The structure of the table at {} is different from the local one. Local columns:\n{}\nColumns in Keeper:\n{}",
            zookeeper_info.path, metadata_snapshot->getColumns().toString(/*include_comments=*/ true), table.columns);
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

    session->start();
}

void StorageSharedMergeTree::shutdown(bool)
{
    std::lock_guard lock(shutdown_mutex);
    shutdown_called = true;

    /// Everything here can be repeated, because a late `startup` can overtake the first call.
    if (session)
        session->stop();

    stopOutdatedAndUnexpectedDataPartsLoadingTask();
    background_operations_assignee.finish();
    background_streaming_assignee.finish();
    background_moves_assignee.finish();
}

void StorageSharedMergeTree::drop()
{
    shutdown(/*is_drop=*/ true);

    /// Without `SYNC` this runs on a background thread.
    const auto query_context = CurrentThread::tryGetQueryContext();
    const auto query_status = query_context ? query_context->getProcessListElementSafe() : nullptr;
    session->leave([&]
    {
        if (query_status)
            query_status->checkTimeLimit();
        if (DatabaseCatalog::instance().isShuttingDown())
            throw Exception(ErrorCodes::ABORTED, "The server is shutting down. The table is dropped after the next start");
    });

    /// Only the files in memory. The records of all blobs are marked as shared, so nothing is deleted in object storage.
    dropAllData();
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
    session->getJoined();
    if (local_context->getSettingsRef()[Setting::select_sequential_consistency])
        throwNotImplemented("the setting `select_sequential_consistency`");

    auto plan = MergeTreeDataSelectExecutor(*this).read(
        column_names, storage_snapshot, query_info, local_context, max_block_size, num_streams,
        local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        /*enable_parallel_reading=*/ local_context->canUseParallelReplicasOnFollower());

    if (plan)
        query_plan = std::move(*plan);
}

bool StorageSharedMergeTree::supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    /// In these cases `read` throws, and a count must not hide that.
    if (isTableReadOnly() || query_context->getSettingsRef()[Setting::select_sequential_consistency])
        return false;
    return MergeTreeData::supportsTrivialCountOptimization(storage_snapshot, query_context);
}

std::optional<UInt64> StorageSharedMergeTree::totalRows(ContextPtr) const
{
    return getTotalActiveSizeInRows();
}

std::optional<UInt64> StorageSharedMergeTree::totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr query_context) const
{
    return totalRowsByPartitionPredicateImpl(filter_actions_dag, query_context, RangesInDataParts(getDataPartsVectorForInternalUsage()));
}

std::optional<UInt64> StorageSharedMergeTree::totalBytes(ContextPtr) const
{
    return getTotalActiveSizeInBytes();
}

std::optional<UInt64> StorageSharedMergeTree::totalBytesUncompressed(const Settings &) const
{
    UInt64 res = 0;
    auto lock = readLockParts();
    for (const auto & part : getDataPartsStateRange(DataPartState::Active, MergeTreePartInfo::Kind::Regular))
        res += part->getBytesUncompressedOnDisk();
    return res;
}

MergeTreeData::MutationsSnapshotPtr StorageSharedMergeTree::getMutationsSnapshot(const IMutationsSnapshot::Params & params) const
{
    return std::make_shared<EmptyMutationsSnapshot>(params, MutationCounters{}, DataPartsVector{});
}

std::unique_ptr<MergeTreeSettings> StorageSharedMergeTree::getDefaultSettings() const
{
    return std::make_unique<MergeTreeSettings>(getContext()->getReplicatedMergeTreeSettings());
}

bool StorageSharedMergeTree::isTableReadOnly() const
{
    return !session->tryGetJoined();
}

time_t StorageSharedMergeTree::getAbsoluteDelay() const
{
    /// A readonly replica does not learn about new parts.
    const time_t since = session->getReadonlyStartTime();
    return since ? std::max<time_t>(0, time(nullptr) - since) : 0;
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
    res.log_pointer = joined ? joined->head + 1 : 0;

    if (!with_zk_fields || !joined)
        return;

    try
    {
        const auto & keeper = joined->keeper;
        const auto & table = *joined->table;

        for (const auto & name : keeper->getChildren(table.logPath()))
            res.log_max_index = std::max<UInt64>(res.log_max_index, SharedMergeTreeKeeper::parseLogName(name));

        const auto names = keeper->getChildren(zookeeper_info.path + "/members");
        Strings paths;
        for (const auto & name : names)
            paths.push_back(table.replicaPath(name));
        auto members = keeper->tryGet(paths);

        for (size_t i = 0; i < names.size(); ++i)
        {
            /// Dropped in the meantime.
            if (members[i].error == Coordination::Error::ZNONODE)
                continue;
            const bool is_active = keeper->exists(table.activePath(parseRecord<Replica>(members[i].data).epoch));
            res.replica_is_active.emplace(names[i], is_active);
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

SinkToStoragePtr StorageSharedMergeTree::write(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, bool)
{
    throwNotImplemented("INSERT");
}

bool StorageSharedMergeTree::optimize(const ASTPtr &, const StorageMetadataPtr &, const ASTPtr &, bool, bool, const Names &, bool, ContextPtr)
{
    throwNotImplemented("OPTIMIZE");
}

void StorageSharedMergeTree::alter(const AlterCommands &, ContextPtr, AlterLockHolder &, DDLGuardPtr &)
{
    throwNotImplemented("ALTER");
}

void StorageSharedMergeTree::checkAlterIsPossible(const AlterCommands &, ContextPtr) const
{
    throwNotImplemented("ALTER");
}

void StorageSharedMergeTree::checkAlterPartitionIsPossible(const PartitionCommands &, const StorageMetadataPtr &, const Settings &, ContextPtr) const
{
    throwNotImplemented("ALTER of partitions");
}

void StorageSharedMergeTree::checkMutationIsPossible(const MutationCommands &, const Settings &) const
{
    throwNotImplemented("mutations");
}

void StorageSharedMergeTree::mutate(const MutationCommands &, ContextPtr)
{
    throwNotImplemented("mutations");
}

std::expected<void, PreformattedMessage> StorageSharedMergeTree::supportsLightweightUpdate() const
{
    return std::unexpected(PreformattedMessage::create("{} does not support lightweight updates yet", getName()));
}

QueryPipeline StorageSharedMergeTree::updateLightweight(const MutationCommands &, ContextPtr)
{
    throwNotImplemented("lightweight updates");
}

void StorageSharedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &)
{
    throwNotImplemented("TRUNCATE");
}

void StorageSharedMergeTree::backupData(BackupEntriesCollector &, const String &, const std::optional<ASTs> &)
{
    throwNotImplemented("BACKUP");
}

void StorageSharedMergeTree::restoreDataFromBackup(RestorerFromBackup &, const String &, const std::optional<ASTs> &)
{
    throwNotImplemented("RESTORE");
}

IStorage::DataValidationTasksPtr StorageSharedMergeTree::getCheckTaskList(const CheckTaskFilter &, ContextPtr)
{
    /// A readonly table shows no parts, which does not mean that they are fine.
    session->getJoined();
    return std::make_shared<EmptyDataValidationTasks>();
}

std::optional<CheckResult> StorageSharedMergeTree::checkDataNext(DataValidationTasksPtr &)
{
    return {};
}

bool StorageSharedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee &)
{
    return false;
}

bool StorageSharedMergeTree::waitForProcessingQueue(UInt64, SyncReplicaMode, std::unordered_set<String>)
{
    throwNotImplemented("SYSTEM SYNC REPLICA");
}

PartitionIdToMaxBlock StorageSharedMergeTree::getMaxAddedBlocks() const
{
    throwNotImplemented("the setting `select_sequential_consistency`");
}

bool StorageSharedMergeTree::dropReplica(const String & replica, const QueryStatusPtr & query_status)
{
    if (replica == zookeeper_info.replica_name)
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Cannot drop the local replica {}. Use DROP TABLE instead", replica);

    return session->removeMember(replica, [&]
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

void StorageSharedMergeTree::dropPart(const String &, bool, ContextPtr)
{
    throwNotImplemented("DROP PART");
}

void StorageSharedMergeTree::dropPartition(const ASTPtr &, bool, ContextPtr)
{
    throwNotImplemented("DROP PARTITION");
}

PartitionCommandsResultInfo StorageSharedMergeTree::attachPartition(const PartitionCommand &, const StorageMetadataPtr &, ContextPtr)
{
    throwNotImplemented("ATTACH PARTITION");
}

void StorageSharedMergeTree::replacePartitionFrom(const StoragePtr &, const ASTPtr &, bool, ContextPtr)
{
    throwNotImplemented("REPLACE PARTITION");
}

void StorageSharedMergeTree::movePartitionToTable(const StoragePtr &, const ASTPtr &, ContextPtr)
{
    throwNotImplemented("MOVE PARTITION");
}

void StorageSharedMergeTree::attachRestoredParts(MutableDataPartsVector &&, const ContextPtr &, const std::optional<ZooKeeperRetriesInfo> &)
{
    throwNotImplemented("RESTORE");
}

}
