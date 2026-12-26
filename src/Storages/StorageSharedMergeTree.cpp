#include <Storages/StorageSharedMergeTree.h>

#include <Backups/RestorerFromBackup.h>
#include <Core/ServerSettings.h>
#include <Core/ServerUUID.h>
#include <Core/Settings.h>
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
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/PartitionCommands.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsCollector.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSink.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/ProfileEventsScope.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeper.h>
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

#include <ranges>


namespace CurrentMetrics
{
    extern const Metric OptimizeFinalThreads;
    extern const Metric OptimizeFinalThreadsActive;
    extern const Metric OptimizeFinalThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event SharedMergeTreeMergeMutationAssignmentAttempt;
    extern const Event SharedMergeTreeMergeMutationAssignmentFailedWithConflict;
    extern const Event SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo;
    extern const Event SharedMergeTreeMergeMutationAssignmentSuccessful;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ASSIGN_OPTIMIZE;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_WAS_NOT_DROPPED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_experimental_replacing_merge_with_cleanup;
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsDeduplicateMergeProjectionMode deduplicate_merge_projection_mode;
    extern const MergeTreeSettingsBool enable_replacing_merge_with_cleanup_for_min_age_to_force_merge;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsUInt64 max_number_of_merges_with_ttl_in_pool;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsUInt64 packed_part_head_size;
    extern const MergeTreeSettingsBool shared_merge_tree_disable_merges_and_mutations_assignment;
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range;
    extern const MergeTreeSettingsBool table_disk;
    extern const MergeTreeSettingsBool table_readonly;
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
}

namespace FailPoints
{
    extern const char smt_assign_job_conflict[];
    extern const char smt_lose_part_object[];
    extern const char smt_open_part_fail[];
    extern const char smt_write_part_object_twice[];
}

namespace ServerSetting
{
    extern const ServerSettingsString shared_merge_tree_root_path;
}

namespace Setting
{
    extern const SettingsUInt64 max_partitions_per_insert_block;
    extern const SettingsBool optimize_skip_merged_partitions;
    extern const SettingsBool optimize_throw_if_noop;
    extern const SettingsUInt64 select_sequential_consistency;
}

using namespace SharedMergeTree;

namespace
{

/// The number of key prefixes over which the objects of a new table are spread.
constexpr UInt64 shards_of_new_table = 16;
/// The shutdown of a server must not take long because of commits whose outcome is unknown.
constexpr UInt64 max_resolve_on_shutdown_ms = 3000;

constexpr size_t max_table_object_size = 1 << 20;

/// Each one costs requests to Keeper, although memory says that there is something to merge.
constexpr size_t max_partitions_in_round = 3;

/// For a look at the parts in memory, before Keeper is asked.
class LocalMergePredicate final : public IMergePredicate
{
public:
    std::expected<void, PreformattedMessage> canMergeParts(const PartProperties & left, const PartProperties & right) const override
    {
        if (left.info.getPartitionId() != right.info.getPartitionId())
            return std::unexpected(PreformattedMessage::create("Parts {} and {} belong to different partitions", left.name, right.name));
        return {};
    }
    PartsRange getPatchesToApplyOnMerge(const PartsRange &) const override { return {}; }
};

std::expected<void, PreformattedMessage> checkNotPostponed(const SharedMergeTreeMergeHints & hints, const String & part_name, UInt64 now)
{
    if (hints.isPostponed(part_name, now))
        return std::unexpected(PreformattedMessage::create("The part {} is in another merge, or its last merge has failed", part_name));
    return {};
}

struct EmptyMutationsSnapshot final : public MergeTreeData::MutationsSnapshotBase
{
    using MutationsSnapshotBase::MutationsSnapshotBase;

    MutationCommands getOnFlyMutationCommandsForPart(const MergeTreeData::DataPartPtr &) const override { return {}; }
    std::shared_ptr<MergeTreeData::IMutationsSnapshot> cloneEmpty() const override { return std::make_shared<EmptyMutationsSnapshot>(); }
    NameSet getColumnsChangedOnFly() const override { return {}; }
};

struct PartValidationTasks final : public IStorage::DataValidationTasksBase
{
    explicit PartValidationTasks(MergeTreeData::DataPartsVector parts_) : parts(std::move(parts_)) {}

    size_t size() const override { return parts.size() - std::min(next.load(), parts.size()); }

    const MergeTreeData::DataPartsVector parts;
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
    , writer(*this)
    , merger_mutator(*this)
    , merge_hints(zookeeper_info_.replica_name)
{
    if (isFreshDefinition(mode))
        checkDefinition(metadata_);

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

    updater = std::make_unique<SharedMergeTreePartsUpdater>(*this, table_id_, getContext());
    session = std::make_unique<SharedMergeTreeSession>(
        getContext(), table_id_, getIdentity(zookeeper_info, table_id_, getContext()),
        SharedMergeTreeSession::Callbacks
        {
            .check_table = [this](const auto & table) { checkTable(table); },
            .load = [this](const auto & joined) { return updater->load(joined); },
            .activate = [this](const auto & joined) { updater->activate(joined); },
            .resume = [this](const auto & joined) { return updater->resume(joined); },
            .find_lost_entries = [this](auto & keeper, const auto & table) { return updater->findLostEntries(keeper, table); },
            .deactivate = [this](bool can_read) { updater->deactivate(can_read); },
        });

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

    /// Such a table can only have parts that consist of many files.
    if (!canUsePolymorphicParts())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} needs adaptive granularity, so the setting `index_granularity_bytes` cannot be 0", getName());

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

    updater->start();
    session->start();
    background_operations_assignee.start();
}

void StorageSharedMergeTree::shutdown(bool is_drop)
{
    std::lock_guard lock(shutdown_mutex);
    shutdown_called = true;

    merger_mutator.merges_blocker.cancelForever();
    stopMerges([](const auto &) { return true; });
    /// Waits for the merges in the background. A commit whose reply was lost is handed over to the updater.
    background_operations_assignee.finish();
    {
        /// An `OPTIMIZE` can still hand over a commit with an unknown outcome when it ends.
        std::unique_lock merges_lock(merges_mutex);
        merge_ended.wait(merges_lock, [this] { return running_merges.empty(); });
    }

    /// Afterwards nobody can ask any more, and the objects would stay.
    if (updater)
        updater->resolveCommits(max_resolve_on_shutdown_ms);
    /// Everything here can be repeated, because a late `startup` can overtake the first call.
    if (session)
        session->stop();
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
    auto plan = MergeTreeDataSelectExecutor(*this).read(
        column_names, storage_snapshot, query_info, local_context, max_block_size, num_streams,
        local_context->getPartitionIdToMaxBlock(getStorageID().uuid),
        /*enable_parallel_reading=*/ local_context->canUseParallelReplicasOnFollower());

    if (plan)
        query_plan = std::move(*plan);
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
    res.log_pointer = joined ? updater->getPosition() + 1 : 0;
    res.queue.queue_size = static_cast<UInt32>(updater->getUnopenedCount());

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

SinkToStoragePtr StorageSharedMergeTree::write(
    const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    /// A readonly replica refuses the insert before any row is read.
    session->getJoined();
    return std::make_shared<SharedMergeTreeSink>(
        *this, metadata_snapshot, local_context->getSettingsRef()[Setting::max_partitions_per_insert_block], local_context);
}

SharedMergeTreePartAttemptPtr StorageSharedMergeTree::startPart(
    const SharedMergeTreeSession::JoinedPtr & joined, char kind, const String & directory) const
{
    auto attempt = tryStartPart(joined, kind, directory);
    if (!attempt)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Two new parts are written to the directory {}", directory);
    return attempt;
}

SharedMergeTreePartAttemptPtr StorageSharedMergeTree::tryStartPart(
    const SharedMergeTreeSession::JoinedPtr & joined, char kind, const String & directory) const
{
    auto attempt = SharedMergeTreePartAttempt::tryStart(
        part_directories, overlay_disk, joined, kind, directory, [this] { updater->schedulePositionWrite(); }, log.load());
    if (!attempt)
        return nullptr;

    [[maybe_unused]] const auto archive_path = std::filesystem::path(relative_data_path) / directory / "data.packed";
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

Manifest StorageSharedMergeTree::readManifest(const PartRecord & record) const
{
    /// As a file of the disk, so that the manifest is read through the same caches as the files of a part.
    const auto directory = std::filesystem::path(relative_data_path) / ("manifest_" + getPartDirectory(record.name, record.uid));
    const auto path = directory / "manifest";
    VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files;
    files.push_back({"manifest", {StoredObject(getObjectPath(record.manifest->key), path, record.manifest->size)}, {}});
    mountDirectory(*overlay_disk, directory, std::move(files));
    SCOPE_EXIT_MEMORY_SAFE({ overlay_disk->removeRecursive(directory); });

    String contents;
    readStringUntilEOF(contents, *overlay_disk->readFile(path, getReadSettings(), record.manifest->size));
    if (contents.size() != record.manifest->size)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The manifest {} of the part {} has {} bytes, but its record in Keeper says {}",
            record.manifest->key, record.name, contents.size(), record.manifest->size);

    auto manifest = parseRecord<Manifest>(contents);
    record.checkManifest(manifest);
    return manifest;
}

void StorageSharedMergeTree::moveToFinalDirectory(IMergeTreeDataPart & part, const String & uid)
{
    const auto directory_name = getPartDirectory(part.name, uid);
    part.is_temp = false;
    part.setUniqueName(directory_name);
    part.renameTo(directory_name, /*remove_new_dir_if_exists=*/ false);
}

MergeTreeData::MutableDataPartPtr StorageSharedMergeTree::openPart(const PartRecord & record, const std::optional<String> & small_files)
{
    Stopwatch watch;
    ProfileEvents::Counters counters;
    ProfileEventsScope counters_scope(&counters);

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
    mountDirectory(*overlay_disk, directory, std::move(files));

    MutableDataPartPtr part;
    try
    {
        fiu_do_on(FailPoints::smt_open_part_fail,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while the part {} is opened", record.name);
        });

        const auto volume = std::make_shared<SingleDiskVolume>("volume_" + record.name, overlay_disk, 0);
        auto builder = [&]
        {
            if (record.manifest)
                return getDataPartBuilder(record.name, volume, directory_name, getReadSettings(), PartDirIntent::OpenExisting);

            PackedPartHead head;
            head.size_to_try = (*getSettings())[MergeTreeSetting::packed_part_head_size];
            if (small_files)
                head.data = PackedFilesHead::create(*small_files);
            else
                head.exact_size = record.metadata_end;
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
        part->modification_time = record.created;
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

void StorageSharedMergeTree::forgetPart(MutableDataPartPtr part)
{
    part->setState(DataPartState::DeleteOnDestroy);
}

bool StorageSharedMergeTree::removeUnusedParts()
{
    if (const auto unused_parts = grabOldParts(/*force=*/ true); !unused_parts.empty())
        clearPartsFromFilesystemAndRollbackIfError(unused_parts, "unused");

    auto lock = readLockParts();
    return !getDataPartsStateRange(DataPartState::Outdated).empty();
}

std::tuple<RangesInDataPartsPtr, MergeTreeData::DataPartsVectorPtr> StorageSharedMergeTree::getPartsForStorageSnapshot(ContextPtr local_context) const
{
    auto check_cancelled = [query_status = local_context->getProcessListElementSafe()]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
    };

    const bool is_sequential = local_context->getSettingsRef()[Setting::select_sequential_consistency];
    /// With the reason, if there is no state to read or if only the newest one is allowed.
    const auto joined = is_sequential || !updater->isReadable() ? session->getJoined() : nullptr;
    updater->waitForQuery(is_sequential, joined, check_cancelled);

    /// Usually all parts are open, and then all queries share one list. A part that is added unopened in the meantime changes
    /// the generation.
    const auto generation = updater->getUnopenedGeneration();
    if (!updater->getUnopenedCount())
    {
        auto res = getPossiblySharedVisibleDataPartsRanges(local_context);
        if (generation == updater->getUnopenedGeneration())
        {
            updater->checkReadable();
            return res;
        }
    }

    auto parts = updater->getOpenedParts(check_cancelled);
    updater->checkReadable();
    auto ranges = std::make_shared<const RangesInDataParts>(parts);
    return {std::move(ranges), std::make_shared<const DataPartsVector>(std::move(parts))};
}

StorageSharedMergeTree::MergeCandidates StorageSharedMergeTree::readMergeCandidates(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled) const
{
    auto to_set = [](const SharedMergeTreePartsUpdater::Snapshot & snapshot)
    {
        ActiveDataPartSet res;
        for (const auto & part : snapshot.parts)
            res.add(part.info, part.record->name);
        return res;
    };

    MergeCandidates res;
    res.joined = joined;

    /// This session has seen all entries that these parts come from, so what is read in it from now on is newer. A join reads the
    /// parts in the new session. If a new session goes on with the epoch, `SharedMergeTreePartsUpdater::resume` has checked that its
    /// log reaches as far as the parts. If the session changes now, `applyToHead` throws.
    const NameSet partition_ids{partition_id};
    auto before = to_set(updater->getSnapshot(partition_ids));
    auto apply_log = [&](zkutil::ZooKeeper &, const Strings &)
    {
        auto now = std::make_shared<SharedMergeTreePartsUpdater::Snapshot>(updater->applyToHead(joined, partition_ids, check_cancelled));
        res.snapshot = now;
        return to_set(*now);
    };
    res.predicate = std::make_shared<SharedMergeTreeMergePredicate>(
        *joined->keeper, SharedMergeTreeJobs(joined->table), std::move(before), apply_log, Strings{partition_id});
    /// After the log was applied, so that no source is newer than the structure of the merge.
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    res.metadata_snapshot = metadata_snapshot;
    return res;
}

std::unique_ptr<SharedMergeTreeJobs::Assignment> StorageSharedMergeTree::tryAssign(
    const MergeCandidates & candidates, const String & partition_id, const Job & job) const
{
    const auto & joined = *candidates.joined;
    fiu_do_on(FailPoints::smt_assign_job_conflict, { joined.keeper->set(joined.table->jobsPath(partition_id), "", -1); });
    return SharedMergeTreeJobs(joined.table).tryAssign(
        joined.keeper, joined.epoch, candidates.predicate->getPartition(partition_id), session->makeFence(joined), job);
}

std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> StorageSharedMergeTree::selectMerge(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const ChooseParts & choose_parts,
    const CheckCancelled & check_cancelled)
{
    if (merger_mutator.merges_blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Cancelled merging parts");

    SharedMergeTreeMergeTask::Selected res;
    res.table_lock = lockForShare(RWLockImpl::NO_QUERY, (*getSettings())[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled);
    res.metadata_snapshot = candidates.metadata_snapshot;

    auto choices = choose_parts(candidates);
    if (!choices)
        return std::unexpected(std::move(choices.error()));
    const auto & range = choices->front().range;

    /// Exactly the parts that the predicate has seen, and not those with the same names at a later moment.
    DataPartsVector parts;
    size_t bytes = 0;
    for (const auto & state : candidates.snapshot->parts)
    {
        if (parts.size() == range.size() || state.info != range[parts.size()].info)
            continue;
        parts.push_back(state.part);
        bytes += state.record->bytes;
        res.job.inputs.push_back(state.record->name);
        res.removed.push_back({state.record->uid, state.record->name, state.record->own_blobs, state.record->own_bytes, state.record->deps});
    }
    if (parts.size() != range.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Selected {} parts to merge, but only {} of them are candidates", range.size(), parts.size());

    res.future_part = std::make_shared<FutureMergedMutatedPart>();
    res.future_part->merge_type = choices->front().merge_type;
    if (isTTLMergeType(res.future_part->merge_type))
    {
        res.ttl_merge_slot = MergeList::TTLMergeSlot(getContext()->getMergeList());
        res.ttl_merge_time = [this, partition_id, type = res.future_part->merge_type] { merger_mutator.rollbackTTLMergeTime(partition_id, type); };
    }
    res.future_part->final = choices->front().merge_coverage == MergeCoverage::FullPartition;
    res.future_part->assign(std::move(parts), /*patch_parts_=*/ {}, /*projection=*/ nullptr);
    res.reserved_space = reserveSpace(bytes);
    res.future_part->updatePath(*this, res.reserved_space.get());

    /// Another query can select the same parts before either of them has a job. And a merge that has lost its job, for example
    /// because the session has ended, needs a moment to stop.
    res.attempt = tryStartPart(joined, 'm', "tmp_merge_" + res.future_part->name);
    if (!res.attempt)
        return std::unexpected(SelectMergeFailure{
            .reason = SelectMergeFailure::Reason::CANNOT_SELECT,
            .explanation = PreformattedMessage::create(
                "Another merge into the part {} has not ended on this server yet", res.future_part->name)});

    res.job.type = "merge";
    res.job.uid = res.attempt->uid();
    res.job.target = res.future_part->name;
    res.job.created = time(nullptr);
    try
    {
        res.assignment = tryAssign(candidates, partition_id, res.job);
    }
    catch (Exception & e)
    {
        /// Otherwise the background would select the same parts again and again.
        merge_hints.onFailed(res.job, SharedMergeTreeMergeHints::getTime());
        e.addMessage("while the merge of {} into {} ({}) was assigned", fmt::join(res.job.inputs, ", "), res.job.target, res.job.uid);
        throw;
    }
    return res;
}

bool StorageSharedMergeTree::tryAssignAgain(
    SharedMergeTreeMergeTask::Selected & selected, const SharedMergeTreeSession::JoinedPtr & joined, const CheckCancelled & check_cancelled) const
{
    const auto partition_id = selected.future_part->part_info.getPartitionId();
    while (true)
    {
        const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled);

        MergeTreeDataPartsVector parts;
        for (const auto & state : candidates.snapshot->parts)
        {
            if (parts.size() == selected.removed.size() || state.record->uid != selected.removed[parts.size()].uid)
                continue;
            if (!state.part || !candidates.predicate->canUsePartInMerges(state.record->name, state.info))
                return false;
            parts.push_back(state.part);
        }
        if (parts.size() != selected.removed.size())
            return false;

        const auto ranges = constructPartsRanges({std::move(parts)}, candidates.metadata_snapshot, getStoragePolicy(), time(nullptr));
        const auto & range = ranges.at(0);
        for (size_t i = 1; i < range.size(); ++i)
            if (!candidates.predicate->canMergeParts(range[i - 1], range[i]))
                return false;

        selected.assignment = tryAssign(candidates, partition_id, selected.job);
        if (selected.assignment)
            return true;

        /// Another job was assigned in the partition at the same moment. That does not mean that it has taken these sources, so look
        /// again and do not throw the finished part away.
        check_cancelled();
    }
}

void StorageSharedMergeTree::stopMerges(const std::function<bool(const SharedMergeTreeMergeTask &)> & predicate) noexcept
{
    std::lock_guard lock(merges_mutex);
    for (auto * merge : running_merges)
        if (predicate(*merge))
            merge->stop();
}

scope_guard StorageSharedMergeTree::registerMerge(SharedMergeTreeMergeTask & merge)
{
    scope_guard res = [this, &merge]
    {
        if (merge.isCommitted())
            merge_hints.onCommitted(merge.getJob(), SharedMergeTreeMergeHints::getTime());
        else if (!merge.hasFailed())
            merge_hints.onStopped(merge.getJob());

        std::lock_guard unregister_lock(merges_mutex);
        running_merges.erase(&merge);
        merge_ended.notify_all();
    };

    merge_hints.onStarted(merge.getJob());
    {
        std::lock_guard lock(merges_mutex);
        running_merges.insert(&merge);
    }

    /// Whatever was applied before the merge was in the list has not stopped it.
    const auto joined = session->tryGetJoined();
    size_t live_inputs = 0;
    for (const auto & part : updater->getSnapshot({merge.getPartitionId()}).parts)
        live_inputs += merge.hasInput(part.record->uid);
    if (shutdown_called || !joined || !merge.isOf(*joined) || live_inputs != merge.getJob().inputs.size())
        merge.stop();
    return res;
}

void StorageSharedMergeTree::onApplied(const LogEntry & entry) noexcept
{
    if (!entry.removed.empty())
        stopMerges([&](const auto & merge)
        {
            /// Its own commit removes its inputs too.
            return merge.getJob().uid != entry.id
                && std::ranges::any_of(entry.removed, [&](const auto & part) { return merge.hasInput(part.uid); });
        });

    if (entry.added.empty())
        return;
    /// Before `startup` and after `shutdown` this does nothing.
    background_operations_assignee.trigger();
}

void StorageSharedMergeTree::onJoined(const SharedMergeTreeSession::JoinedPtr & joined) noexcept
{
    stopMerges([&](const auto & merge) { return !merge.isOf(*joined); });
    merge_hints.onJoined();
}

ActionLock StorageSharedMergeTree::getActionLock(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return merger_mutator.merges_blocker.cancel();
    return {};
}

void StorageSharedMergeTree::onActionLockRemove(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        background_operations_assignee.trigger();
}

std::expected<void, SelectMergeFailure> StorageSharedMergeTree::optimizePartition(
    const String & partition_id, const OptimizeOptions & options, const MergeSelectorApplier * selector)
{
    auto check_cancelled = [&]
    {
        if (options.query_status)
            options.query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    /// A merge of a query runs in its own threads, but it counts for the limit of the pool. There is no slot while it waits.
    const auto executor = getContext()->getMergeMutateExecutor();
    size_t slots = 0;
    auto release_slot = [&] { executor->releaseTaskSlots(std::exchange(slots, 0)); };
    SCOPE_EXIT({ release_slot(); });

    /// For `FINAL`: what the partition was like at the first look. Under steady inserts its newest parts are never free, so only the
    /// parts up to `max_block` are merged. All inserts that were acknowledged before the query are in them.
    struct FirstLook
    {
        Int64 max_block = 0;
        UInt32 max_level = 0;
        Int32 metadata_version = 0;
    };
    std::optional<FirstLook> first;

    Int64 position = 0;
    bool is_busy = false;
    bool is_done = false;
    bool needs_slot = false;

    auto choose_parts = [&](const MergeCandidates & candidates) -> std::expected<MergeSelectorChoices, SelectMergeFailure>
    {
        auto cannot_select = [](PreformattedMessage reason)
        {
            return std::unexpected(SelectMergeFailure{SelectMergeFailure::Reason::CANNOT_SELECT, std::move(reason)});
        };

        if (options.deduplicate
            && (candidates.metadata_snapshot->getColumns() != options.deduplicate_metadata_snapshot->getColumns()
                || candidates.metadata_snapshot->getProjections() != options.deduplicate_metadata_snapshot->getProjections()))
            return cannot_select(PreformattedMessage::create("The table columns or projections changed while OPTIMIZE with DEDUPLICATE was running"));

        auto snapshot = candidates.snapshot;
        if (options.final)
        {
            if (!first)
            {
                first.emplace();
                first->metadata_version = candidates.metadata_snapshot->getMetadataVersion();
                for (const auto & part : snapshot->parts)
                {
                    first->max_block = std::max(first->max_block, part.info.max_block);
                    first->max_level = std::max(first->max_level, part.info.level);
                }
            }

            auto old_parts = std::make_shared<SharedMergeTreePartsUpdater::Snapshot>();
            old_parts->position = snapshot->position;
            for (const auto & part : snapshot->parts)
                if (part.info.min_block <= first->max_block)
                    old_parts->parts.push_back(part);
            snapshot = old_parts;

            /// Only a merge raises the level. So somebody else has merged all of these parts in the meantime, for example the same
            /// query on another replica. The log does not say whether that was with `DEDUPLICATE` or `CLEANUP`.
            is_done = !options.deduplicate && !options.cleanup && snapshot->parts.size() == 1
                && snapshot->parts.front().info.level > first->max_level
                && snapshot->parts.front().record->metadata_version >= first->metadata_version;
            if (is_done)
                return cannot_select(PreformattedMessage::create("Another merge has merged the partition"));

            position = snapshot->position;
            const auto & partition = candidates.predicate->getPartition(partition_id);
            is_busy = std::ranges::any_of(snapshot->parts, [](const auto & part) { return !part.part; })
                || std::ranges::any_of(partition.committing_blocks, [&](const auto & block) { return block.number <= first->max_block; })
                || std::ranges::any_of(partition.jobs, [&](const auto & listed)
                {
                    return std::ranges::any_of(listed.job.inputs, [&](const auto & input)
                    {
                        return MergeTreePartInfo::fromPartName(input, format_version).min_block <= first->max_block;
                    });
                });
        }

        const auto collector = std::make_shared<SharedMergeTreePartsCollector>(
            snapshot, [&](const auto & name, const auto & info) { return candidates.predicate->canUsePartInMerges(name, info); });
        auto choices = selector
            ? merger_mutator.selectPartsToMerge(collector, candidates.predicate, *selector, PartitionIdsHint{partition_id})
            : merger_mutator.selectAllPartsToMergeWithinPartition(
                candidates.metadata_snapshot, collector, candidates.predicate, partition_id, options.final, options.skip_merged_partitions);
        if (!choices)
            return choices;

        /// If this merge is refused later, an earlier one into the same part has not ended on this server yet.
        is_busy = options.final;
        if (!slots)
            slots = executor->tryReserveTaskSlots(1);
        needs_slot = !slots;
        if (needs_slot)
        {
            if (const auto type = choices->front().merge_type; isTTLMergeType(type))
                merger_mutator.rollbackTTLMergeTime(partition_id, type);
            return cannot_select(PreformattedMessage::create("All threads for merges are busy"));
        }
        return choices;
    };

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::optimizePartition");
    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    while (true)
    {
        check_cancelled();
        /// A part that is not open yet cannot be merged.
        updater->getOpenedParts(check_cancelled, partition_id);

        /// What was selected before still has the directory of the new part, so it goes first.
        selected = SharedMergeTreeMergeTask::Selected{};
        selected = selectMerge(session->getJoined(), partition_id, choose_parts, check_cancelled);
        if (selected && selected->assignment)
            break;
        /// Another job was assigned in the partition at the same moment. If it has taken these parts, the next look says so.
        if (selected)
            continue;

        if (is_done)
            return {};
        if (needs_slot)
        {
            slots = executor->reserveTaskSlots(1);
            if (!slots)
                throw Exception(ErrorCodes::ABORTED, "The threads for merges are shutting down");
            needs_slot = false;
            continue;
        }
        if (!is_busy || selected.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
            return std::unexpected(std::move(selected.error()));

        /// The log does not say that a job was given up, so it also looks from time to time.
        LOG_TRACE(log, "OPTIMIZE FINAL waits in the partition {}: {}", partition_id, selected.error().explanation.text);
        release_slot();
        updater->tryWaitForEntry(position + 1, /*timeout_ms=*/ 1000);
    }

    selected->deduplicate = options.deduplicate;
    selected->deduplicate_by_columns = options.deduplicate_by_columns;
    selected->cleanup = options.cleanup;
    const auto merge = std::make_shared<SharedMergeTreeMergeTask>(
        *this, std::move(*selected), [](bool) {}, CurrentThread::getGroup(), options.query_status);

    try
    {
        while (merge->executeStep())
            check_cancelled();
    }
    catch (...)
    {
        merge->cancel();
        throw;
    }

    /// The merge is committed, so nothing may turn it into an error any more. Usually the query returns when this server has applied
    /// it, so that it is visible in `system.parts`. Queries of the table wait for it in any case.
    try
    {
        updater->waitForEntry(merge->getEntry(), check_cancelled);
    }
    catch (...)
    {
        tryLogCurrentException(log, "A merge is committed, but the query does not wait until this server has applied it", LogsLevel::information);
    }
    return {};
}

std::expected<void, SelectMergeFailure> StorageSharedMergeTree::optimizeAllPartitions(const OptimizeOptions & options)
{
    struct State
    {
        Strings partition_ids;
        std::atomic<size_t> next = 0;
        std::mutex mutex;
        std::optional<SelectMergeFailure> failure;
    };
    const auto state = std::make_shared<State>();
    NameSet partition_ids;
    for (const auto & part : updater->getSnapshot().parts)
        partition_ids.insert(part.info.getPartitionId());
    state->partition_ids.assign(partition_ids.begin(), partition_ids.end());
    if (state->partition_ids.empty())
        return {};

    /// Each one waits for a slot of its own before it merges. More threads than slots would only wait.
    const auto executor = getContext()->getMergeMutateExecutor();
    const size_t max_threads = std::min(
        state->partition_ids.size(), std::max<size_t>(1, std::min(executor->getMaxTasksCount(), executor->getMaxThreads())));
    ThreadPool pool(
        CurrentMetrics::OptimizeFinalThreads, CurrentMetrics::OptimizeFinalThreadsActive, CurrentMetrics::OptimizeFinalThreadsScheduled, max_threads);
    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::MERGE_MUTATE);
    for (size_t i = 0; i < max_threads; ++i)
    {
        /// Everything by value, because the runner can outlive the variables above if a thread cannot be started.
        runner.enqueueAndKeepTrack([this, state, options]
        {
            try
            {
                for (size_t index = state->next++; index < state->partition_ids.size(); index = state->next++)
                {
                    const auto & partition_id = state->partition_ids[index];
                    auto result = optimizePartition(partition_id, options, /*selector=*/ nullptr);
                    if (result || result.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
                        continue;
                    /// For example, all of its rows have expired in the meantime.
                    if (updater->getSnapshot(NameSet{partition_id}).parts.empty())
                        continue;
                    std::lock_guard lock(state->mutex);
                    if (!state->failure)
                        state->failure = std::move(result.error());
                }
            }
            catch (...)
            {
                /// The query fails, so nobody begins with another partition.
                state->next = state->partition_ids.size();
                throw;
            }
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    if (state->failure)
        return std::unexpected(std::move(*state->failure));
    return {};
}

bool StorageSharedMergeTree::optimize(
    const ASTPtr &,
    const StorageMetadataPtr & query_metadata_snapshot,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr query_context)
{
    stopDelayingMergesAfterStartup();

    if (cleanup)
    {
        if (merging_params.mode != MergingParams::Mode::Replacing)
            throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE with CLEANUP table: only ReplacingMergeTree can be CLEANUP");
        if (!(*getSettings())[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Experimental merges with CLEANUP are not allowed");
    }
    if (deduplicate && query_metadata_snapshot->hasProjections())
    {
        const auto mode = (*getSettings())[MergeTreeSetting::deduplicate_merge_projection_mode];
        if (mode == DeduplicateMergeProjectionMode::THROW || mode == DeduplicateMergeProjectionMode::IGNORE)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "OPTIMIZE DEDUPLICATE query is not supported for table {} as it has projections. "
                "Please drop all projections manually before running the query, "
                "or set setting 'deduplicate_merge_projection_mode' to 'drop' or 'rebuild'",
                getStorageID().getTableName());
    }

    const auto & query_settings = query_context->getSettingsRef();
    const OptimizeOptions options{
        .query_status = query_context->getProcessListElementSafe(),
        .final = final,
        .skip_merged_partitions = query_settings[Setting::optimize_skip_merged_partitions],
        .deduplicate = deduplicate,
        .deduplicate_by_columns = deduplicate_by_columns,
        .deduplicate_metadata_snapshot = query_metadata_snapshot,
        .cleanup = cleanup};
    auto check_cancelled = [&]
    {
        if (options.query_status)
            options.query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    /// So that all inserts are merged that another server has acknowledged before this query.
    updater->waitForHead(session->getJoined(), check_cancelled);

    std::expected<void, SelectMergeFailure> result;
    if (partition)
    {
        result = optimizePartition(getPartitionIDFromQuery(partition, query_context), options, /*selector=*/ nullptr);
    }
    else if (final)
    {
        result = optimizeAllPartitions(options);
    }
    else
    {
        updater->getOpenedParts(check_cancelled);
        const auto max_bytes = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);
        const MergeSelectorApplier selector(
            {{max_bytes, CompactionStatistics::getMaxResultPartRowsCount(*this),
                CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(*this)}},
            /*merge_with_ttl_allowed_=*/ getTotalMergesWithTTLInMergeList() < (*getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool],
            /*aggressive_=*/ true,
            /*range_filter_=*/ nullptr,
            getStorageID());
        const auto partition_ids = merger_mutator.getPartitionsThatMayBeMerged(
            std::make_shared<SharedMergeTreePartsCollector>(
                std::make_shared<const SharedMergeTreePartsUpdater::Snapshot>(updater->getSnapshot()),
                [](const auto &, const auto &) -> std::expected<void, PreformattedMessage> { return {}; }),
            std::make_shared<LocalMergePredicate>(),
            selector);

        result = std::unexpected(SelectMergeFailure{
            SelectMergeFailure::Reason::CANNOT_SELECT,
            max_bytes ? PreformattedMessage::create("There is no partition with parts that need to be merged")
                      : PreformattedMessage::create("All threads for merges are busy")});
        for (const auto & partition_id : partition_ids)
        {
            result = optimizePartition(partition_id, options, &selector);
            if (result)
                break;
        }
    }

    /// Nothing is left to do.
    if (result || result.error().reason == SelectMergeFailure::Reason::NOTHING_TO_MERGE)
        return true;

    const auto & reason = result.error().explanation.text;
    LOG_INFO(log, "Cannot OPTIMIZE table: {}", reason);
    if (query_settings[Setting::optimize_throw_if_noop])
        throw Exception(ErrorCodes::CANNOT_ASSIGN_OPTIMIZE, "Cannot OPTIMIZE table: {}", reason);
    return false;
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
    return std::make_shared<PartValidationTasks>(std::move(parts));
}

std::optional<CheckResult> StorageSharedMergeTree::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto & tasks = assert_cast<PartValidationTasks &>(*check_task_list);
    const size_t index = tasks.next.fetch_add(1);
    if (index >= tasks.parts.size())
        return {};

    /// Only reports. A part that this server cannot read can be fine for the other replicas.
    const auto & part = tasks.parts[index];
    try
    {
        bool is_broken_projection = false;
        checkDataPart(part, /*require_checksums=*/ true, is_broken_projection, /*is_cancelled=*/ [] { return false; }, /*throw_on_broken_projection=*/ true);
        return CheckResult(part->name, true, "");
    }
    catch (...)
    {
        if (isRetryableException(std::current_exception()))
            throw;
        tryLogCurrentException(log, fmt::format("The check of the part {} has failed", part->name));
        return CheckResult(part->name, false, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
}

Strings StorageSharedMergeTree::getPartitionsToMerge(
    const SharedMergeTreeSession::JoinedPtr & joined, const MergeSelectorApplier & selector, bool only_small_merges)
{
    const auto now = SharedMergeTreeMergeHints::getTime();
    const auto snapshot = std::make_shared<const SharedMergeTreePartsUpdater::Snapshot>(updater->getSnapshot());
    const auto may_be_merged = merger_mutator.getPartitionsThatMayBeMerged(
        std::make_shared<SharedMergeTreePartsCollector>(
            snapshot, [&](const auto & name, const auto &) { return checkNotPostponed(merge_hints, name, now); }),
        std::make_shared<LocalMergePredicate>(),
        selector);
    if (may_be_merged.empty())
        return merge_hints.choosePartitions({}, only_small_merges, /*max_replicas=*/ 0, now);

    MapWithMemoryTracking<String, Int64> partitions;
    for (const auto & part : snapshot->parts)
    {
        const auto & partition_id = part.info.getPartitionId();
        if (!may_be_merged.contains(partition_id))
            continue;
        auto & max_block = partitions.emplace(partition_id, 0).first->second;
        max_block = std::max(max_block, part.info.max_block);
    }

    if (merge_hints.needsReplicas(now))
        merge_hints.setReplicas(joined->table->getMarker().incarnation, joined->table->readActiveReplicas(*joined->keeper), now);
    return merge_hints.choosePartitions(
        partitions, only_small_merges,
        (*getSettings())[MergeTreeSetting::shared_merge_tree_max_replicas_to_merge_parts_for_each_parts_range], now);
}

bool StorageSharedMergeTree::scheduleDataProcessingJob(BackgroundJobsAssignee & assignee)
{
    if (shutdown_called || merger_mutator.merges_blocker.isCancelled() || areMergesDelayedAfterStartup()
        || (*getSettings())[MergeTreeSetting::shared_merge_tree_disable_merges_and_mutations_assignment])
        return false;
    /// The merge would be refused by the memory limit, and then its parts would have to wait.
    if (!canEnqueueBackgroundTask())
        return false;
    /// 0 if all threads for merges are busy.
    const auto max_bytes = CompactionStatistics::getMaxSourcePartsBytesForMerge(*this);
    if (!max_bytes)
        return false;
    const auto joined = session->tryGetJoined();
    if (!joined)
        return false;

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::scheduleDataProcessingJob");
    const MergeSelectorApplier selector(
        {{max_bytes, CompactionStatistics::getMaxResultPartRowsCount(*this), CompactionStatistics::getMaxPartsToMergeAtOnceForMemory(*this)}},
        /*merge_with_ttl_allowed_=*/ getTotalMergesWithTTLInMergeList() < (*getSettings())[MergeTreeSetting::max_number_of_merges_with_ttl_in_pool],
        /*aggressive_=*/ false,
        /*range_filter_=*/ nullptr,
        getStorageID());
    const auto max_bytes_if_idle = CompactionStatistics::getMaxSourcePartsBytesForMerge(
        *this, getContext()->getMergeMutateExecutor()->getMaxTasksCount(), /*scheduled_tasks_count=*/ 0);
    const auto partitions = getPartitionsToMerge(joined, selector, /*only_small_merges=*/ max_bytes < max_bytes_if_idle);
    if (partitions.empty())
        return false;

    /// If Keeper is short of memory, inserts and signs of life are more important than jobs.
    auto permit = SharedMergeTreeKeeperBackoff::get(*joined->keeper)->tryStart();
    if (permit.remainingPauseMs())
        return false;

    auto check_cancelled = [this]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selected;
    const bool is_assigned = permit.run([&]
    {
        for (const auto & partition_id : partitions | std::views::take(max_partitions_in_round))
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentAttempt);
            selected = selectMerge(joined, partition_id, [&](const MergeCandidates & candidates)
            {
                const auto now = SharedMergeTreeMergeHints::getTime();
                for (const auto & listed : candidates.predicate->getPartition(partition_id).jobs)
                    merge_hints.onListedJob(listed.job, now);
                auto can_use_part = [&](const auto & name, const auto & info)
                {
                    auto res = candidates.predicate->canUsePartInMerges(name, info);
                    return res ? checkNotPostponed(merge_hints, name, now) : res;
                };
                return merger_mutator.selectPartsToMerge(
                    std::make_shared<SharedMergeTreePartsCollector>(candidates.snapshot, can_use_part),
                    candidates.predicate,
                    selector,
                    PartitionIdsHint{partition_id});
            }, check_cancelled);

            if (selected && selected->assignment)
                return true;
            if (selected)
            {
                ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithConflict);
                merge_hints.onConflict(partition_id);
                return false;
            }
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentFailedWithNothingToDo);
            merge_hints.onNothingSelected(partition_id, SharedMergeTreeMergeHints::getTime());
            LOG_TRACE(log, "Nothing to merge in the partition {}: {}", partition_id, selected.error().explanation.text);
        }
        return false;
    });
    if (!is_assigned)
        return false;
    ProfileEvents::increment(ProfileEvents::SharedMergeTreeMergeMutationAssignmentSuccessful);

    const auto settings = getSettings();
    selected->cleanup = merging_params.mode == MergingParams::Mode::Replacing && selected->future_part->final
        && (*settings)[MergeTreeSetting::allow_experimental_replacing_merge_with_cleanup]
        && (*settings)[MergeTreeSetting::enable_replacing_merge_with_cleanup_for_min_age_to_force_merge]
        && (*settings)[MergeTreeSetting::min_age_to_force_merge_seconds]
        && (*settings)[MergeTreeSetting::min_age_to_force_merge_on_partition_only];

    /// Its thread is free now. The commit itself triggers the next round too, but usually before that.
    auto on_completed = [this](bool) { background_operations_assignee.trigger(); };
    return assignee.scheduleMergeMutateTask(std::make_shared<SharedMergeTreeMergeTask>(
        *this, std::move(*selected), on_completed, /*query_thread_group=*/ nullptr, /*query_status_=*/ nullptr));
}

bool StorageSharedMergeTree::waitForProcessingQueue(UInt64 max_wait_milliseconds, SyncReplicaMode, std::unordered_set<String>)
{
    /// All modes are the same here: there is no queue between the log and the parts, and which replica has written an entry
    /// makes no difference.
    return updater->waitForHead(session->getJoined(), getCheckCancelled(), max_wait_milliseconds);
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
