#include <Storages/StorageSharedMergeTree.h>

#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryWrappedWith.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupSettings.h>
#include <Backups/BackupUtils.h>
#include <Databases/DatabasesCommon.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>


/// `BACKUP` of `SharedMergeTree`, see section 7 of the design.

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_BACKUP_TABLE;
    extern const int INCONSISTENT_METADATA_FOR_BACKUP;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace FailPoints
{
    extern const char smt_backup_may_hold_no_entry[];
    extern const char smt_backup_pause_before_open[];
    extern const char smt_backup_pause_before_parts[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds shared_merge_tree_backup_mutations_timeout;
}

namespace
{

/// Far below the length of the log at which inserts are delayed.
constexpr size_t max_held_entries = 10000;
constexpr std::chrono::milliseconds check_mutations_period{1000};

/// A file of a part. Keeps the part until the file is copied, and with it the log entry that has removed the part.
class BackupEntryOfHeldPart : public BackupEntryWrappedWith<std::shared_ptr<SharedMergeTreePartsUpdater::TrackedPart>>
{
public:
    BackupEntryOfHeldPart(
        BackupEntryPtr entry_, const std::shared_ptr<SharedMergeTreePartsUpdater::TrackedPart> & part,
        std::shared_ptr<const std::atomic<size_t>> removing_entries_, const String & table_name_)
        : BackupEntryWrappedWith(std::move(entry_), part), removing_entries(std::move(removing_entries_)), table_name(table_name_)
    {
    }

    /// Called before each file is copied.
    DiskPtr getDisk() const override
    {
        size_t limit = max_held_entries;
        fiu_do_on(FailPoints::smt_backup_may_hold_no_entry, { limit = 0; });
        if (const size_t count = *removing_entries; count > limit)
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "The BACKUP of the table {} holds back {} entries of its log, more than {}, because its parts were merged or dropped since it has "
                "begun. Back up its partitions one after the other, or when there are fewer inserts", table_name, count, limit);
        return BackupEntryWrappedWith::getDisk();
    }

private:
    const std::shared_ptr<const std::atomic<size_t>> removing_entries;
    const String table_name;
};

/// Whether the rows of a backup are right without this mutation. RESTORE ignores mutations, so every other one has to be behind all parts:
/// the client was told that it is accepted. A command that nobody has thought of here counts as one that changes rows. `MATERIALIZE TTL` is
/// one of them: a part in a backup has the bounds of its TTL, but not for which TTL they are, and `MergeTree` deletes rows by them.
bool canBeMissing(const MutationCommands & commands)
{
    return std::ranges::all_of(commands, [](const auto & command)
    {
        return command.type == MutationCommand::MATERIALIZE_INDEX || command.type == MutationCommand::MATERIALIZE_PROJECTION
            || command.type == MutationCommand::MATERIALIZE_STATISTICS;
    });
}

struct Incomplete
{
    String reason;
    bool ends_by_itself = true;
};

/// The first part that cannot be in a backup as it is, because nothing would complete it after a RESTORE.
std::optional<Incomplete> findIncompletePart(const SharedMergeTreePartsUpdater::HeldParts & held)
{
    const auto & mutations = *held.mutations;
    MapWithMemoryTracking<String, const MergeTreePartInfo *> newest_patches;
    for (const auto & patch : held.patches)
    {
        auto & newest = newest_patches[patch.getOriginalPartitionId()];
        if (!newest || newest->getDataVersion() < patch.getDataVersion())
            newest = &patch;
    }

    for (const auto & tracked : held.parts)
    {
        const auto & info = tracked->info;
        const auto & record = *tracked->record;
        /// The same rule as for `DETACH`.
        if (const auto it = newest_patches.find(info.getPartitionId());
            it != newest_patches.end() && info.getDataVersion() < it->second->getDataVersion())
            return Incomplete{fmt::format(
                "the lightweight UPDATE of the patch part {} is not applied to the part {} yet. ALTER TABLE ... APPLY PATCHES does that",
                it->second->getPartNameV1(), record.name)};

        if (record.metadata_version < mutations.getAltered())
        {
            for (const auto & [id, entry] : mutations.getEntries())
                if (entry->isAlterMutation() && record.metadata_version < entry->alter_version)
                    return Incomplete{fmt::format("the mutation {} of an ALTER has not reached the part {} yet", id, record.name)};
            return Incomplete{
                fmt::format("the part {} has the structure from before an ALTER whose mutation was killed. "
                    "OPTIMIZE TABLE ... PARTITION ... FINAL gives it the present structure", record.name),
                /*ends_by_itself=*/ false};
        }

        const auto in_partition = mutations.getByPartition().find(info.getPartitionId());
        if (in_partition == mutations.getByPartition().end())
            continue;
        for (auto it = in_partition->second.upper_bound(info.getDataVersion()); it != in_partition->second.end(); ++it)
            if (!canBeMissing(it->second->commands))
                return Incomplete{fmt::format("the mutation {} has not reached the part {} yet", it->second->znode_name, record.name)};
    }
    return {};
}

}

void StorageSharedMergeTree::applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const
{
    /// The file with the definition is written a moment after an `ALTER`.
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    applyMetadataChangesToCreateQuery(create_query, *metadata_snapshot, getContext(), /*validate_new_create_query=*/ false);
}

std::pair<SharedMergeTreePartsUpdater::HeldParts, StorageMetadataPtr> StorageSharedMergeTree::holdCompleteParts(
    const std::optional<NameSet> & partition_ids, const CheckCancelled & check_cancelled)
{
    const auto deadline = std::chrono::steady_clock::now()
        + std::chrono::seconds((*getSettings())[MergeTreeSetting::shared_merge_tree_backup_mutations_timeout].totalSeconds());
    bool has_waited = false;
    while (true)
    {
        /// Everything that was acknowledged before the BACKUP has begun is in it.
        updater->waitForHead(session->getJoined(), check_cancelled);

        /// An `ALTER` changes first the mutations, then the structure and then the parts. So if the structure is the same before and after,
        /// the parts belong to it, or the mutations have the one of the `ALTER` already, and then the parts are not complete.
        const auto metadata_before = getInMemoryMetadataPtr(nullptr, /*bypass_metadata_cache=*/ true);
        auto held = updater->holdParts(partition_ids);
        updater->checkReadable();
        const auto metadata_snapshot = getInMemoryMetadataPtr(nullptr, /*bypass_metadata_cache=*/ true);
        if (metadata_before->getMetadataVersion() != metadata_snapshot->getMetadataVersion())
            continue;

        const auto incomplete = findIncompletePart(held);
        if (!incomplete)
            return {std::move(held), metadata_snapshot};

        /// The parts must not hold back the log during the wait.
        held = {};
        const auto now = std::chrono::steady_clock::now();
        if (!incomplete->ends_by_itself || now >= deadline)
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE, "Cannot back up the table {}, because {}{}", getStorageID().getNameForLogs(), incomplete->reason,
                incomplete->ends_by_itself
                    ? ", and a backup does not contain mutations. Repeat the BACKUP when it is done, see system.mutations. "
                      "The setting `shared_merge_tree_backup_mutations_timeout` of the table says how long a BACKUP waits"
                    : "");
        if (!std::exchange(has_waited, true))
            LOG_INFO(log, "The BACKUP waits, because {}", incomplete->reason);
        std::unique_lock lock(mutation_statuses_mutex);
        mutation_statuses_changed.wait_until(lock, std::min(deadline, now + check_mutations_period));
    }
}

bool StorageSharedMergeTree::hasStructure(const ASTPtr & create_query, const StorageInMemoryMetadata & metadata_snapshot) const
{
    const auto expected = create_query->clone();
    applyMetadataChangesToCreateQuery(expected, metadata_snapshot, getContext(), /*validate_new_create_query=*/ false);
    return haveSameStructure(expected, create_query);
}

bool StorageSharedMergeTree::haveSameStructure(const ASTPtr & left, const ASTPtr & right) const
{
    const auto left_copy = left->clone();
    const auto right_copy = right->clone();
    for (const auto & query : {left_copy, right_copy})
    {
        auto & create = query->as<ASTCreateQuery &>();
        create.attach = false;
        /// Each replica has its own settings and its own comment of the table, and no part depends on them.
        create.reset(create.comment);
        if (create.storage && create.storage->settings)
            create.storage->reset(create.storage->settings);

        /// For `EPHEMERAL` without a value the parser adds this expression, with the type as the user has written it. `T/columns` has the
        /// expression, but not that nobody has written it.
        if (!create.columns_list || !create.columns_list->columns)
            continue;
        for (const auto & column : create.columns_list->columns->children)
        {
            auto & declaration = column->as<ASTColumnDeclaration &>();
            if (declaration.default_specifier != ColumnDefaultSpecifier::Ephemeral)
                continue;
            const auto expression = declaration.getDefaultExpression();
            const auto * function = expression ? expression->as<ASTFunction>() : nullptr;
            if (function && function->name == "defaultValueOfTypeName")
                declaration.ephemeral_default = true;
        }
    }
    return BackupUtils::compareRestoredTableDef(*left_copy, *right_copy, getContext()->getGlobalContext());
}

void StorageSharedMergeTree::checkDefinitionInBackup(
    const BackupEntriesCollector & backup_entries_collector, const StorageInMemoryMetadata & metadata_snapshot) const
{
    const auto table_id = getStorageID();
    /// The backup has only the definition of the view. RESTORE compares the columns of each part with the table that it creates.
    if (BackupUtils::isInnerTable(table_id.getDatabaseName(), table_id.getTableName()))
        return;

    /// It was read before the parts, and an `ALTER` can have come in between.
    if (const auto stored = backup_entries_collector.tryGetCreateTableQuery(table_id.getQualifiedName()); stored && hasStructure(stored, metadata_snapshot))
        return;
    throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP,
        "The table {} was altered or renamed during the BACKUP, so its definition in the backup does not fit its data. Repeat the BACKUP", table_id.getNameForLogs());
}

void StorageSharedMergeTree::backupData(
    BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    const auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::backupData");
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    /// It would store only the keys of the objects, and nothing would protect them.
    if (backup_settings.experimental_lightweight_snapshot)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} does not support BACKUP with the setting `experimental_lightweight_snapshot`", getName());

    const auto local_context = backup_entries_collector.getContext();
    const auto check_cancelled = [query_status = local_context->getProcessListElementSafe()]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
    };
    std::optional<NameSet> partition_ids;
    if (partitions)
    {
        const auto ids = getPartitionIDsFromQuery(*partitions, local_context);
        partition_ids.emplace(ids.begin(), ids.end());
    }

    FailPointInjection::pauseFailPoint(FailPoints::smt_backup_pause_before_parts);
    auto [held_parts, metadata_snapshot] = holdCompleteParts(partition_ids, check_cancelled);
    checkDefinitionInBackup(backup_entries_collector, *metadata_snapshot);

    const auto coordination = backup_entries_collector.getBackupCoordination();
    coordination->addReplicatedDataPath(zookeeper_info.full_path, data_path_in_backup);
    coordination->addSharedMergeTreeReplica(zookeeper_info.full_path, {
        .replica_name = zookeeper_info.replica_name,
        .position = held_parts.position,
        .metadata_version = metadata_snapshot->metadata_version,
        .data_path_in_backup = data_path_in_backup,
        .partitions = partition_ids ? fmt::format("{}", fmt::join(SetWithMemoryTracking<String>(partition_ids->begin(), partition_ids->end()), ",")) : ""});

    /// By now all replicas have added themselves. The collector keeps the storage for longer than its tasks.
    backup_entries_collector.addPostTask([this, held = std::move(held_parts), coordination, check_cancelled, &backup_entries_collector]() mutable
    {
        const auto task_component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::backupData");
        /// Released at the end of this task by whoever does not write them.
        auto parts = std::exchange(held.parts, {});
        const auto table_name = getStorageID().getNameForLogs();
        const auto data_paths = coordination->getReplicatedDataPaths(zookeeper_info.full_path);
        if (!isWriterOfBackup(coordination->getSharedMergeTreeReplicas(zookeeper_info.full_path), data_paths))
            return;

        LOG_INFO(log, "Backing up {} parts of the table after the log entry {}", parts.size(), held.position);
        FailPointInjection::pauseFailPoint(FailPoints::smt_backup_pause_before_open);
        /// They are copied in this order, and each one is released after that. Small parts are merged first, and then hold back an
        /// entry of the log.
        std::ranges::stable_sort(parts, {}, [](const auto & tracked) { return tracked->record->bytes; });
        for (const auto & tracked : parts)
        {
            const auto part = updater->openHeldPart(tracked, check_cancelled);
            for (auto & part_entries : backupParts({part}, "", backup_entries_collector.getBackupSettings(), backup_entries_collector.getContext()))
            {
                /// The name of the directory has the uid too. In a backup it is the name of the part, as with the other engines.
                const auto directory = part->getDataPartStorage().getPartDirectory() + "/";
                for (auto & [path_in_table, entry] : part_entries.backup_entries)
                {
                    /// The files of projections are below the name of the part already.
                    const auto path = path_in_table.starts_with(directory)
                        ? joinBackupPath(part->name, path_in_table.substr(directory.size()))
                        : path_in_table;
                    if (!path.starts_with(part->name + "/"))
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "The path {} in the backup is outside of the part {}", path, part->name);
                    /// The entry holds only the part. If that was opened after its removal, only `tracked` keeps its objects.
                    const auto holding_entry = std::make_shared<BackupEntryOfHeldPart>(std::move(entry), tracked, held.removing_entries, table_name);
                    for (const auto & data_path : data_paths)
                        backup_entries_collector.addBackupEntry(joinBackupPath(data_path, path), holding_entry);
                }
            }
        }
        /// Else another replica may have deleted objects of these parts already.
        updater->checkReadable();
    });
}

bool StorageSharedMergeTree::isWriterOfBackup(const std::vector<IBackupCoordination::SharedMergeTreeReplica> & replicas, const Strings & data_paths) const
{
    /// RESTORE takes the first definition that it finds, which need not be the one of the replica that has written the data.
    for (const auto & replica : replicas)
        if (replica.metadata_version != replicas.front().metadata_version)
            throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP,
                "The table {} was altered during the BACKUP: the replica {} has the version {} of its structure, and the replica {} the version {}. "
                "Repeat the BACKUP", getStorageID().getNameForLogs(), replicas.front().replica_name, replicas.front().metadata_version,
                replica.replica_name, replica.metadata_version);

    /// A host on which the table does not exist yet has stored a definition too, and nobody there can compare it.
    for (const auto & data_path : data_paths)
        if (std::ranges::none_of(replicas, [&](const auto & replica) { return replica.data_path_in_backup == data_path; }))
            throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP,
                "The table {} does not exist yet on a host that takes part in the BACKUP. Repeat the BACKUP", getStorageID().getNameForLogs());

    /// The writer has only the parts of its own partitions, so the others would lack rows, and nobody would notice it before the RESTORE.
    for (const auto & replica : replicas)
        if (replica.partitions != replicas.front().partitions)
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "The replicas {} and {} of the table {} are in one BACKUP with different partitions. Name the same partitions for both, or back up "
                "only one of them, because each replica has all rows", replicas.front().replica_name, replica.replica_name,
                getStorageID().getNameForLogs());

    const auto elected = std::ranges::max_element(replicas, {}, [](const auto & replica) { return std::tie(replica.position, replica.replica_name); });
    if (elected == replicas.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No replica of the table {} takes part in its BACKUP", getStorageID().getNameForLogs());
    return elected->replica_name == zookeeper_info.replica_name;
}

}
