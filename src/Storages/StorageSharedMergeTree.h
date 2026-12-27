#pragma once

#include <IO/PackedFilesHead.h>
#include <Storages/MergeTree/IReplicatedMergeTree.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/ReplicatedTableStatus.h>
#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergeHints.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergePredicate.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergeTask.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/TableZnodeInfo.h>
#include <base/scope_guard.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <unordered_set>


namespace DB
{

class SharedMergeTreeRecovery;

class DiskObjectStorage;
class SharedMergeTreeGarbageReader;
using DiskObjectStoragePtr = std::shared_ptr<DiskObjectStorage>;
struct ZooKeeperRetriesInfo;

/** A `MergeTree` whose replicas share one copy of the data in object storage. Keeper holds the list of parts,
  * and a replica keeps nothing on its own disk, so it can be added or lost without copying data.
  * See `src/Storages/SharedMergeTree/ARCHITECTURE.md`.
  *
  * The engine is not finished: tables can be created, joined, attached and dropped, and rows can be inserted and read.
  * Everything else throws.
  */
class StorageSharedMergeTree final : public MergeTreeData, public IReplicatedMergeTree
{
public:
    /// For `system.replicas`.
    using ReplicatedStatus = ReplicatedTableStatus;

    /// Unless existing state is expected in `mode`, creates the table in Keeper or joins an existing one.
    StorageSharedMergeTree(
        const TableZnodeInfo & zookeeper_info_,
        LoadingStrictnessLevel mode,
        const StorageID & table_id_,
        const String & relative_data_path_,
        const StorageInMemoryMetadata & metadata_,
        ContextMutablePtr context_,
        const MergingParams & merging_params_,
        std::unique_ptr<MergeTreeSettings> settings_,
        const ZooKeeperRetriesInfo & create_query_zookeeper_retries_info);

    ~StorageSharedMergeTree() override;

    std::string getName() const override { return "Shared" + merging_params.getModeName() + "MergeTree"; }

    /// For the asynchronous metrics.
    UInt64 getObjectsDeletedInLastHour() const;
    UInt64 getSecondsSinceCleaningIsDue() const;

    bool supportsReplication() const override { return true; }
    bool supportsDeduplication() const override { return true; }
    bool isSharedStorage() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;
    void drop() override;

    /// `SYSTEM RESTORE REPLICA`: joins again after the name of this replica was removed.
    void restoreReplica();

    void checkTableCanBeRenamed(const StorageID & new_name) const override;
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    /// The disk of the configured policy with a private tree of files in memory.
    StoragePolicyPtr getStoragePolicy() const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// Waits for the inserts that were acknowledged on this replica and for the parts that are not open yet.
    std::tuple<RangesInDataPartsPtr, DataPartsVectorPtr> getPartsForStorageSnapshot(ContextPtr local_context) const override;

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;
    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG & filter_actions_dag, ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool async_insert) override;

    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr query_context) override;
    void optimizeDryRun(
        const Names & part_names,
        const StorageMetadataPtr & metadata_snapshot,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr query_context) override;

    /// For `SYSTEM STOP MERGES`.
    ActionLock getActionLock(StorageActionBlockType action_type) override;
    void onActionLockRemove(StorageActionBlockType action_type) override;

    void alter(const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr query_context) const override;
    void checkAlterPartitionIsPossible(
        const PartitionCommands & commands,
        const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings,
        ContextPtr query_context) const override;

    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;
    void mutate(const MutationCommands & commands, ContextPtr query_context) override;
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override;
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr query_context) override;

    /// There are no mutations yet.
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override { return {}; }
    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override { return {}; }
    MutationCounters getMutationCounters() const override { return {}; }
    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;

    void truncate(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, TableExclusiveLockHolder & table_lock) override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr query_context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;

    void getStatus(ReplicatedTableStatus & res, bool with_zk_fields) override;
    bool isTableReadOnly() const override;
    /// If an object is missing, the reason depends on the epoch under which this server has the part.
    void explainReadError(const DataPartPtr & data_part) const override;
    /// With the present exception. The code is `CORRUPTED_DATA` only if nobody was allowed to delete an object of the part.
    std::exception_ptr explainMissingObject(const IMergeTreeDataPart & part) const;
    void reportBrokenPart(DataPartPtr data_part) const override;
    time_t getAbsoluteDelay() const override;
    void getReplicaDelays(time_t & out_absolute_delay, time_t & out_relative_delay) override;
    bool waitForProcessingQueue(UInt64 max_wait_milliseconds, SyncReplicaMode sync_mode, std::unordered_set<String> source_replicas) override;
    PartitionIdToMaxBlock getMaxAddedBlocks() const override;

    const TableZnodeInfo & getZooKeeperInfo() const { return zookeeper_info; }

    /// For `system.shared_merge_tree_epochs`.
    struct EpochsStatus
    {
        SharedMergeTreeKeeper::ReplicaStatuses replicas;
        /// The epoch of this server.
        String local_epoch;
        /// The commits of this server whose outcome is unknown.
        size_t unresolved = 0;
        /// Nothing if the epoch was closed in the meantime.
        std::optional<Int64> log_head;
        std::optional<SharedMergeTree::LastCleaning> last_cleaning;
        /// Why there is nothing from Keeper. Then the only replica is the one of this server, without its state.
        String exception;
    };
    EpochsStatus getEpochsStatus() const;

    /// For `system.shared_merge_tree_garbage`. Throws if the replica is readonly.
    std::unique_ptr<SharedMergeTreeGarbageReader> getGarbageReader() const;

    /// For `system.virtual_parts`.
    using PartsSnapshot = SharedMergeTreePartsUpdater::Snapshot;
    /// The parts at the position of this server. Needs no request.
    PartsSnapshot getPartsSnapshot() const { return updater->getSnapshot(); }

    /// For `system.asynchronous_metrics`.
    size_t getUnopenedPartsCount() const { return updater->getUnopenedCount(); }
    size_t getUnresolvedAttemptsCount() const { return updater->getUnresolvedCount(); }
    UInt64 getLogLength() const { return updater->getLogLength(); }

    struct RunningJobs
    {
        struct RunningJob
        {
            String partition_id;
            SharedMergeTree::Job job;
            /// Empty if the replica has just left the table.
            String replica;
        };
        VectorWithMemoryTracking<RunningJob> jobs;
        /// Why the jobs are not known.
        String exception;
    };
    /// The merges and mutations of all replicas in these partitions.
    RunningJobs getRunningJobs(const Strings & partition_ids) const;

    /// For `SYSTEM DROP REPLICA`. The first one does not wait and changes nothing. It returns nothing if there is no such replica.
    std::optional<SharedMergeTreeSession::MemberObservation> observeReplica(const String & replica, const QueryStatusPtr & query_status) const;
    /// Returns false if the replica has disappeared since then.
    bool dropReplica(const String & replica, SharedMergeTreeSession::MemberObservation & observed, const QueryStatusPtr & query_status);

private:
    static inline const String recovery_setting_name = "shared_merge_tree_recovery_period_seconds";

    friend class SharedMergeTreeCleaner;
    friend class SharedMergeTreeMergeTask;
    friend class SharedMergeTreePartsUpdater;
    friend class SharedMergeTreeRecovery;
    friend class SharedMergeTreeSink;

    void initializeOverlay(const String & relative_data_path_);
    void checkDefinition(const StorageInMemoryMetadata & metadata_, const MergeTreeSettings & settings) const;

    SharedMergeTreeSession::Definition getDefinition() const;
    /// Throws if this server would read another place than the other replicas, or with another structure.
    void checkTable(const SharedMergeTreeKeeper::OpenResult & table) const;
    /// The first part of this: throws if the disk of this table is not the place where that table has its objects.
    void checkObjectStorage(const SharedMergeTreeKeeper & table) const;
    /// The path of an object in the object storage of the table.
    String getObjectPath(const String & key) const;
    SharedMergeTreeRecoveryObjects getRecoveryObjects(const String & incarnation) const;
    /// One object for each table with recovery that has ever had this path in Keeper, and maybe for others.
    SharedMergeTreeRecoveryObjects getRecoveryIndex(const String & table_path) const;
    /// With 0, a replica could never have an entry that it has not applied yet.
    UInt64 getMaxLogEntries() const;
    /// After the commit of a statement: returns when the object storage has the entry, if the table can be recovered from it.
    void waitForRecovery(Int64 entry) const;

    /// Every object that is written needs an attempt, see `SharedMergeTreePartAttempt`. `tryStartPart` returns nothing if this
    /// server still writes another part to the directory.
    SharedMergeTreePartAttemptPtr tryStartPart(const SharedMergeTreeSession::JoinedPtr & joined, char kind, const String & directory) const;
    SharedMergeTreePartAttemptPtr startPart(const SharedMergeTreeSession::JoinedPtr & joined, char kind, const String & directory) const;
    /// Gives the directory an attempt of its own, which is never committed.
    scope_guard claimTemporaryDataDirectory(const DiskPtr & disk, const String & directory) const override;
    /// For the log entry of a new part, see `SharedMergeTreePartAttempt::keepSmallFiles`. Counts the parts that get none, because the
    /// log is too long.
    UInt64 getMaxBytesOfSmallFiles() const;
    /// The name of the directory of a part on this server, and its unique name for caches. The name of a part alone is not unique:
    /// block numbers start again if a table is created again with the same UUID, and also if Keeper has lost writes. And two
    /// replicas can merge the same parts, for example if the first one has lost its job. Then this server can have both results for
    /// a moment.
    static String getPartDirectory(const String & part_name, const String & uid);
    /// Gives a part of a single block, whose commit is about to be sent, its number and its name.
    static void setBlockNumber(IMergeTreeDataPart & part, Int64 block_number);
    /// Gives a part that this server has written its final directory.
    static void moveToFinalDirectory(IMergeTreeDataPart & part, const String & uid);
    /// Makes a part of the table usable on this server. Without the small files from the log entry, one request reads them from
    /// object storage. For a part with full storage they are its manifest. Each projection of a packed part needs a request of its own.
    /// The caller has compared the small files with the hash in the record.
    MutableDataPartPtr openPart(const SharedMergeTree::PartRecord & record, const std::optional<String> & small_files);
    /// Reads the beginning of a mounted file and compares it with its hash. The files that it has are not compressed and have no
    /// checksums of their own, so nothing may parse them before that.
    PackedFilesHeadPtr readMetadata(const SharedMergeTree::PartRecord & record, const std::string & path, size_t size, const String & hash) const;
    SharedMergeTree::Manifest readManifest(const SharedMergeTree::PartRecord & record) const;
    /// Removes the directory of a part that is not a part of the table, as soon as nobody uses it. Deletes no objects.
    static void forgetPart(MutableDataPartPtr part);
    /// The same for all parts that were removed from the table and are not used any more. The setting `old_parts_lifetime` has no
    /// meaning here, because a part never comes back. It only delays the deletion of the objects, see `SharedMergeTreeCleaner`.
    /// Returns whether there are removed parts that are still used.
    bool removeUnusedParts();

    using CheckCancelled = SharedMergeTreePartsUpdater::CheckCancelled;

    /// What a merge in one partition can be selected from. All of it was read in the session of `joined`, see section 9 of
    /// `ARCHITECTURE.md` for the order. `in_schedule_pool` says that this is a task of the background schedule pool, which must not wait
    /// for another task.
    struct MergeCandidates
    {
        SharedMergeTreeSession::JoinedPtr joined;
        std::shared_ptr<const SharedMergeTreePartsUpdater::Snapshot> snapshot;
        std::shared_ptr<const SharedMergeTreeMergePredicate> predicate;
        StorageMetadataPtr metadata_snapshot;
    };
    MergeCandidates readMergeCandidates(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled,
        bool in_schedule_pool) const;
    /// Returns nothing if the partition has changed after the candidates were read.
    std::unique_ptr<SharedMergeTreeJobs::Assignment> tryAssign(
        const MergeCandidates & candidates, const String & partition_id, const SharedMergeTree::Job & job) const;

    using ChooseParts = std::function<std::expected<MergeSelectorChoices, SelectMergeFailure>(const MergeCandidates & candidates)>;
    /// Assigns a merge of the chosen parts to this replica. The result has no assignment if another job was assigned in the
    /// partition at the same moment. Then the parts have to be selected again.
    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selectMerge(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const ChooseParts & choose_parts,
        const CheckCancelled & check_cancelled, bool in_schedule_pool);
    /// What `OPTIMIZE` asks for.
    struct OptimizeOptions
    {
        QueryStatusPtr query_status;
        bool final = false;
        bool skip_merged_partitions = false;
        bool deduplicate = false;
        Names deduplicate_by_columns;
        /// The columns were found in this one.
        StorageMetadataPtr deduplicate_metadata_snapshot;
        bool cleanup = false;
    };
    /// Without a selector it merges the whole partition. With `FINAL` these are all parts that were there when it began, and it waits
    /// until nobody else merges them. Then the only possible errors are the ones that waiting does not solve.
    std::expected<void, SelectMergeFailure> optimizePartition(
        const String & partition_id, const OptimizeOptions & options, const MergeSelectorApplier * selector);
    /// `OPTIMIZE` without a partition does one merge within the limits of merges in the background.
    std::expected<void, SelectMergeFailure> optimizeAnyPartition(const OptimizeOptions & options);
    /// `OPTIMIZE ... FINAL` of all partitions. Several of them are merged at the same time.
    std::expected<void, SelectMergeFailure> optimizeAllPartitions(const OptimizeOptions & options);
    /// The partitions in which this replica should look for a merge now, according to what it knows without asking Keeper.
    Strings getPartitionsToMerge(const MergeSelectorApplier & selector);
    /// A new job for a merge that is finished, but whose commit is proven absent. `joined` can be a later session of its epoch.
    /// Returns false if its inputs are not free.
    bool tryAssignAgain(
        SharedMergeTreeMergeTask::Selected & selected, const SharedMergeTreeSession::JoinedPtr & joined, const CheckCancelled & check_cancelled) const;

    /// Both are called while the log is applied, so they only take notes. Merges that cannot be committed any more are stopped.
    void onApplied(const SharedMergeTree::LogEntry & entry) noexcept;
    void onJoined(const SharedMergeTreeSession::JoinedPtr & joined) noexcept;
    void stopMerges(const std::function<bool(const SharedMergeTreeMergeTask &)> & predicate) noexcept;
    /// As long as the result exists, the merge can be stopped. This happens at once if one of its inputs is gone already.
    /// The list owns nothing: the last owner of a merge deletes the objects of its part, and that must not be the thread that
    /// applies the log.
    [[nodiscard]] scope_guard registerMerge(SharedMergeTreeMergeTask & merge);

    [[noreturn]] void throwNotImplemented(std::string_view what) const;

    void startBackgroundMovesIfNeeded() override { }
    bool partIsAssignedToBackgroundOperation(const DataPartPtr &) const override { return false; }
    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;
    CursorPromotersMap buildPromoters() override;

    void dropPartsNoWaitNoThrow(const Strings & part_names) override;
    void dropPart(const String & part_name, bool detach, ContextPtr query_context) override;
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context) override;
    /// These are in `StorageSharedMergeTreePartitions.cpp`. Without an id all partitions, one after the other.
    void dropPartitions(const std::optional<String> & partition_id, bool detach, const ContextPtr & query_context);
    class PartitionStatement;
    /// Both return false if they have to begin again with a new block number.
    bool tryDropPartition(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, bool detach, PartitionStatement & statement);
    /// `new_name` stays empty if another statement has taken the detached part.
    bool tryAttachPart(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & detached_uid, String & new_name, PartitionStatement & statement);
    /// The bounds of the TTL come with a copied part, and merges delete rows by them. The columns that a TTL reads have the same types
    /// already, because the structure is compared. This check can go as soon as merges ignore the bounds of parts without a `ttl hash`
    /// in their record: a copied part gets none.
    static void checkHasSameTTL(
        const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata,
        const String & command);
    /// Copies of parts of another table, or of this one, that only wait for their block numbers.
    struct CopiedPart;
    using CopiedParts = VectorWithMemoryTracking<CopiedPart>;
    CopiedPart copyPart(
        const SharedMergeTreeSession::JoinedPtr & joined, const DataPartPtr & source, const MergeTreePartInfo & info, Int32 metadata_version,
        bool keep_calculated_files, size_t max_threads, const PartitionStatement & statement, const ContextPtr & query_context);
    struct PartToCopy;
    using PartsToCopy = VectorWithMemoryTracking<PartToCopy>;
    /// Copies those that are not in `copies` yet, several at once. After that, the first copies are the ones of `parts`, in the same order.
    /// Returns false if there was nothing to copy. If it throws, `copies` has all that were finished.
    bool copyParts(
        const SharedMergeTreeSession::JoinedPtr & joined, const PartsToCopy & parts, const MergeTreeData & source,
        const StorageMetadataPtr & metadata_snapshot, bool keep_calculated_files, CopiedParts & copies, const PartitionStatement & statement,
        const ContextPtr & query_context);
    void checkCanCopy(const DataPartsVector & parts, const String & command) const;
    /// One commit adds all of these parts and, with `replace`, removes all others of the partition. Keeps `copies` if it returns false.
    bool tryReplacePartition(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, bool replace, CopiedParts & copies,
        PartitionStatement & statement);
    /// The same for the parts that leave `source` in this commit.
    bool tryMovePartition(
        const SharedMergeTreeSession::JoinedPtr & joined, StorageSharedMergeTree & source, const SharedMergeTreeSession::JoinedPtr & source_joined,
        const String & partition_id, const StorageMetadataPtr & metadata_snapshot, const StorageMetadataPtr & source_metadata_snapshot,
        const String & command, CopiedParts & copies, PartitionStatement & statement, const ContextPtr & query_context);
    void movePartitionFrom(StorageSharedMergeTree & source, const ASTPtr & partition, ContextPtr query_context);
    SharedMergeTreeKeeper::Floor pinFloorForMove();
    /// The detached parts that a statement names, in the order of their blocks. Throws if one is named that does not exist.
    using DetachedRecords = VectorWithMemoryTracking<std::shared_ptr<const SharedMergeTree::PartRecord>>;
    DetachedRecords selectDetachedParts(const ASTPtr & partition, bool part, bool part_like, const ContextPtr & query_context) const;
    DetachedPartsInfo getDetachedParts() const override;
    void dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr query_context) override;
    PartitionCommandsResultInfo attachPartition(const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) override;
    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context) override;
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context) override;
    void attachRestoredParts(MutableDataPartsVector && parts, const ContextPtr & query_context, const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info) override;
    /// In the memory of each server alone, every replica would repeat a TTL merge.
    bool persistsTTLMergeTimes(const MergeTreeSettings &) const override { return true; }

    const TableZnodeInfo zookeeper_info;
    MergeTreeDataWriter writer;
    MergeTreeDataMergerMutator merger_mutator;

    std::mutex merges_mutex;
    std::condition_variable merge_ended;
    UnorderedSetWithMemoryTracking<SharedMergeTreeMergeTask *> running_merges;
    SharedMergeTreeMergeHints merge_hints;

    /// Set once in the constructor. Before that `getStoragePolicy` returns the configured policy.
    StoragePolicyPtr overlay_policy;
    DiskObjectStoragePtr overlay_disk;
    std::shared_ptr<SharedMergeTreePartDirectories> part_directories;

    std::mutex shutdown_mutex;
    std::atomic<bool> shutdown_called = false;

    /// Declared first: the updater tells it about new deduplication tokens.
    std::unique_ptr<SharedMergeTreeCleaner> cleaner;
    std::unique_ptr<SharedMergeTreeRecovery> recovery;
    std::unique_ptr<SharedMergeTreePartsUpdater> updater;
    /// Declared last: its task calls the updater and `checkTable`.
    std::unique_ptr<SharedMergeTreeSession> session;
};

}
