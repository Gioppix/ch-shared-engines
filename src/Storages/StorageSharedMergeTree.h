#pragma once

#include <Backups/IBackupCoordination.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <IO/PackedFilesHead.h>
#include <Storages/MergeTree/IReplicatedMergeTree.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/ReplicatedTableStatus.h>
#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTablesCleaner.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergeHints.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergePredicate.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergeTask.h>
#include <Storages/SharedMergeTree/SharedMergeTreeNewPartsLoader.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsCollector.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/TableZnodeInfo.h>
#include <base/scope_guard.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/thread_local_rng.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <unordered_set>


namespace DB
{

class SharedMergeTreeRecovery;
namespace SharedMergeTree
{
struct DataLocation;
struct Recovering;
struct TableState;
struct FoldedState;
struct UncertainInsert;
}

class DiskObjectStorage;
class IBackup;
class SharedMergeTreeDatabaseEntry;
class SharedMergeTreeGarbageReader;
using DiskObjectStoragePtr = std::shared_ptr<DiskObjectStorage>;
struct ZooKeeperRetriesInfo;
class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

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
        const ZooKeeperRetriesInfo & create_query_zookeeper_retries_info,
        const String & create_query_without_secrets_,
        const ZooKeeperMetadataTransactionPtr & database_transaction,
        bool is_filled_by_create);

    ~StorageSharedMergeTree() override;

    std::string getName() const override { return "Shared" + merging_params.getModeName() + "MergeTree"; }

    /// For the asynchronous metrics.
    UInt64 getObjectsDeletedInLastHour() const;
    UInt64 getSecondsSinceCleaningIsDue() const;
    UInt64 getRecoveryDelaySeconds() const;

    bool supportsReplication() const override { return true; }
    bool supportsDeduplication() const override { return true; }
    bool isSharedStorage() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;
    void drop() override;

    /// `SYSTEM RESTORE REPLICA`: joins again after the name of this replica was removed.
    /// If Keeper has lost the table, recovers it from the object storage first. `is_forced`: also if it seems to be in use under another Keeper.
    void restoreReplica(bool is_forced, const ZooKeeperRetriesInfo & retries_info);
    /// `SYSTEM RELEASE LOST TABLE`.
    void releaseLostTables();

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

    /// Throws if the table was altered after the query has taken `metadata_snapshot`, and a part has the new structure already. After a
    /// `RENAME COLUMN`, the query would read defaults from it.
    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;

    bool hasBoundsOfCurrentTTL(const IMergeTreeDataPart & part, const StorageInMemoryMetadata & metadata, DataTTLKind kind) const override;
    bool haveInputsOfTTL(const DataPartsVector & patches, const StorageInMemoryMetadata & metadata) const override;
    bool isTTLHeldBack(const MergeTreePartInfo & info, const StorageInMemoryMetadata & metadata) const override;
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override;
    UInt64 getQueryConditionCacheSalt(const StorageInMemoryMetadata & metadata) const override;
    bool keepsDerivedDataExact() const override { return true; }

    /// Of a part that has bounds of the TTLs in `metadata`.
    DataTTLHashes getTTLHashes(const StorageInMemoryMetadata & metadata) const;

    /// The parts share objects in the object storage, and a record in Keeper says who uses them. No file system limits the number of links.
    bool supportsCopyInsteadOfHardlinks() const override { return false; }

    /// Waits for the inserts that were acknowledged on this replica and for the parts that are not open yet.
    std::tuple<RangesInDataPartsPtr, DataPartsVectorPtr, SharedMergeTreeMutationsPtr, DataPartsVectorPtr>
    getPartsForStorageSnapshot(ContextPtr local_context) const override;
    /// Waits for the same.
    DataPartsVector getDataPartsVectorForIntrospection(DataPartsKinds kinds, ContextPtr local_context) const override;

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
    /// Also waits until this replica has applied the entries of the statement, so that the next query of the database finds the new structure.
    void waitForDurability(UInt64 timeout_ms, const std::function<void()> & check_stopped) override;
    ReplicatedQueryState getReplicatedQueryState(const DistributedQueryEntry & query) const override;
    bool updateFromReplicatedDefinition(
        const ASTPtr & create_query, const ContextPtr & query_context, UInt64 timeout_ms, const std::function<void()> & check_stopped) override;
    void checkSeveralAlterCommandsArePossible(const ContextPtr & query_context) const override;

    void alter(const AlterCommands & commands, ContextPtr query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;
    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr query_context) const override;
    void checkAlterPartitionIsPossible(
        const PartitionCommands & commands,
        const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings,
        ContextPtr query_context) const override;

    void mutate(const MutationCommands & commands, ContextPtr query_context) override;
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr query_context) override;

    CancellationCode killMutation(const String & mutation_id) override;
    std::vector<MergeTreeMutationStatus> getMutationsStatus() const override;
    std::map<std::string, MutationCommands> getUnfinishedMutationCommands() const override;
    MutationCounters getMutationCounters() const override;
    MutationsSnapshotPtr getMutationsSnapshot(const IMutationsSnapshot::Params & params) const override;

    void truncate(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context, TableExclusiveLockHolder & table_lock) override;

    void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const override;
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
        /// For how many seconds the object storage lacks an entry of the log. Nothing for a table without recovery.
        std::optional<UInt64> recovery_delay;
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
    friend class SharedMergeTreeSinkPatch;

    void initializeOverlay(const String & relative_data_path_);
    void checkDefinition(const StorageInMemoryMetadata & metadata_, const MergeTreeSettings & settings) const;

    /// Nothing if the database of the table has another engine.
    DatabasePtr getReplicatedDatabase() const;

    SharedMergeTreeSession::Definition getDefinition() const;
    /// Not at the start of a server, and not if the default in its configuration has changed: a table that exists has to work.
    void checkLifetimeWithRecovery(const MergeTreeSettings & settings) const;
    /// Throws if this server would read another place than the other replicas, or if a new replica has another structure.
    void checkTable(const SharedMergeTreeKeeper::OpenResult & table, SharedMergeTreeSession::StructureCheck check) const;
    /// The first part of this: throws if the disk of this table is not the place where that table has its objects.
    void checkObjectStorage(const SharedMergeTreeKeeper & table) const;

    using CheckCancelled = SharedMergeTreePartsUpdater::CheckCancelled;
    using Schema = SharedMergeTreePartsUpdater::Schema;
    struct SchemaChange
    {
        StorageInMemoryMetadata metadata;
        /// False if only comments differ.
        bool has_changed = false;
    };
    /// The metadata in memory after `schema` is applied. The settings and the comment of the table stay. Throws if this server
    /// cannot read it, or if it differs in something that no `ALTER` can change.
    SchemaChange getMetadataWithSchema(const Schema & schema, const StorageMetadataPtr & current) const;
    void checkSchema(const Schema & schema) const;
    /// Called only by the updater, in the order of the log, and by a recovery before the table is there. With `is_new` it comes from an
    /// `alter` entry, otherwise from a join or a recovery.
    void applySchema(const Schema & schema, bool is_new);
    /// Writes the definition of the table on this server after it was changed in memory by `applySchema`.
    void writeDefinition();

    /// Until this replica has the state that the query needs. The parts need not be open after that.
    void waitForStateOfQuery(const ContextPtr & local_context, const CheckCancelled & check_cancelled) const;

    /// Whether this server got the statement and changes the definition in the `Replicated` database for all of its replicas. Through an `Alias`,
    /// a statement can come from another database than the one of this table, and that one has no definition of it.
    bool changesDefinitionInDatabase(const ContextPtr & query_context) const;
    /// For an `ALTER` that replaces the definition in the `Replicated` database by the one of this shard, which has the structure `metadata`.
    /// Throws if they differ, because the shard has missed another `ALTER`: nobody would get that one from the definition any more.
    void checkDefinitionInDatabase(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context) const;
    /// The database refuses a definition by which the table depends on itself, for example through a dictionary. It must not get such an `ALTER`
    /// after the commit, because then the definition on disk could never be written.
    void checkDependencies(const StorageInMemoryMetadata & metadata, const ContextPtr & query_context) const;
    void takeSettingsAndComments(const ASTPtr & create_query, const ContextPtr & query_context);
    /// Calls `step` with the session, again after each error that can go away, like a lost connection. Throws after `timeout_ms`, or if
    /// `check_stopped` throws. `step` gets a function that throws in these cases.
    void repeatInSession(
        UInt64 timeout_ms, const std::function<void()> & check_stopped,
        const std::function<void(const SharedMergeTreeSession::JoinedPtr &, const std::function<void()> &)> & step);
    /// Settings and comments belong to this server only.
    void alterLocally(const AlterCommands & commands, const ContextPtr & query_context, AlterLockHolder & table_lock_holder);
    void alterSchema(const AlterCommands & commands, const ContextPtr & query_context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard);
    /// Throws if an unfinished mutation, as this replica knows them, needs something that the `ALTER` changes.
    using CheckMutations = std::function<void()>;
    /// Commits the entry and returns its number.
    Int64 commitAlter(
        const SharedMergeTreeSession::JoinedPtr & joined, const Schema & schema, const CheckMutations & check_mutations,
        SharedMergeTreeDatabaseEntry & database_entry, const CheckCancelled & check_cancelled);
    /// For a statement that commits an entry without a part, after its reply was lost. Returns the number of the entry, or nothing if
    /// it is proven that it was not committed. Throws if nobody can find it out any more.
    using ResolveCommit = std::function<std::optional<Int64>(zkutil::ZooKeeper & keeper)>;
    std::optional<Int64> waitForOutcome(
        const SharedMergeTreeSession::Joined & joined, const String & type, const std::exception_ptr & error, const ResolveCommit & resolve,
        const CheckCancelled & check_cancelled) const;
    /// For `alter_sync = 2`: until all replicas that are alive have applied the entry.
    void waitForActiveReplicas(Int64 entry, const CheckCancelled & check_cancelled) const;
    struct ChangedStructure
    {
        StorageMetadataPtr metadata;
        /// Nothing if the part is as good as every older one. Then it can be committed with the version of `metadata`. Otherwise its rows have
        /// to be written again, and this is what the `ALTER`s have done to their columns, see `applyAlters`. That can be nothing at all.
        std::optional<MutationCommands> alters;
    };
    /// For a part that was written with `written_with`, if Keeper has refused it because the table was altered since. Throws if nobody knows any
    /// more what has happened to the columns.
    ChangedStructure getChangedStructure(
        const SharedMergeTreeSession::JoinedPtr & joined, const StorageInMemoryMetadata & written_with, const CheckCancelled & check_cancelled);

    /// What this server knows about a mutation besides its text. Each server finds it out for itself.
    struct MutationStatus
    {
        bool is_done = false;
        /// When this server has noticed it.
        time_t finish_time = 0;
        /// With this log entry, all parts below its block numbers were mutated.
        Int64 done_position = -1;
        String latest_failed_part;
        time_t latest_fail_time = 0;
        String latest_fail_reason;
        String latest_fail_error_code_name;
        /// The value of `mutation_failures` after this failure.
        UInt64 latest_failure = 0;
        /// Only in the parts that this server has mutated. Each part is mutated once, so the sum over the replicas is right.
        VectorWithMemoryTracking<UInt64> affected_rows_by_command;
    };
    /// The partitions in which the commands can change something. The others of `view` get no block number.
    Strings getPartitionsToMutate(
        const SharedMergeTreeKeeper::MutationsView & view, const MutationCommands & commands, const ContextPtr & query_context,
        bool commands_run_in_background) const;
    /// Builds the pipeline of a lightweight `UPDATE`. Its sink calls this again after a try that was in vain.
    QueryPipeline startLightweightUpdate(const MutationCommands & commands, const ContextPtr & query_context, size_t failed_tries);
    /// Returns nothing if the table was altered in between. An empty pipeline means that no row can change.
    std::optional<QueryPipeline> tryStartLightweightUpdate(
        const SharedMergeTreeSession::JoinedPtr & joined, const MutationCommands & commands, const ContextPtr & query_context, size_t failed_tries,
        const CheckCancelled & check_cancelled);
    static void checkTTLsReadNoUpdatedColumn(const StorageInMemoryMetadata & metadata, const NameSet & updated_columns);
    std::expected<void, PreformattedMessage> checkMergesJoinNoRows(const StorageInMemoryMetadata & metadata) const;
    void checkMergesReadNoUpdatedColumn(const StorageInMemoryMetadata & metadata, const NameSet & updated_columns) const;
    /// Waits for the mutations that this replica knows, or throws because of them. Returns false if there was nothing to wait for.
    using WaitForMutations = std::function<bool()>;
    /// Commits the mutation and returns the number of its log entry. With `schema`, it is the mutation of an `ALTER`, and the same entry
    /// changes the structure. `wait_for_mutations` is for statements that cannot come after every unfinished mutation. It is called when the
    /// replica knows all that the commit comes after.
    /// With `only_version`, the commit is refused if the structure has another metadata version, otherwise the commands are checked again.
    Int64 commitMutation(
        ReplicatedMergeTreeMutationEntry & mutation, const Schema * schema, std::optional<Int32> only_version, const WaitForMutations & wait_for_mutations,
        SharedMergeTreeDatabaseEntry & database_entry, const ContextPtr & query_context, const CheckCancelled & check_cancelled);
    /// For `mutations_sync`. Throws if the mutation was killed, or if a part of it has failed on this server.
    void waitForDoneMutation(const String & id, UInt64 mutations_sync, const CheckCancelled & check_cancelled);
    /// Throws if an earlier mutation fails for a part that this one has to change too. This one never gets its turn there, so it has no error
    /// of its own, and whoever waits for it would wait without an end. Takes the locks of `mutation_statuses` and of the parts, one after the other.
    /// Only failures after the first `failures_before` ones count. The next attempt after an older one can succeed, and otherwise it fails again.
    void throwIfHeldBack(const String & id, UInt64 failures_before) const;
    /// For an `ALTER`, until the mutations that this replica knows are done: all of them, or those of earlier `ALTER`s. Returns false if
    /// there was nothing to wait for. Throws at the deadline.
    bool waitForMutationsBeforeAlter(
        bool only_of_alters, std::chrono::steady_clock::time_point deadline, const CheckCancelled & check_cancelled);
    /// A mutation is done if no part and no open block below its numbers is left. Returns true if it has to look again although
    /// nothing changes in the log, because an open block can disappear without an entry.
    bool findDoneMutations(const SharedMergeTreeSession::JoinedPtr & joined);
    /// Whether a statement with `mutations_sync = 2` on another replica can wait for the position of this one: a mutation is not done, or has
    /// been done for less than a minute. The other replica may wait for a later entry than the one for which this one writes its position at once.
    bool canStatementsWaitForPosition() const;
    void runMutationsTask();
    /// Removes them for all replicas, whether they are done or not. Returns false if one of them is gone already.
    bool forgetMutations(const Strings & ids, const CheckCancelled & check_cancelled);
    /// Removes the oldest done mutations. Returns false if there are not more than the table has to keep.
    bool forgetDoneMutations();
    /// Chooses a part of the partition and assigns its mutation to this replica. Returns nothing if there is no part for it, and no
    /// assignment if another job was assigned in the partition at the same moment.
    std::optional<SharedMergeTreeMergeTask::Selected> selectMutation(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, UInt64 max_bytes, const CheckCancelled & check_cancelled);
    /// The same for a merge of one part alone, which gives it the structure of an `ALTER` whose mutation does not reach it.
    std::optional<SharedMergeTreeMergeTask::Selected> selectMergeAfterMissedAlter(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, UInt64 max_bytes, const CheckCancelled & check_cancelled);
    /// The partitions with parts that this replica could mutate, according to what it knows without asking Keeper.
    Strings getPartitionsWithMutations(UInt64 max_bytes);
    /// For `system.mutations` and for the statements that wait. Called with an active exception.
    void onPartMutationFailed(const Strings & ids, const String & part_name) noexcept;
    void onPartMutated(const Strings & ids, const String & part_name) noexcept;
    /// Counts the rows for `system.mutations` until the result is destroyed. Release it when the part is committed. A statement that
    /// waits for the mutation can go on as soon as the log entry is applied, so the rows are counted before the commit.
    [[nodiscard]] scope_guard countAffectedRows(const AffectedRowsByMutationCommandsMap & affected_rows);

    /// The path of an object in the object storage of the table.
    String getObjectPath(const String & key) const;
    SharedMergeTreeRecoveryObjects getRecoveryObjects(const String & incarnation) const;
    /// Other Keepers can see from now on that the tables of this root are in use.
    void showSignOfLife() const;
    /// Why no objects may be deleted here at present, if that is so: nothing proves that Keeper has not started with an older copy of its data.
    /// See `SharedMergeTreeMarks`. The proof counts for the session of `current`, and usually it is there already. If the problem ends by itself,
    /// the next mark can bring the proof.
    std::optional<SharedMergeTreeSession::RecoveryProblem> findMarksObstacle(const SharedMergeTreeSession::Joined & current) const;
    /// Throws then.
    void checkMarks(const SharedMergeTreeSession::Joined & current) const;
    /// The same for a statement, which cannot wait for the next mark.
    std::optional<SharedMergeTreeSession::RecoveryProblem> proveKeeper(
        const zkutil::ZooKeeperPtr & keeper, const SharedMergeTreeKeeper & table, const std::function<void()> & check_cancelled) const;
    /// For a sweep: when the newest mark was written, by the clock of the object storage. Nothing if there are no marks and none are needed.
    /// Throws like `checkMarks`.
    std::optional<time_t> getTimeOfNewestMark(const SharedMergeTreeSession::Joined & current) const;
    /// Where the tables of this root have their data.
    SharedMergeTreeDroppedTablesCleaner::Location getLocation() const;
    /// The objects of all tables below this root in Keeper.
    SharedMergeTreeRecoveryObjects getRootObjects(const String & root_id) const;
    /// The present one, for `SharedMergeTree::TableState::definition`.
    String getDefinitionWithoutSecrets() const;
    /// One object for each table with recovery that has ever had this path in Keeper, and maybe for others.
    SharedMergeTreeRecoveryObjects getRecoveryIndex(const String & table_path) const;
    /// With 0, a replica could never have an entry that it has not applied yet.
    UInt64 getMaxLogEntries() const;
    /// After the commit of a statement: returns when the object storage has the entry, if the table can be recovered from it.
    void waitForRecovery(Int64 entry) const;
    /// As long as the table has not been checked since the start of the server, only the setting is known. It is on by default, so then this is
    /// also true for a table without recovery.
    bool hasRecovery() const;
    /// For a statement of a `Replicated` database that has found nothing to do, maybe because an earlier one was not confirmed. The worker of
    /// the database waits before it reports the statement. Does nothing if there is no transaction, or if it was committed.
    void commitBeforeReport(const ZooKeeperMetadataTransactionPtr & transaction) const;
    /// Before the first commit of a statement that one replica of each shard executes, see `SharedMergeTreeDatabaseEntry::begin`. Returns false if
    /// the table contains it already, and then the statement is over. `DDLWorker` asks for that too, but there are ways around it, for example a
    /// view whose inner table is just restarting.
    bool beginStatement(const SharedMergeTreeSession::JoinedPtr & joined, const ContextPtr & query_context, const CheckCancelled & check_cancelled) const;
    /// After the commit of an `ALTER` or a mutation, when this replica has applied its entry. Returns when the object storage has it, and the
    /// database knows that the statement is executed. Returns false if nobody waits for the rest of the statement, see
    /// `SharedMergeTreeDatabaseEntry::finish`.
    bool finishStatement(const SharedMergeTreeDatabaseEntry & database_entry, Int64 entry, const ContextPtr & query_context) const;

    /// Every object that is written needs an attempt, see `SharedMergeTreePartAttempt`. `tryStartPart` returns nothing if this
    /// server still writes another part to the directory.
    SharedMergeTreePartAttemptPtr tryStartPart(const SharedMergeTreeSession::JoinedPtr & joined, char kind, const Strings & directories) const;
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
    /// With `load_archive`, the whole archive is loaded into the filesystem cache before that, see `SharedMergeTreeNewPartsLoader`.
    MutableDataPartPtr openPart(
        const SharedMergeTree::PartRecord & record, const std::optional<String> & small_files, bool load_archive = false);
    /// Reads the beginning of a mounted file and compares it with its hash. The files that it has are not compressed and have no
    /// checksums of their own, so nothing may parse them before that.
    PackedFilesHeadPtr readMetadata(const SharedMergeTree::PartRecord & record, const std::string & path, size_t size, const String & hash) const;
    /// Compares the object of a tiny part or projection with its archive in the memory of this server. Does nothing for others.
    void checkArchiveInMemory(const IMergeTreeDataPart & part) const;
    CheckResult checkPart(const DataPartPtr & part) const;
    /// Throws if a failed check says nothing about the part, because other replicas do not keep its objects for this one any more.
    /// Otherwise it returns the explanation for a missing object. Asks for the present exception.
    std::exception_ptr explainFailedCheck(const IMergeTreeDataPart & part) const;
    SharedMergeTree::Manifest readManifest(const SharedMergeTree::PartRecord & record) const;
    /// As the join does it later. Before that, because this server reads the uncertain inserts with its own definition of the table, and the
    /// first state of the new table, which contains their partitions, is written only once. Throws if the definition is the one of another table.
    void takeSchemaOfLostTable(const SharedMergeTree::TableState & lost);
    /// See `SharedMergeTreeRestore::Callbacks`.
    VectorWithMemoryTracking<SharedMergeTree::PartRecord> copyUncertainInserts(
        SharedMergeTree::FoldedState & folded, const SharedMergeTree::Recovering & reservation, const String & epoch,
        const CheckCancelled & check_cancelled, std::atomic<size_t> & damaged);
    /// For an insert that an earlier recovery has found.
    void markIfRepeated(SharedMergeTree::PartRecord & record, const UnorderedSetWithMemoryTracking<std::string_view> & known_tokens) const;
    /// Returns nothing if there is nothing to offer, and says why in the log. The name in the record has no block number yet. `damaged` counts
    /// the inserts that a client can take for successful all the same.
    std::optional<SharedMergeTree::PartRecord> copyUncertainInsert(
        const SharedMergeTree::DataLocation & source, const SharedMergeTree::UncertainInsert & insert, const SharedMergeTree::DataLocation & target,
        const String & uid, const UnorderedSetWithMemoryTracking<std::string_view> & known_tokens, std::atomic<size_t> & damaged);
    /// Removes the directory of a part that is not a part of the table, as soon as nobody uses it. Deletes no objects.
    static void forgetPart(MutableDataPartPtr part);
    /// The same for all parts that were removed from the table and are not used any more. The setting `old_parts_lifetime` has no
    /// meaning here, because a part never comes back. It only delays the deletion of the objects, see `SharedMergeTreeCleaner`.
    /// Returns whether there are removed parts that are still used.
    bool removeUnusedParts();


    /// What a merge in one partition can be selected from. All of it was read in the session of `joined`, see section 9 of
    /// `ARCHITECTURE.md` for the order. `in_schedule_pool` says that this is a task of the background schedule pool, which must not wait
    /// for another task.
    struct MergeCandidates
    {
        /// From before everything else was read, see `SharedMergeTreeMergeTask::Selected::read_time`.
        time_t read_time = 0;
        SharedMergeTreeSession::JoinedPtr joined;
        std::shared_ptr<const SharedMergeTreePartsUpdater::Snapshot> snapshot;
        std::shared_ptr<const SharedMergeTreeMergePredicate> predicate;
        StorageMetadataPtr metadata_snapshot;
    };
    MergeCandidates readMergeCandidates(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled,
        bool in_schedule_pool, bool for_mutations = false) const;
    /// The patch parts that a merge of these parts applies. Not all that are there, but all up to the version that its result gets, and all up
    /// to `required_version`. Without a value if one of them cannot be applied yet.
    std::expected<DataPartsVector, PreformattedMessage> choosePatchesForMerge(
        const MergeCandidates & candidates, const PartsRange & range, Int64 required_version) const;
    /// The structure can be newer than the mutations of the predicate.
    MergeCandidates tryReadMergeCandidates(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const CheckCancelled & check_cancelled,
        bool in_schedule_pool, bool for_mutations) const;
    /// Returns nothing if the partition has changed after the candidates were read.
    std::unique_ptr<SharedMergeTreeJobs::Assignment> tryAssign(
        const MergeCandidates & candidates, const String & partition_id, const SharedMergeTree::Job & job) const;

    using ChooseParts = std::function<std::expected<MergeSelectorChoices, SelectMergeFailure>(const MergeCandidates & candidates)>;
    /// For a merge with `DEDUPLICATE` or `CLEANUP`: the newest version of the patch parts that it cannot leave out. It removes rows because of
    /// their values, so with old values a row would go that is not a duplicate, or not deleted, any more. `is_final`: it merges the whole
    /// partition.
    using GetRequiredPatchVersion = std::function<Int64(const MergeCandidates & candidates, bool is_final)>;
    /// Assigns a merge of the chosen parts to this replica. The result has no assignment if another job was assigned in the
    /// partition at the same moment. Then the parts have to be selected again.
    std::expected<SharedMergeTreeMergeTask::Selected, SelectMergeFailure> selectMerge(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, const ChooseParts & choose_parts,
        const CheckCancelled & check_cancelled, bool in_schedule_pool, const GetRequiredPatchVersion & get_required_patch_version = {});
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
    struct PartitionsToMerge
    {
        Strings to_merge;
        /// They have a part without rows, which can be removed.
        Strings with_empty_parts;
        /// Nobody says when they are open, and until then nothing can be done with them.
        bool has_unopened_parts = false;
    };

    /// The partitions in which this replica should look for a merge now, according to what it knows without asking Keeper.
    PartitionsToMerge getPartitionsToMerge(const MergeSelectorApplier & selector);
    /// A part without rows, for example after a mutation that has deleted all of them.
    std::expected<MergeSelectorChoices, SelectMergeFailure> selectEmptyPart(
        const MergeCandidates & candidates, const SharedMergeTreePartsCollector::CanUsePart & can_use_part) const;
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

    /// For the BACKUP that these replicas take part in: whether this one writes the data, for all `data_paths`. Throws if the
    /// definitions in the backup may not fit the data.
    bool isWriterOfBackup(const std::vector<IBackupCoordination::SharedMergeTreeReplica> & replicas, const Strings & data_paths) const;
    /// The parts of one position of the log and their structure. Waits until no accepted mutation is missing in them, because a backup does
    /// not contain mutations. Throws after a while, or at once if there is nothing to wait for.
    std::pair<SharedMergeTreePartsUpdater::HeldParts, StorageMetadataPtr> holdCompleteParts(
        const std::optional<NameSet> & partition_ids, const CheckCancelled & check_cancelled);
    /// Whether the definition stays the same when this structure is put into it. Settings and the comment of the table do not count.
    bool hasStructure(const ASTPtr & create_query, const StorageInMemoryMetadata & metadata_snapshot) const;
    bool haveSameStructure(const ASTPtr & left, const ASTPtr & right) const;
    /// Throws if the definition that the backup has stored is not the one of the parts.
    void checkDefinitionInBackup(const BackupEntriesCollector & backup_entries_collector, const StorageInMemoryMetadata & metadata_snapshot) const;

    [[noreturn]] void throwNotImplemented(std::string_view what) const;

    void startBackgroundMovesIfNeeded() override { }
    bool partIsAssignedToBackgroundOperation(const DataPartPtr &) const override { return false; }
    std::unique_ptr<MergeTreeSettings> getDefaultSettings() const override;
    CursorPromotersMap buildPromoters() override;

    /// The ones of `MergeTreeData` add up the open parts. Here not all parts are open, and right after the start none is.
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override;
    void checkPartitionCanBeDropped(const ASTPtr & partition, ContextPtr query_context) override;
    void checkPartCanBeDropped(const String & part_name, ContextPtr query_context) override;
    /// Throws if this replica has not read the parts of the table since it was loaded.
    void checkHasReadParts() const;

    /// The settings `max_table_size_rows`, `max_table_size_bytes_compressed` and `max_table_size_bytes_uncompressed`. The check of `MergeTreeData`
    /// at the beginning of an `INSERT` adds up the open parts, and it does not know what the statement adds. These count the records of all parts.
    bool hasTableSizeLimits() const;
    /// Before each part of an insert, and before a detached part is attached. As in `MergeTree`, the part that exceeds the limit is still accepted.
    void checkTableSizeLimits(const ContextPtr & query_context) const;
    /// Before a partition is copied into this table. All of its parts count together. It is always allowed to add no more than what is replaced.
    void checkTableSizeLimits(
        const DataPartsVector & added_parts, const std::optional<String> & replaced_partition_id, const ContextPtr & query_context) const;

    void dropPartsNoWaitNoThrow(const Strings & part_names) override;
    void dropPart(const String & part_name, bool detach, ContextPtr query_context) override;
    /// The patch parts that all live parts have applied. Once a patch is one of them, it stays so.
    VectorWithMemoryTracking<std::shared_ptr<const SharedMergeTree::PartRecord>> getUnusedPatches() const;
    /// Returns false if some of them can be left.
    bool removeUnusedPatches();
    void dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context) override;
    /// These are in `StorageSharedMergeTreePartitions.cpp`. Without an id all partitions, one after the other.
    void dropPartitions(const std::optional<String> & partition_id, bool detach, const ContextPtr & query_context);
    class PartitionStatement;
    /// Both return false if they have to begin again with a new block number.
    bool tryDropPartition(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, bool detach, PartitionStatement & statement);
    /// Throws if the detached part has missed a mutation that changed the structure of all others, or if it is from before a recovery that
    /// has lost the `ALTER` with the structure of the part.
    void checkHasMutationsOfAlters(const SharedMergeTree::PartRecord & detached) const;
    /// The `ALTER` that was repeated after a recovery can be another one than the lost one.
    static void checkHasColumnsOfPart(const DataPartPtr & part, const StorageInMemoryMetadata & metadata);
    /// Reads all of its rows, but only the columns of the sorting key.
    void checkIsSorted(
        const DataPartPtr & part, const String & detached_name, const StorageMetadataPtr & metadata_snapshot, const ContextPtr & query_context) const;
    /// `new_name` stays empty if another statement has taken the detached part.
    bool tryAttachPart(
        const SharedMergeTreeSession::JoinedPtr & joined, const String & detached_uid, String & new_name, PartitionStatement & statement,
        const ContextPtr & query_context);
    /// `IDataType::equals` is true for types that store the same values, also if functions give other results for them: `DateTime` with another
    /// time zone, or `Bool` and `UInt8`. So the names are compared, and of all stored columns: a key, an index, a projection, a TTL or the
    /// default of another column can read each of them.
    static void checkHasSameTypes(
        const NamesAndTypesList & columns, const NamesAndTypesList & source_columns, const String & source_name, const String & command);
    /// The bounds of the TTL come with a copied part, and merges delete rows by them. The columns that a TTL reads have the same types
    /// already, see `checkHasSameTypes`. A copied part has the `ttl hash` of its source, and merges do not trust the bounds of a
    /// part with another one, so no row would be lost without this check. It stays until that is tested with copied parts.
    static void checkHasSameTTL(
        const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata,
        const String & command);
    /// Indexes and projections are copied with the parts of another `SharedMergeTree` table. With one text they still differ if they are over
    /// an `ALIAS` that differs. From other engines they are not copied (`copyPartWithoutCalculatedFiles`).
    static void checkHasSameDerivedData(
        const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata,
        const String & command);
    /// A part that is older than a column has no values for it. The table to which it is copied would calculate others if its default differs.
    static void checkHasSameDefaults(
        const StorageInMemoryMetadata & metadata, const MergeTreeData & source, const StorageInMemoryMetadata & source_metadata,
        const DataPartsVector & parts, const String & command);
    /// With every `ALTER` that was acknowledged on any replica.
    StorageMetadataHandle getNewestMetadata(const CheckCancelled & check_cancelled) const;
    /// For parts of this table that are copied to another one, with the structure that was compared. A copy gets the metadata version of the
    /// other table, so nothing would ever convert it, and columns that the other table does not know could appear later.
    void checkCanBeCopied(const DataPartsVector & parts, Int32 metadata_version, const String & command) const;
    /// For parts of this table that leave it or are copied: throws if one of them does not have a mutation of `mutations` yet. Nothing would
    /// execute it there any more, although it was accepted, and it would count as done. By partitions, the lowest data version of these parts.
    /// The mutation of an `ALTER` does not count, the parts have a metadata version for that.
    void checkHasAcceptedMutations(
        const MapWithMemoryTracking<String, Int64> & lowest_versions, const SharedMergeTreeMutations & mutations, const String & command) const;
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
    /// The parts that one RESTORE uploads.
    class PartsOfRestore;
    /// What the parts of a backup can keep in this table.
    struct DefinitionInBackup
    {
        bool keep_level = false;
        /// Skip indexes, projections and statistics.
        bool keep_calculated_files = false;
        /// Whether the backup and the table have the same `index_granularity`.
        bool has_same_granularity = false;
        /// Whether every column has the same type in both definitions. Then a part can have an older type that needed no mutation.
        bool has_same_types = false;
        /// Columns that the table calculates in another way than the one in the backup, with the reason. Each part needs values for them.
        MapWithMemoryTracking<String, String> calculated_differently;
    };
    CopiedPart uploadPartFromBackup(
        const SharedMergeTreeSession::JoinedPtr & joined, const IBackup & backup, const String & path_in_backup, const MergeTreePartInfo & info,
        const StorageMetadataPtr & metadata_snapshot, const DefinitionInBackup & definition, const PartitionStatement & statement,
        const ContextPtr & query_context);
    /// Throws if the parts would not fit the table.
    DefinitionInBackup checkDefinitionFromBackup(
        const RestorerFromBackup & restorer, const String & data_path_in_backup, const StorageMetadataPtr & metadata_snapshot) const;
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
    /// Removes the unconfirmed ones from the parts to attach. Throws if there are no others.
    void leaveOutUnconfirmedParts(DetachedRecords & records) const;
    DetachedPartsInfo getDetachedParts() const override;
    void dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr query_context) override;
    PartitionCommandsResultInfo attachPartition(const PartitionCommand & command, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) override;
    void replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context) override;
    void movePartitionToTable(const StoragePtr & dest_table, const ASTPtr & partition, ContextPtr query_context) override;
    void attachRestoredParts(MutableDataPartsVector && parts, const ContextPtr & query_context, const std::optional<ZooKeeperRetriesInfo> & zookeeper_retries_info) override;
    /// In the memory of each server alone, every replica would repeat a TTL merge.
    bool persistsTTLMergeTimes(const MergeTreeSettings &) const override { return true; }
    /// One server makes a merge or a mutation, and the others read the same objects.
    bool replicasCompareMergedParts() const override { return false; }

    const TableZnodeInfo zookeeper_info;
    /// The definition with which the table was created or loaded, for `getDefinitionWithoutSecrets`.
    const String create_query_without_secrets;
    const LoadingStrictnessLevel loading_mode;

    MergeTreeDataWriter writer;
    MergeTreeDataMergerMutator merger_mutator;

    mutable std::mutex merges_mutex;
    std::condition_variable merge_ended;
    UnorderedSetWithMemoryTracking<SharedMergeTreeMergeTask *> running_merges;
    SharedMergeTreeMergeHints merge_hints;

    /// Set once in the constructor. Before that `getStoragePolicy` returns the configured policy.
    StoragePolicyPtr overlay_policy;
    DiskObjectStoragePtr overlay_disk;
    std::shared_ptr<SharedMergeTreePartDirectories> part_directories;

    /// Whoever changes the metadata in memory reads the current one, changes it and publishes it under this mutex. Taken before the
    /// lock of the parts. An `ALTER` of another replica must not wait for a lock of a statement, because the statement can wait for it.
    std::mutex metadata_mutex;
    std::condition_variable definition_written;
    /// Raised by each change that has to be written to the definition on this server.
    UInt64 schema_generation = 0;
    UInt64 written_generation = 0;
    BackgroundSchedulePoolTaskHolder definition_task;

    /// Taken after the lock of the parts.
    mutable std::mutex mutation_statuses_mutex;
    std::condition_variable mutation_statuses_changed;
    /// Only of mutations that the updater knows or has known. The ones that are missing here are not done.
    MapWithMemoryTracking<String, MutationStatus> mutation_statuses;
    /// How many times this server has failed to mutate a part.
    UInt64 mutation_failures = 0;
    BackgroundSchedulePoolTaskHolder mutations_task;

    /// If Keeper has lost an `ALTER`, the next one gets the same metadata version. The table has to be attached again before that, so a random
    /// number of this object keeps the entries of the query condition cache apart.
    const UInt64 query_condition_cache_nonce = thread_local_rng();

    /// The last result of `getTTLHashes`.
    mutable std::mutex ttl_hashes_mutex;
    mutable Int32 ttl_hashes_version = -1;
    mutable DataTTLHashes ttl_hashes;

    /// The last mutation of each partition that holds back the TTLs of one metadata version, by its block number. See `isTTLHeldBack`.
    mutable std::mutex ttl_holders_mutex;
    mutable Int32 ttl_holders_version = -1;
    mutable SharedMergeTreeMutationsPtr ttl_holders_mutations;
    mutable UInt64 ttl_holders_patches = 0;
    mutable UnorderedMapWithMemoryTracking<String, Int64> ttl_holders;

    std::mutex shutdown_mutex;
    std::atomic<bool> shutdown_called = false;

    /// Declared first: the updater tells it about new deduplication tokens.
    std::unique_ptr<SharedMergeTreeCleaner> cleaner;
    std::unique_ptr<SharedMergeTreeRecovery> recovery;
    /// The updater gives it the new parts.
    std::unique_ptr<SharedMergeTreeNewPartsLoader> new_parts_loader;
    std::unique_ptr<SharedMergeTreePartsUpdater> updater;
    /// Declared last: its task calls the updater and `checkTable`.
    std::unique_ptr<SharedMergeTreeSession> session;
};

}
