#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/CurrentMetrics.h>
#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>


namespace zkutil
{
using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

struct StorageID;
struct ZooKeeperRetriesInfo;

namespace SharedMergeTree
{
struct RecoveryIndex;
}

/// The membership of one replica in its table: the Keeper session, the epoch and the readonly state.
///
/// A replica has either joined or is readonly for a reason. Each join takes a new epoch. When the session ends
/// or the epoch is closed, the replica becomes readonly and a background task joins again. If its name was
/// removed or taken, or if there is no healthy table at the path, it stays readonly until somebody acts:
/// joining on its own would undo a decision of the operator, or show the rows of another table.
class SharedMergeTreeSession
{
public:
    struct Identity
    {
        String zookeeper_name;
        String table_path;
        /// The path of the registry of all tables, see `shared_merge_tree_root_path`.
        String root;
        String replica;
        /// The UUIDs of the server and of the table, as 32 hex digits.
        String server;
        String table_uuid;
        String host;
        /// See `getDataDirectoryID`.
        std::optional<String> data_directory;
    };

    /// Identifies the data directory of this server as long as the machine runs. A server holds a lock on its directory, so if
    /// another process has had the same one, that process has ended. A copy of the server has another one. Empty if the
    /// system does not tell when it was booted: then the directory proves nothing.
    static std::optional<String> getDataDirectoryID(const String & path);

    /// The parts of a new table that only the storage knows.
    struct Definition
    {
        /// Only the fields that describe the object storage are used.
        SharedMergeTree::RegistryEntry location;
        UInt64 shards = 0;
        String metadata;
        String columns;
        /// The table can be recovered without Keeper, see `RECOVERY.md`.
        bool has_recovery = false;
        /// How many deduplication tokens a partition keeps. The recovery state contains it.
        UInt64 token_window = 0;
        /// The `CREATE` statement without secrets. The recovery state contains it as a proposal for the operator.
        String create_query;
        std::optional<ReplicatedDatabaseEntry> database_entry;
        /// The statement also fills the table, for example `CREATE TABLE ... AS SELECT`. So it must not join the table of somebody else.
        bool must_be_new = false;
        /// Only for a table with recovery, before anything is written. Throws if the settings or the object storage do not allow that.
        std::function<void(const String & incarnation)> check_recovery_is_possible;
        /// Object storage has no transaction with Keeper, so this is called before the table is created there.
        std::function<void(const SharedMergeTree::TableObject &)> write_table_object;
        /// Called only if Keeper has never created a table with these objects, so nothing can refer to them. Does not throw.
        std::function<void(const String & incarnation, const Strings & names)> remove_objects;
    };

    struct Joined
    {
        zkutil::ZooKeeperPtr keeper;
        std::shared_ptr<const SharedMergeTreeKeeper> table;
        SharedMergeTreeKeeper::JoinedEpoch epoch;
        /// The parts that this epoch writes. The same object in each session of the epoch.
        std::shared_ptr<SharedMergeTreeAttempts> attempts;
    };
    using JoinedPtr = std::shared_ptr<const Joined>;

    /// Why nothing may be committed in a table with recovery, see `SharedMergeTreeRecovery`.
    struct RecoveryProblem
    {
        String reason;
        /// The table was recovered in another Keeper. Then it can still be joined and read here.
        bool is_replaced = false;
        /// The object storage has entries of the log that Keeper does not have.
        bool is_keeper_behind = false;
        bool ends_by_itself = false;
    };

    /// What `CREATE` knows already when it compares a table with the object storage for the first time.
    struct ComparisonStart
    {
        /// From Keeper, before anything of the table was read from the object storage.
        SharedMergeTree::Recovery recovery;
        Int32 recovery_version = 0;
        /// After that, and before the requests to the object storage.
        UInt64 look_ns = 0;
        /// Has read ahead what the comparison needs first. Empty if the statement has just created the table itself: then it has written the
        /// objects, and nobody can have added anything.
        std::optional<SharedMergeTreeRecoveryObjects> objects;
    };

    /// The epoch under which this server has its parts: as long as it is open, other replicas keep their objects. It can be closed
    /// already, and it can belong to an earlier session.
    struct Protector
    {
        std::shared_ptr<const SharedMergeTreeKeeper> table;
        SharedMergeTreeKeeper::JoinedEpoch epoch;
    };

    /// Which differences between the definition on this server and the table are allowed.
    enum class StructureCheck
    {
        /// Everything that an `ALTER` can change, because the replica can have missed one. It takes the structure from Keeper.
        Immutable,
        /// None: whoever creates a replica has just written what they want.
        Equal,
        /// None, because the table was never altered. Except if it was recovered: then its first `ALTER` can have been lost together with Keeper.
        EqualUnlessRecovered,
    };

    /// How the storage takes part in joining.
    struct Callbacks
    {
        /// Throws if the disk of this server does not fit the table, or its definition. `start` can be `nullptr`.
        std::function<void(const SharedMergeTreeKeeper::OpenResult &, StructureCheck, const ComparisonStart * start)> check_table;
        /// Only the part of it about the disk.
        std::function<void(const SharedMergeTreeKeeper &)> check_object_storage;
        /// For a table with the feature `Format::recovery`.
        std::function<SharedMergeTreeRecoveryObjects(const String & incarnation)> get_recovery_objects;
        /// Even a CREATE with recovery off must look for a previous table that can be recovered.
        std::function<SharedMergeTreeRecoveryObjects(const String & table_path)> get_recovery_index;
        /// In each new session, before anything is committed in it. With `start`, the caller also has to call `write_index_entry`. Otherwise it is
        /// `nullptr`.
        std::function<std::optional<RecoveryProblem>(
            zkutil::ZooKeeper &, const SharedMergeTreeKeeper &, Int64 marker_czxid, const ComparisonStart * start)> check_recovery;
        /// Has to return before this replica commits anything. Only for a table that Keeper has: an entry of one that never existed would block
        /// the path for ever.
        std::function<void(const String & incarnation)> write_index_entry;
        /// Before the last replica drops a table, also one without recovery. Returns a problem unless Keeper has not started with an older copy of
        /// its data for certain.
        std::function<std::optional<RecoveryProblem>(
            const zkutil::ZooKeeperPtr &, const SharedMergeTreeKeeper &, const std::function<void()> & check_cancelled)> prove_keeper;
        /// After `CREATE` has joined. Returns when the object storage has the entry of the join, and Keeper knows that.
        std::function<void(const std::function<void()> & check_cancelled)> wait_for_recovery;
        /// After the last replica has left a table, and before its nodes are removed. Returns why they have to stay, if that is so.
        std::function<std::optional<String>(
            const zkutil::ZooKeeperPtr &, const SharedMergeTreeKeeper::OpenResult &, const std::function<void()> & check_cancelled)> finish_recovery;
        /// Whether `check_recovery` has to look again.
        std::function<bool()> has_recovery_problem;
        /// See `SharedMergeTreeRecovery::findForeignDeletion`.
        std::function<std::optional<String>(const Joined &)> find_foreign_deletion;
        /// Reads the parts in the new epoch. Returns the number of the last entry of the log that they contain.
        std::function<Int64(const Joined &)> load;
        /// The parts that were loaded become the parts of the table. Called before anybody else gets the new epoch.
        std::function<void(const JoinedPtr &)> activate;
        /// The epoch goes on in a new session, so the parts are still the right ones. Returns why this is not possible, if Keeper
        /// does not have everything that it has confirmed before.
        std::function<std::optional<String>(const JoinedPtr &)> resume;
        /// After `activate` or `resume`, as soon as `tryGetJoined` returns the new session. For tasks that have found none and sleep until
        /// there is one. If they were started any earlier, they could find none again, and nobody would start them after that.
        std::function<void()> wake;
        /// See the setting `shared_merge_tree_max_log_entries`.
        std::function<UInt64()> get_max_log_entries;
        /// Before a join with a new epoch. Returns which entries of the log are missing although this process knows them.
        std::function<std::optional<String>(zkutil::ZooKeeper &, const SharedMergeTreeKeeper &)> find_lost_entries;
        /// `can_read` is false if other replicas do not have to keep the data of this one any more.
        std::function<void(bool can_read)> deactivate;
        /// For `SYSTEM RESTORE REPLICA`. Throws if the database is `Replicated` and this server is not registered in it any more: then no
        /// statement on another server would ever drop the table here.
        std::function<void()> check_database_replica;
        /// Called for each join, because it can change. Nothing if the database is not `Replicated`. Throws if it is not known.
        std::function<std::optional<SharedMergeTree::DatabaseReplica>()> get_database_replica;
    };

    SharedMergeTreeSession(ContextPtr context_, const StorageID & table_id, Identity identity_, Callbacks callbacks_);
    ~SharedMergeTreeSession();

    /// For `CREATE`: creates the table if there is none, and joins it.
    void create(const Definition & definition, const ZooKeeperRetriesInfo & retries_info);

    /// Starts the background task. Returns after its first attempt to join, whether it succeeded or not.
    void start();

    /// Looks at the epoch as soon as possible, without waiting for its watch.
    void schedule();

    /// For a replica that is too far behind the log. Without an open epoch, it holds back nobody. It joins again from the set of parts.
    /// `was_in_vain` is true if it has not caught up since the last join. Then it waits longer each time. Returns false if the epoch
    /// can still be open.
    bool closeLateEpoch(const Joined & current, bool was_in_vain);
    /// The last join has helped, so the next one does not have to wait.
    void onLogApplied();

    /// The table that `SYSTEM RESTORE REPLICA` has joined.
    struct RestoredTable
    {
        String incarnation;
        Int64 created_ms;
    };

    struct RestoreResult
    {
        /// Empty if the replica has connected again by itself meanwhile.
        std::optional<RestoredTable> table;
        /// Keeper does not have the table, so there is nothing to join. `SharedMergeTreeRestore` can change that.
        bool needs_recovery = false;
    };

    /// For `SYSTEM RESTORE REPLICA`, if the name of this replica was removed: joins again as `CREATE` does. Returns after the join, and
    /// throws with the reason if the statement cannot help.
    RestoreResult restore(const std::function<void()> & check_cancelled);

    /// Stops the background task. The replica is readonly and does not join again. Can be called repeatedly, also before `start`.
    void stop();

    /// After `stop`: shows others that this process does not use its epoch any more. With `close_epoch`, the next one can
    /// take the name at once, wherever it runs. That is only allowed if no query uses a part, because nobody keeps the data
    /// for a closed epoch.
    void disconnect(bool close_epoch);

    /// For `DROP TABLE`, after `disconnect`: gives up the name. The last replica also drops the table. If the name
    /// does not belong to this table any more, nothing in Keeper changes. If the epoch is not of this process, it takes some time
    /// to see whether anybody uses it. Without `wait_for_owner` this throws `DropPostponedException` with the time that is left.
    void leave(const std::function<void()> & check_cancelled, bool wait_for_owner);

    struct Location
    {
        String table_path;
        String root;
    };

    /// What a statement has seen of another replica so far.
    struct MemberObservation
    {
        /// The session that the wait belongs to. What was observed in it proves nothing in another one.
        zkutil::ZooKeeperPtr keeper;
        /// Nothing if this server has not joined the table.
        JoinedPtr joined;
        std::shared_ptr<const SharedMergeTreeKeeper> table;
        std::optional<String> epoch;
        /// If this is set, a name with another owner does not exist for the statement.
        std::optional<SharedMergeTree::DatabaseReplica> database_replica;
        /// Of the replica. A name can belong to another table with the same path.
        String table_uuid;
        /// A node that exists while the server of the replica is alive. Checked in the request that removes the name.
        std::optional<String> must_not_exist;
        /// Only if the epoch was not closed.
        std::optional<SharedMergeTreeKeeper::Observation> observation;
        Stopwatch since_observation;
    };

    /// For `SYSTEM DROP REPLICA`. Looks at the replica once, without waiting, and returns for how many milliseconds it still has to
    /// be observed. Returns nothing if there is no such name, and throws if that replica is alive.
    std::optional<UInt64> observeMember(const String & replica, MemberObservation & member) const;

    /// Removes the name of another replica that is gone for good. It never drops the table. Returns false if there is no such name,
    /// and throws if that replica is alive. If its epoch was not closed, this returns only when more than the timeout of its session
    /// has passed since the first look. So a statement about many tables looks at all of them first, and waits only once.
    bool removeMember(const String & replica, MemberObservation & member, const std::function<void()> & check_cancelled);

    /// The same for a table that this server has not joined and does not need to have. `keeper` of the observation has to be set. The
    /// first one returns nothing also if there is no table.
    static std::optional<UInt64> observeMember(
        const Location & location, const String & replica, MemberObservation & member, const LoggerPtr & log);
    static bool removeMember(
        const Location & location, const String & replica, MemberObservation & member, const std::function<void()> & check_cancelled,
        const LoggerPtr & log);
    /// The names in this table that belong to `database_replica` of the observation. Nothing also if there is no table.
    static Strings findMembers(const Location & location, MemberObservation & member);

    /// The id of a new fence of this epoch. All fences take their numbers from here, so no two of them are the same.
    SharedMergeTree::AttemptID makeFence(const Joined & current);

    /// Called while the exception of a failed read is handled, usually because an object of the part was not found. Returns the
    /// exception for the client: the object was deleted because the epoch was closed that has to protect it, or it is lost, or nobody
    /// knows. Without `protector` it is known that the epoch was closed.
    std::exception_ptr explainMissingObject(const String & part_name, const std::optional<Protector> & protector);

    JoinedPtr tryGetJoined() const;
    /// Throws an exception with the reason if the replica is readonly.
    JoinedPtr getJoined() const;
    /// For an insert or a finished merge, which can wait. Returns nothing if the replica is readonly only until something ends by itself, for example
    /// because its session was lost. Throws an exception with the reason if somebody has to act first.
    JoinedPtr tryGetJoinedForInsert() const;

    /// Empty if the replica has joined.
    String getReadonlyReason() const;
    /// Whether it is certain that `DROP TABLE` would only remove the local table, see `leave`. Asks Keeper. If the statement also goes to the
    /// other replicas, that has to be true for all of them: then it is not enough that the name of this one is missing.
    bool isOnlyLocal(bool on_all_replicas) const;
    time_t getReadonlyStartTime() const;

    const Identity & getIdentity() const { return identity; }
    zkutil::ZooKeeperPtr getKeeper() const;

private:
    /// For a statement about other replicas. Returns nothing if there is no table that this server has not joined.
    static std::optional<SharedMergeTreeKeeper::OpenResult> openForStatement(
        const Location & location, const String & replica, MemberObservation & member);

    using OpenResult = SharedMergeTreeKeeper::OpenResult;
    using JoinMode = SharedMergeTreeKeeper::JoinMode;

    /// For a table that an older version has created, and has not finished: writes the first state to the object storage, and turns recovery on.
    /// `is_own`: this statement has created the table.
    void startRecovery(zkutil::ZooKeeper & keeper, const Definition & definition, const OpenResult & opened, bool is_own) const;

    OpenResult open(zkutil::ZooKeeper & keeper) const;

    /// An attempt to create the table that did not succeed, or for which the reply was lost.
    struct UnfinishedCreation
    {
        SharedMergeTreeKeeper::Creation creation;
        std::unique_ptr<SharedMergeTreeKeeper> table = {};
        /// The objects of the incarnation. Set before they are written.
        Strings objects = {};
    };

    /// The request that has created the table, if its reply has arrived.
    struct ConfirmedCreation
    {
        zkutil::ZooKeeperPtr keeper;
        /// Before the request was sent, by the monotonic clock.
        UInt64 begin_ns = 0;
    };

    /// What a `CREATE` has done so far. It lasts longer than a session, because the statement goes on in the next one.
    struct CreationProgress
    {
        std::optional<UnfinishedCreation> unfinished;
        /// The incarnation of the table that the statement has created itself, or empty.
        String created;
        /// Empty again after the first try to join the table.
        std::optional<ConfirmedCreation> confirmed;
        /// The objects of attempts that Keeper has refused. Nobody has to wait for that before the end of the statement.
        ThreadPoolCallbackRunnerLocal<void> removals;
    };

    /// `can_be_stopped`: there is a query that waits for the result, so `check_cancelled` can end it.
    void createOrJoin(
        const Definition & definition, CreationProgress & progress, const std::function<void()> & check_cancelled, bool can_be_stopped);
    /// Writes the objects of a new table and looks for a lost one at the same path, all at once, and then creates the table in Keeper. Returns also
    /// if another replica was faster. If the index has a table that Keeper does not know, nothing is created.
    SharedMergeTree::RecoveryIndex createTable(
        const zkutil::ZooKeeperPtr & keeper, const Definition & definition, CreationProgress & progress,
        const std::function<SharedMergeTree::RecoveryIndex()> & read_index) const;
    /// After this the attempt cannot take effect any more, or it already has.
    void resolve(zkutil::ZooKeeper & keeper, const Definition & definition, CreationProgress & progress) const;
    /// Who uses the epoch that the name of this replica has. See "Is anybody alive under an epoch?" in `ARCHITECTURE.md`.
    enum class Owner
    {
        /// This process has tried to create it.
        This,
        /// The epoch was closed, or its process has ended.
        Nobody,
        /// Somebody who is alive, or who has taken the name after the first look.
        Other,
        /// Look again after `wait_ms`, or as soon as `active` has changed.
        Unknown,
    };

    struct Ownership
    {
        Owner owner;
        UInt64 wait_ms = 0;
        /// The request that closes the epoch has to check it.
        std::optional<SharedMergeTreeKeeper::Observation> observation = {};
    };

    /// Two processes can have the same identity, for example after a server was copied. If each took the name back from the
    /// other one, this would never end. So the first look at the name goes by the identity, and from then on the name must
    /// have the epoch that was found then, or one that this process has tried to create.
    void rememberFirstLook(const OpenResult & opened);
    /// Does not wait. `opened` must have a member and must have been read in this session just before.
    Ownership findOwner(const zkutil::ZooKeeper & keeper, const OpenResult & opened);
    String describeOtherOwner(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch) const;

    /// Why the replica is still readonly after an attempt to join.
    struct Obstacle
    {
        String reason;
        /// Empty if somebody has to act first.
        std::optional<UInt64> retry_ms = {};
        bool can_read = false;
        /// Nobody has to act, and it does not take long. So an insert waits.
        bool ends_by_itself = false;
    };

    static Obstacle describePause(UInt64 pause_ms);
    static String describeLostWrites(const String & evidence);
    /// If Keeper was restored from an older snapshot, it does not have everything that it has confirmed to this process. Only for
    /// a process whose last epoch is gone, so before it joins with a new one.
    std::optional<String> findLostWrites(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table) const;
    std::optional<Obstacle> findRecoveryProblem(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid, bool * is_replaced = nullptr) const;
    /// Whether somebody has begun to recover the table in another Keeper. If not, the task runs when somebody does.
    bool watchReplaced(const Joined & current);
    enum class Look
    {
        Good,
        Closed,
        HasRecoveryProblem,
    };
    /// One request, and no watch: `join` and `reconnect` have set these.
    Look look(const Joined & current) const;
    /// Whether `active` of the epoch `held` belongs to this session. Then others see that the process is there, and nothing has to be
    /// written for that.
    bool isActiveInSession(zkutil::ZooKeeper & keeper) const;
    /// Goes on with the epoch `held`, in a new session or after an obstacle. Returns nothing if the replica is connected again, or if
    /// the epoch was closed. Then `held` is empty.
    std::optional<Obstacle> reconnect(const zkutil::ZooKeeperPtr & keeper, bool is_active);

    /// The two cases of `SYSTEM RESTORE REPLICA`.
    enum class RestoreMethod
    {
        /// The table is there, only the name of this replica is missing.
        JoinAgain,
        /// Keeper does not have the table any more.
        Recover,
    };
    /// Throws if the statement cannot help.
    RestoreMethod chooseRestoreMethod(zkutil::ZooKeeper & keeper, const OpenResult & opened) const;
    /// Why this replica does not join a table that is not the one of its last epoch.
    String describeOtherTable() const;
    /// A statement that waits for `task` to join again.
    struct RestoreRequest
    {
        /// Only `task` uses it before the answer, and only the statement after it.
        RestoreResult result;
        bool is_answered = false;
        std::exception_ptr error = {};
    };
    using RestoreRequestPtr = std::shared_ptr<RestoreRequest>;
    /// Joins with a new epoch. Returns nothing if the replica has joined. If its name was removed, only for `restore_for`.
    std::optional<Obstacle> attach(const zkutil::ZooKeeperPtr & keeper, const RestoreRequestPtr & restore_for);
    /// Whether the replica may join although its name is missing. If the statement needs something else, it gets the reason.
    bool canJoinAgain(zkutil::ZooKeeper & keeper, const RestoreRequestPtr & request);
    /// Only the first answer counts. Nothing happens if no statement waits.
    void answerRestore(const RestoreRequestPtr & request, std::exception_ptr error);
    /// Another table was created at the path after this process had joined the one that was there. Not known after a restart.
    bool isOtherTable(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table) const;
    /// Returns nothing if the replica has joined, and otherwise the milliseconds to wait, because Keeper is out of memory. Without
    /// `can_write` it can be read afterwards, but nobody gets the epoch from `tryGetJoined`.
    [[nodiscard]] std::optional<UInt64> join(
        const zkutil::ZooKeeperPtr & keeper, OpenResult opened, JoinMode mode,
        const std::optional<SharedMergeTreeKeeper::Observation> & observation, bool can_write = true);

    /// For an epoch that this process has created without getting the reply. A join can take long, for example while Keeper has
    /// no memory, so it sends signs of life for this epoch, too.
    void holdFoundEpoch(const zkutil::ZooKeeperPtr & keeper, const OpenResult & opened);
    /// Without `active`, others can see only by this that the epoch of this process is in use. Sends a sign if one is due, and
    /// returns the milliseconds until the next one. Returns nothing if the epoch was closed.
    std::optional<UInt64> signLife(zkutil::ZooKeeper & keeper);
    void forgetHeld();
    /// The parts could not be loaded in the epoch `held`, so it holds back the whole log. This must not go on for ever.
    void closeUnloadedEpoch(const zkutil::ZooKeeperPtr & keeper);
    /// The pause after a join that has not helped a replica that is too far behind, or after one that has failed. `SYSTEM RESTORE REPLICA`
    /// waits only for a short one, after an error that goes away by itself.
    std::optional<Obstacle> findPauseBeforeJoin(bool is_restored) const;
    /// Returns the milliseconds until the next attempt.
    UInt64 pauseAfterFailedJoin(const String & error, bool ends_by_itself);
    /// Returns false if the epoch can still be open.
    bool closeEpoch(const Joined & current);

    void run();
    /// The liveness node is removed only together with a check that the epoch is still the one of this process.
    void removeLivenessNode(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const SharedMergeTreeKeeper::JoinedEpoch & epoch) const;
    /// The same if it is not known whether the epoch was created. `record` is what the request would have stored.
    void removeUnconfirmedLivenessNode(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const String & epoch, const SharedMergeTree::Epoch & record) const;
    void setJoined(JoinedPtr joined_);
    void setReadonly(const String & reason, bool can_read, bool ends_by_itself);

    SharedMergeTree::LogEntry closeEntry(const String & author, UInt64 fence, const String & closed) const;
    static bool removeMember(
        const Location & location, const String & replica, MemberObservation & member, const std::function<void()> & check_cancelled,
        const LoggerPtr & log, const std::function<SharedMergeTree::LogEntry()> & make_entry);

    const ContextPtr context;
    const Identity identity;
    const Callbacks callbacks;
    const LoggerPtr log;
    /// A table in a database without UUIDs cannot be told apart from another one, so it never joins.
    const bool has_uuid;

    mutable std::mutex mutex;
    JoinedPtr joined;
    String readonly_reason;
    /// See `Obstacle`.
    bool readonly_ends_by_itself;
    time_t readonly_start_time = 0;
    std::optional<CurrentMetrics::Increment> readonly_metric;

    /// The joins since the replica has caught up with the log for the last time, and the time since the epoch of the last one was
    /// closed because of the length of the log.
    size_t joins_in_vain = 0;
    Stopwatch since_join_in_vain;

    /// The number for the next entry that an own epoch writes without a block number. Joining uses 0.
    std::atomic<UInt64> next_fence = 1;

    /// Both under `mutex`.
    RestoreRequestPtr restore_request;
    std::condition_variable restore_answered;

    /// Set once the first attempt to join has ended.
    std::condition_variable first_attempt;
    bool attempted = false;
    /// Set under `mutex`. A request to the object storage looks at it without the lock.
    std::atomic<bool> stopped = false;

    /// These are used by `create`, by the task, which starts later, and by `leave`, after the task has ended.
    ///
    /// The epochs that this process has tried to create. They are its own, also if the reply was lost.
    UnorderedSetWithMemoryTracking<String> own_epochs;
    /// The epoch that the name had at the first look. It can be the own one from before a restart, or the one of a copy.
    /// Empty if there was no name, or the one of another table.
    String found_epoch;
    bool has_looked = false;

    /// An epoch of which it is not known yet whether its process is alive. Only valid in one session.
    struct ObservedEpoch
    {
        String epoch;
        Int64 session_id;
        /// The time since `active` has been missing, or since the first look if it is still there.
        Stopwatch watch{};
        /// Set as soon as `active` is missing.
        std::optional<SharedMergeTreeKeeper::Observation> versions = {};
        /// Its process has shown up. If it is connected, it is still there.
        bool is_alive = false;
    };
    std::optional<ObservedEpoch> observed;

    /// The last epoch in which this process could write, also after it was closed.
    std::optional<SharedMergeTreeKeeper::JoinedEpoch> last_joined_epoch;
    /// Its table, if that has recovery.
    std::optional<String> last_recoverable_incarnation;
    /// The last epoch of this process, until it is known to be closed. In contrast to `joined`, it stays without a session.
    JoinedPtr held;
    /// The parts were loaded in this epoch. Otherwise the ones that the table still has are from an earlier epoch, and nobody
    /// keeps their objects any more.
    bool is_held_loaded = false;
    /// In the session of `held`, Keeper still has everything that it has confirmed to this process, as far as the process knows.
    bool is_held_checked = false;
    /// The time since `active` of this epoch was lost, or since Keeper has accepted the last sign of life. If nobody knows it, a
    /// sign is due.
    std::optional<Stopwatch> since_last_sign;
    UInt64 sign_period_ms = 0;
    size_t failures = 0;
    struct FailedJoins
    {
        /// In a row. Those that end by themselves count only if they have left an epoch.
        size_t count = 0;
        String last_error;
        /// The same with the time of the next attempt.
        String reason;
        UInt64 pause_ms = 0;
        bool ends_by_itself = false;
        Stopwatch since_last{};
    };
    FailedJoins failed_joins;
    BackgroundSchedulePoolTaskHolder task;
};

}
