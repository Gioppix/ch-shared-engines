#pragma once

#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/RecoveredTree.h>
#include <Storages/SharedMergeTree/RecoveryState.h>
#include <Storages/MergeTree/MergeTreeCommittingBlock.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Core/UUID.h>

#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <variant>


namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

class ZooKeeperWithFaultInjection;

/// A suffix is local to one Keeper. Block numbers include the base of the partition.
class SharedMergeTreeBlockNumbers
{
public:
    SharedMergeTreeBlockNumbers(String partition_, Int64 base_);
    Int64 fromNodeName(std::string_view name) const;
    CommittingBlock parse(std::string_view name, std::string_view data) const;

private:
    String partition;
    Int64 base;
};

/// Keeper has lost an entry of the log that the object storage still needs: a later one was committed. It does not come back by itself.
class LostLogEntryException : public Exception
{
public:
    using Exception::Exception;

    LostLogEntryException * clone() const override { return new LostLogEntryException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    const char * name() const noexcept override { return "DB::LostLogEntryException"; }
    const char * className() const noexcept override { return "DB::LostLogEntryException"; }
};

/// One table incarnation. A caller supplies the same session throughout an operation.
class SharedMergeTreeKeeper
{
public:
    /// `has_recovery_` is what `T/format` says. Without it, no commit would look for `T/replaced`, so there is no default.
    SharedMergeTreeKeeper(SharedMergeTree::TableMarker marker_, SharedMergeTree::RegistryEntry registry_, bool has_recovery_);

    enum class OpenState
    {
        Missing,
        Empty,
        Table,
        Dropping,
        Recovery,
        Foreign,
        Damaged,
    };

    struct OpenResult;

    /// Discovery never writes. Only `CREATE` may claim an empty path or finish
    /// a pending drop. On `ATTACH` a failure to identify the table means readonly.
    static OpenResult tryOpen(
        zkutil::ZooKeeper & keeper, const String & table_path, const String & configured_root, const String & replica = {},
        const std::function<void()> & check_cancelled = {});

    static SharedMergeTree::RootID initializeRoot(zkutil::ZooKeeper & keeper, const String & root, const String & candidate_id);

    /// Reserve before writing the identity object. Never retry a send, even
    /// after a lost reply. A resolution can use another session and be repeated.
    class Creation
    {
    public:
        Creation(const Creation &) = delete;
        Creation & operator=(const Creation &) = delete;
        Creation(Creation &&) = default;
        const String & incarnation() const
        {
            return id;
        }

        const String & fencePath() const
        {
            return fence;
        }

        void cancel(zkutil::ZooKeeper & keeper);

        /// True after an unused reservation was cancelled or Keeper rejected
        /// the transaction. Only these cases permit deleting the identity object.
        bool wasRefused() const
        {
            return state == State::Refused;
        }

    private:
        friend class SharedMergeTreeKeeper;
        Creation(String id_, String fence_, String root_id_)
            : id(std::move(id_)), fence(std::move(fence_)), root_id(std::move(root_id_)) {}

        enum class State
        {
            Reserved,
            Sent,
            Refused,
            Absent,
            Created,
        };
        State state = State::Reserved;
        String id;
        String fence;
        String root_id;
    };

    static Creation reserveIncarnation(
        zkutil::ZooKeeper & keeper, const String & root, const String & root_id, const UUID & random = UUIDHelpers::generateV4());
    Coordination::Requests prepareCreate(zkutil::ZooKeeper & keeper, const SharedMergeTree::LogEntry & create, Creation & creation) const;
    void createTable(zkutil::ZooKeeper & keeper, const SharedMergeTree::LogEntry & create, Creation & creation) const;
    /// A path that is reserved for a table that is being recovered, or that was given up and is not free yet.
    struct Reservation
    {
        SharedMergeTree::Recovering record;
        /// The original bytes, which can have fields that are unknown here.
        String data;
        Int64 czxid = -1;
        Int32 format_version = -1;
        bool is_abandoned = false;
    };

    /// Throws if there is a reservation that was not made by a recovery in this root, because nobody may continue or remove it.
    static std::optional<Reservation> readReservation(zkutil::ZooKeeper & keeper, const String & table_path, const String & root);

    /// Takes the path for the table of `creation` by the rules of `CREATE`. After an error without an answer of Keeper, call
    /// `disarmReservation`, which can use another session, and then `readReservation`: whatever is there now counts, whoever has made it.
    void reserveRecovery(zkutil::ZooKeeper & keeper, const String & source, Creation & creation) const;
    static void disarmReservation(zkutil::ZooKeeper & keeper, Creation & creation);

    /// Every run of a worker needs its own epoch, and it has to be there before the first object is written under it. It is closed from the
    /// beginning, so nothing can be committed under it. Empty if the reservation has gone.
    std::optional<String> registerRecoveryEpoch(zkutil::ZooKeeper & keeper, const Reservation & reservation, Int64 created) const;

    /// Which of these tables were dropped or released under this root and are not cleaned up yet. An object of theirs can be deleted at any
    /// moment, unless somebody has a reference to it.
    Strings findDroppedTables(zkutil::ZooKeeper & keeper, const Strings & incarnations) const;

    struct HeldReference
    {
        String path;
        Int64 czxid = 0;
    };
    /// For each of these uids that the table `holder` has a reference to, one of them. As long as it exists, the objects of the uid do, too.
    MapWithMemoryTracking<String, HeldReference> findReferences(
        zkutil::ZooKeeper & keeper, const Strings & owners, const String & holder) const;

    enum class BuildResult
    {
        /// Everything is there, and each node has the content of the tree.
        Complete,
        /// The table was published, or the attempt was given up.
        NoReservation,
        /// A table was dropped whose objects the tree refers to, so this tree can never be completed.
        OwnerDropped,
    };
    /// The whole tree except the marker. Any number of workers can do that at the same time, and each of them can stop anywhere.
    BuildResult buildRecoveredTree(
        zkutil::ZooKeeper & keeper, const Reservation & reservation, const SharedMergeTree::RecoveredTree & tree,
        const std::function<void()> & check_cancelled = {}) const;

    /// Only after the object storage has decided for this table. False if the reservation has gone, see `readReservation` and `tryOpen`.
    bool publishRecoveredTable(
        zkutil::ZooKeeper & keeper, const Reservation & reservation, const SharedMergeTree::RecoveredTree & tree) const;

    /// Only after the decision for something else. Then no worker can add anything to the tree. False if the reservation has gone.
    static bool abandonRecovery(zkutil::ZooKeeper & keeper, const String & table_path, const Reservation & reservation);
    /// Removes the tree of an abandoned attempt with its references, and frees the path. Like `finishDrop`, it can be stopped and repeated.
    static void finishAbandoning(
        zkutil::ZooKeeper & keeper, const String & table_path, const Reservation & reservation, const std::function<void()> & check_cancelled = {});

    /// False disarms a late multi. It does not authorize removal of the table
    /// object. Keeper could have lost a committed table after a lost reply.
    bool resolveCreate(zkutil::ZooKeeper & keeper, Creation & creation) const;
    String newEpoch(const zkutil::ZooKeeper & keeper, const UUID & random = UUIDHelpers::generateV4()) const;

    /// For a table that was opened with the state `starting`, after its generation has got a first state in the object storage. Nobody
    /// joins before, so the position stays the one of this state. If somebody else was faster, nothing changes. Open the table again in both cases.
    void setRecoveryOn(zkutil::ZooKeeper & keeper, const OpenResult & opened) const;

    /// `T/recovery` and the entries of the log after its position.
    struct RecoveryLog
    {
        SharedMergeTree::Recovery recovery;
        Int32 version = 0;
        /// `T/replaced` exists. Then nothing from this Keeper may get into the object storage any more: another Keeper goes on with the
        /// table, and entries that were committed here afterwards would change what a recovery finds.
        bool is_replaced = false;
        /// Only for `LogOf::DroppedTable`: somebody else has begun to remove the nodes, so nobody needs the log any more.
        bool is_removed = false;
        /// Without gaps. The first ones that have not more than `max_bytes` together, but at least one if there is any.
        VectorWithMemoryTracking<SharedMergeTree::Delta::Entry> entries;
    };
    enum class LogOf
    {
        Table,
        /// The last replica has left the table, and its nodes are not removed yet. The czxid is the one of `T/dropping-<incarnation>`.
        /// Without the entry of the drop itself.
        DroppedTable,
    };
    /// What the caller expects to find. If it is right, one request is enough. If it is wrong, the result is right nevertheless. The reading
    /// ends with `last_entry` or some entries later, also if there are more. If it is not after the position, it does not count.
    struct ExpectedRecoveryLog
    {
        Int64 position = 0;
        Int64 last_entry = 0;
    };
    /// Reads one entry after the other until the limit, or until `last_entry` if it is given. `T/replaced` is read together with the last
    /// ones, so if it did not exist, all of them are from before. `marker_czxid` is the one of the table that was opened.
    /// If an entry is lost, this returns the ones before it. Without any, or with `last_entry`, it throws `LostLogEntryException`, but only
    /// if a later one is in the same request.
    RecoveryLog readRecoveryLog(
        zkutil::ZooKeeper & keeper, Int64 marker_czxid, size_t max_bytes, std::optional<Int64> last_entry = {},
        LogOf log_of = LogOf::Table, const std::optional<ExpectedRecoveryLog> & expected = {}) const;
    struct FoundEntry
    {
        Int64 number = 0;
        /// When it was committed, in milliseconds by the clock of Keeper.
        Int64 time_ms = 0;
    };
    /// The first entry after `position`. Nothing if there is none. Nobody removes the entries after the position of `T/recovery`, so if it is
    /// that one and the next entry is another one, Keeper has lost what was between them. Only then the log is listed, or at its end.
    std::optional<FoundEntry> findEntryAfter(zkutil::ZooKeeper & keeper, Int64 position) const;
    /// Throws `LostLogEntryException` if the entry after `position` is missing. Only for a `last` after it that was committed, and after a `sync`.
    /// Does nothing if `T/recovery` has another position by now, or if the table was dropped or has stopped.
    void checkHasEntryAfter(zkutil::ZooKeeper & keeper, Int64 marker_czxid, Int64 position, Int64 last) const;
    /// After the object storage has got the entries up to `position`. Returns false if somebody else was faster.
    bool advanceRecovery(
        zkutil::ZooKeeper & keeper, Int64 marker_czxid, const RecoveryLog & read, Int64 position, const String & id,
        LogOf log_of = LogOf::Table) const;
    /// After `generation-<generation>` was found `closed`: stops the table for all replicas.
    void setReplaced(zkutil::ZooKeeper & keeper, Int64 marker_czxid, UInt64 generation) const;

    enum class JoinMode
    {
        Create,
        Attach,
        /// Only for an open epoch that this process has tried to create.
        /// Name that exact epoch in the closing entry.
        ReplaceOwn,
        /// Only for a `CREATE` after observing an open epoch for inactivity.
        /// No wait is needed for an epoch proven closed.
        TakeOverInactive,
    };

    struct JoinedEpoch
    {
        String epoch;
        Int64 marker_czxid;
        Int64 epoch_czxid;
    };

    /// Both timeouts are the ones that Keeper has granted. The one of the owner is stored in the epoch record,
    /// even if the owner reconnects with a different session timeout.
    static UInt64 signPeriodMs(UInt64 owner_timeout_ms);
    static UInt64 observationTimeoutMs(UInt64 observer_timeout_ms, UInt64 owner_timeout_ms);

    /// Read together before waiting for a replica without an `active` node.
    struct Observation
    {
        Int32 epoch_cversion;
        Int32 alive_version;
        bool operator==(const Observation &) const = default;
    };

    /// A takeover needs the entry that closes the previous epoch. An exception,
    /// including one from the multi-read after joining, does not mean that
    /// `owner.epoch` is closed. Read the name again before attempting another join.
    JoinedEpoch join(
        zkutil::ZooKeeper & keeper, const SharedMergeTree::Replica & owner, const SharedMergeTree::Epoch & record,
        JoinMode mode, const SharedMergeTree::LogEntry * close_previous = nullptr, std::optional<Observation> observation = {}) const;

    /// Send a due sign via `SharedMergeTreeKeeperBackoff::tryStartSign`
    /// before a request that grows. False means the epoch is gone.
    bool signalLife(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    enum class CloseResult
    {
        Closed,
        Gone,
        Retry,
    };

    /// For shutdown and `DETACH`, once this epoch will serve no more queries
    /// or attempts. Keep the member. On `Retry`, check the deadline and pause.
    CloseResult closeOwnEpoch(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const SharedMergeTree::LogEntry & close) const;

    enum class ReconnectResult
    {
        Active,
        Closed,
        Retry,
    };

    /// After any due sign of life in a new session. Remain read-only
    /// until this session has installed its own `active` node. Serialize calls
    /// per table. Only the newest session may start an attempt, including
    /// after `Retry`. On `Closed`, read the member before considering a join.
    ReconnectResult reconnect(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    enum class EpochStatus
    {
        Open,
        Closed,
        /// Neither open nor proven closed. The proof is kept as long as the table exists, so Keeper has lost writes.
        Lost,
        /// The table was dropped or recovered since, so nothing is known about its earlier epochs.
        OtherTable,
    };

    /// Only for an epoch whose join was confirmed. Another one may never have existed.
    EpochStatus getEpochStatus(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    /// Send once in the same session. An empty result means the epoch is gone.
    std::optional<Coordination::Requests> prepareReconnect(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    /// Include in every position write and reconnect multi.
    Coordination::RequestPtr checkEpoch(const JoinedEpoch & joined) const;

    /// For a cleanup that has to work after the epoch was closed, but never in another table that reuses the path.
    Coordination::RequestPtr checkMarker(const JoinedEpoch & joined) const;

    /// Send once, on the same session that read the name. A retry must build a new multi.
    Coordination::Requests prepareJoin(
        zkutil::ZooKeeper & keeper, const SharedMergeTree::Replica & owner, const SharedMergeTree::Epoch & record,
        JoinMode mode, const SharedMergeTree::LogEntry * close_previous = nullptr, std::optional<Observation> observation = {}) const;

    enum class DropResult
    {
        NotOwner,
        Active,
        Retry,
        Left,
        Dropping,
        /// This is the last replica that Keeper knows, and nobody has compared Keeper with the object storage yet. Nothing has changed.
        NotCompared,
    };

    enum class DropAuthor
    {
        /// This process has created the epoch or has tried to, so the epoch closes itself, and `active` is removed with it.
        OwnEpoch,
        /// A process that resumes a local drop after a restart does not know its epoch. It has found this one with its own
        /// UUIDs, but a copy of the server has the same UUIDs. So a fresh epoch is the author, and a connected owner stays:
        /// the result is `Active`, and nothing has changed.
        ///
        /// Unless the data directory proves that the previous process has stopped,
        /// pass the observation from the start of the wait.
        FreshEpoch,
    };

    /// Only the epoch in `owner` leaves. If the name has another one, the result is `NotOwner`.
    /// On `Retry` the caller must check cancellation and start again from the reads.
    /// The last replica may only leave if `is_compared`: in this session, Keeper had everything that the object storage has. Otherwise Keeper can
    /// have lost the other replicas, and the table would be dropped for them too.
    DropResult dropReplica(
        zkutil::ZooKeeper & keeper, const String & replica, const SharedMergeTree::Replica & owner,
        const SharedMergeTree::LogEntry & close, DropAuthor author = DropAuthor::OwnEpoch,
        std::optional<Observation> observation = {}, const std::optional<String> & local_data_directory = {},
        bool is_compared = false) const;

    /// Complete a drop already committed by the last replica. A cancellation
    /// can interrupt any batch. The next caller starts from the remaining nodes.
    /// A return does not prove that the path is free. Before reusing it,
    /// call `tryOpen` again, since another process may have taken it already.
    void finishDrop(zkutil::ZooKeeper & keeper, const std::function<void()> & check_cancelled = {}) const;

    enum class RemoveResult
    {
        NotFound,
        Active,
        Retry,
        Removed,
    };

    /// `SYSTEM DROP REPLICA` never drops the table. Without a joined author,
    /// the entry uses a fresh epoch which is proven closed by the same multi.
    /// An open epoch without `active` needs the observation from the start of the wait.
    /// While the node `must_not_exist` exists, the replica counts as active.
    RemoveResult removeMember(
        zkutil::ZooKeeper & keeper, const String & replica, const String & expected_epoch,
        const SharedMergeTree::LogEntry & close, const JoinedEpoch * author = nullptr,
        std::optional<Observation> observation = {}, const std::optional<String> & must_not_exist = {}) const;

    /// The names whose last owner was this replica of a `Replicated` database. There can be more than one, if its server got another
    /// name by its config and has created the table again. Throws if a record is damaged, because it can be one of them.
    Strings findMembers(zkutil::ZooKeeper & keeper, const SharedMergeTree::DatabaseReplica & database_replica) const;

    /// The table exists, but nobody uses it. This is only possible after `removeMember`.
    bool hasNoMembers(zkutil::ZooKeeper & keeper) const;

    const String & tablePath() const
    {
        return registry.table_path;
    }

    const SharedMergeTree::TableMarker & getMarker() const
    {
        return marker;
    }

    const SharedMergeTree::RegistryEntry & getRegistry() const
    {
        return registry;
    }

    /// Whether the table has the feature `Format::recovery`. It is the same for all epochs that can write.
    bool hasRecovery() const { return has_recovery; }

    String metadataPath() const;
    String columnsPath() const;
    String partsPath() const;
    String detachedPath() const;
    String mutationsPath() const;
    String blockNumbersPath(const String & partition) const;
    String jobsPath(const String & partition) const;
    String replicaPath(const String & name) const;
    String activePath(const String & epoch) const;
    String alivePath(const String & epoch) const;
    String positionPath(const String & epoch) const;
    String markerPath() const;
    String epochPath(const String & epoch) const;
    String tokenPath(const String & hash) const;
    String recoveryPath() const;
    /// Exists after the table was recovered in another Keeper. Then nothing may be committed or deleted here.
    String replacedPath() const;
    String cleanerPath() const;
    String cleaningPath() const;
    String lastCleaningPath() const;
    String retiredPath(const String & uid) const;
    /// Its children are the parts that use objects of this one.
    String referencesPath(const String & uid) const;
    String referencePath(const String & owner, const String & referrer) const;
    String logPath() const;
    String logPath(Int64 sequence) const;
    static Int64 parseLogName(std::string_view name);

    /// Each hash is exactly the name of a node under `deduplication_hashes`. As in
    /// `ReplicatedMergeTree`, it begins with the partition id and an underscore. Without
    /// it, an insert into two partitions would find its own token of the other one.
    using TokenHashes = VectorWithMemoryTracking<String>;

    /// The tokens that exist, only to save an upload. This read can lag behind,
    /// so it decides nothing. After a hit, call `readTokens`.
    TokenHashes findTokens(ZooKeeperWithFaultInjection & client, const TokenHashes & hashes) const;

    enum class TokenState
    {
        Missing,
        /// The uid is the one that was passed, so this attempt was committed.
        Own,
        /// The rows of another insert are in the table.
        Duplicate,
        /// A statement has removed the rows of that insert. A commit may replace the token.
        Void,
    };

    struct TokenView
    {
        struct Item
        {
            String hash;
            TokenState state = TokenState::Missing;
            /// Of the node that a commit replaces.
            Int64 czxid = -1;
        };

        /// In the order of the hashes that were passed.
        VectorWithMemoryTracking<Item> tokens;
        /// Of the node with the void ranges. A commit that replaces a token checks it.
        Int32 void_version = 0;
        /// If false, only `Own` still means something. `Missing` and `Void` allow no commit,
        /// and this replica cannot wait for the rows of a `Duplicate`.
        bool epoch_open = false;
    };

    /// The only view that decides about duplicates. Throws if the read fails or the table is gone,
    /// which never proves a duplicate. Before an insert succeeds without a commit of its own,
    /// the replica has to read the log to its head in the same session.
    TokenView readTokens(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & partition,
        const TokenHashes & hashes, const String & uid) const;

    /// The ephemeral node `cleaner`. It only saves double work, so nothing
    /// that is removed under it may rely on being the only one.
    struct Lease
    {
        Int64 czxid;
        /// By the clock of Keeper, in milliseconds.
        Int64 ctime;
        /// False if another epoch or an earlier session of this one holds it.
        bool is_own;
    };

    /// A write that grows. Returns the lease as it is after the attempt, or nothing
    /// if it has just disappeared.
    std::optional<Lease> takeLease(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;
    /// Removes only this node, never the one of a later holder.
    void removeLease(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Lease & lease) const;
    bool isLeaseHeld(zkutil::ZooKeeper & keeper, const Lease & lease) const;
    /// Replaces the node, so that others see that the holder goes on. A write that grows. Returns nothing if the lease was lost.
    std::optional<Lease> renewLease(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Lease & lease) const;

    struct TokenNode
    {
        String hash;
        Int64 czxid;
        /// By the clock of the leader of Keeper, in milliseconds.
        Int64 ctime;
    };
    using TokenNodes = VectorWithMemoryTracking<TokenNode>;

    /// Each token of the table that is not known yet.
    TokenNodes listTokens(zkutil::ZooKeeper & keeper, const std::function<bool(const String &)> & is_known) const;
    /// The nodes that these tokens have now. The ones that do not exist are left out.
    TokenNodes readTokenNodes(zkutil::ZooKeeper & keeper, const TokenHashes & hashes) const;
    /// Removes exactly these nodes, and skips the ones that are gone or were replaced:
    /// a new node under the same hash protects other rows. Returns false if the lease was
    /// lost. Then some of the nodes can still be there. Throws if the table is gone.
    bool removeTokens(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Lease & lease, const TokenNodes & nodes,
        const std::function<void()> & check_cancelled = {}) const;

    struct VoidRangeCleaning
    {
        /// False if a range was added meanwhile. Then try again.
        bool is_finished = true;
        size_t removed = 0;
        /// For each range that has to stay the last token in it. While that one exists, the range cannot go.
        TokenNodes last_tokens;
    };

    /// Removes each void range that no token has a block in. If one cannot be read, no range is removed.
    VoidRangeCleaning removeVoidRanges(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const std::function<void()> & check_cancelled = {}) const;

    /// Why the log is long, for the operator: which replica, or what else, needs the entries up to `newest_entry`. The replica that asks
    /// tells what it has applied itself, because its position in Keeper can be older.
    String explainLongLog(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & own_replica, Int64 applied, Int64 newest_entry,
        UInt64 max_log_entries) const;

    struct Sweep
    {
        /// When it began, by the clock of Keeper in seconds. What was written later is the matter of the next one.
        Int64 started = 0;
        /// Why it has deleted nothing.
        String error;
    };

    /// Writes how a round of cleaning has ended, with an empty `error` if it had none. Keeps the result of the last sweep if there
    /// is no new one.
    void writeLastCleaning(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & replica, Int64 now, std::string_view error,
        const std::optional<Sweep> & sweep = {}) const;

    struct SweepTimes
    {
        /// Of the last sweep, if there was one.
        std::optional<Int64> swept;
        /// It has found too much and deleted nothing.
        bool has_error = false;
        /// When somebody has written to the table or discarded something for the last time. Both by the clock of Keeper, in seconds.
        Int64 last_change = 0;
        /// Then `findOrphans` refuses the table, see `findFeatureWithoutSweep`.
        std::optional<String> feature_without_sweep;
    };
    SweepTimes readSweepTimes(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    /// What a statement needs to know that takes rows out of a partition.
    struct PartitionView
    {
        /// With the blocks whose rows were removed by a statement, so their tokens suppress no insert any more.
        SharedMergeTree::BlockNumbers numbers;
        /// Each commit that adds a void range raises it.
        Int32 version = 0;
    };
    using PartitionViews = MapWithMemoryTracking<String, PartitionView>;

    /// Afterwards `readPartitions` finds the partition, also if it was never used before.
    void createPartition(const std::shared_ptr<zkutil::ZooKeeper> & keeper, const JoinedEpoch & joined, const String & partition) const;

    /// A fresh view. The partitions that never had a block number are left out, so there is nothing to remove in them.
    /// Throws if the table or the epoch is gone, because then nobody can say that.
    PartitionViews readPartitions(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Strings & partitions) const;
    /// The same for all partitions of the table.
    PartitionViews readAllPartitions(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    /// A record of parts that were removed from the table and whose objects can still exist:
    /// a drained entry of the log, or `retired/<uid>`. Each open epoch has passed the
    /// entry and holds none of its parts, so nobody uses them any more.
    struct Garbage
    {
        /// Of the entry. Nothing for a `retired` record.
        std::optional<Int64> sequence;
        VectorWithMemoryTracking<SharedMergeTree::RemovedPart> parts;
        /// The one that has found it. The references have to be read in the same one.
        Int64 session_id = 0;
    };

    struct GarbageList
    {
        /// The ones whose deletion has begun already come first.
        VectorWithMemoryTracking<Garbage> garbage;
        /// Drained entries that removed no part. Only the entry itself has to go.
        VectorWithMemoryTracking<Int64> empty_entries;
        /// The newest entry always stays, because a join needs it. If it has removed parts too,
        /// another entry has to follow before they can go.
        bool is_newest_garbage = false;
        /// It was read and has removed no part.
        bool is_newest_empty = false;
        Int64 newest_entry = -1;
        /// Nothing was left out because it was too much for one call.
        bool is_complete = true;
        /// Nothing is left, not even something that has to wait for a replica: each open epoch has passed all entries of the log, and
        /// these are only the newest one, if it has removed no part, and the ones that are too young. A `retired` record can still
        /// wait for its last reference. It goes when a part is deleted, so there is a round then. While `Holding::holds_all` is set,
        /// there must not be any entry that is too young, and no `retired` record.
        bool is_finished = false;
        /// Garbage that has to wait because of `Holding`.
        size_t held = 0;
        /// The ones of them that were read just now. If there are any, another call can find more.
        size_t newly_held = 0;
    };

    /// Which garbage with parts has to stay for now, although nobody needs it. This is only a delay. Whether something can go
    /// at all never depends on it.
    struct Holding
    {
        struct Entry
        {
            Int64 ctime = 0;
            /// A statement has dropped or replaced the parts, and nothing has taken over their rows.
            bool is_dropped = false;
        };

        bool holds_all = false;
        /// In milliseconds by the clock of Keeper. An entry that is younger stays.
        Int64 max_ctime = std::numeric_limits<Int64>::max();
        Int64 max_ctime_of_dropped = std::numeric_limits<Int64>::max();
        /// The entries that were held before, so that they are not read in each round and do not take the place of others.
        MapWithMemoryTracking<Int64, Entry> entries;
        /// The uids that were being deleted then. A new one can belong to an entry that is held here, if it is old enough for another
        /// replica. If that one has died, somebody has to finish the deletion.
        UnorderedSetWithMemoryTracking<String> being_deleted;
        /// The `retired` records that had a reference when they were read. They can be many, and stay for months, so they are not
        /// read in each round. The caller removes what it has released the last reference of, and forgets all of them sometimes,
        /// because other replicas release references too.
        UnorderedSetWithMemoryTracking<String> referenced;

        /// How many milliseconds are missing until the entry is old enough. Not positive if it is.
        Int64 getMissingAge(const Entry & entry) const
        {
            return entry.ctime - (entry.is_dropped ? max_ctime_of_dropped : max_ctime);
        }
        bool holds(const Entry & entry) const { return holds_all || getMissingAge(entry) > 0; }
    };

    /// What a round of the cleaner depends on, read in one request and without `sync`. It only saves rounds that can do nothing: what
    /// may go is always read again by `findGarbage` and never follows from this.
    struct CleaningLook
    {
        /// Sorted. Also the epochs that were not asked for.
        Strings epochs;
        VectorWithMemoryTracking<Int64> log;
        /// Of the open epochs that were asked for.
        Strings inactive_epochs;
        Int64 passed_by_all = 0;
        UnorderedSetWithMemoryTracking<Int64> in_use;
        /// Changes with each `retired` record that comes or goes.
        Int64 retired_pzxid = 0;
        /// Somebody has begun to delete parts. If that replica has died, another one has to finish it.
        bool is_deleting = false;
    };
    CleaningLook lookBeforeCleaning(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Strings & epochs) const;

    /// Reads at most `max_entries` entries, the oldest first, and as many that are still in use. What it
    /// finds stays garbage forever, but only the same session can begin to clean it.
    GarbageList findGarbage(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, size_t max_entries, Holding & holding) const;

    /// Several `Garbage` that are cleaned together, so that they share the requests.
    struct CleaningPlan
    {
        /// The division of the parts of one `Garbage`.
        struct Record
        {
            Garbage garbage;
            /// All of their objects can be deleted, the one with the highest number last.
            VectorWithMemoryTracking<SharedMergeTree::RemovedPart> unreferenced;
            VectorWithMemoryTracking<SharedMergeTree::RemovedPart> referenced;
            /// Nodes for references to the unreferenced parts. They are empty now, and nobody can add a reference any more.
            Strings empty_references;
        };
        /// Without the ones that are finished already, and without the ones for which the list has no room now.
        VectorWithMemoryTracking<Record> records;
        /// The entries of the log that somebody else has finished.
        VectorWithMemoryTracking<Int64> finished_entries;
        /// The content and the version of the node `cleaning` that has the unreferenced parts of all `records`.
        SharedMergeTree::Cleaning list;
        Int32 list_version = 0;
        /// False if all of the parts were announced before.
        bool has_changed_list = false;
    };

    /// Announces the deletion of the unreferenced parts, so that an audit does not miss their objects.
    /// Throws `ZSESSIONEXPIRED` if another session has found one of the records. A write that grows.
    CleaningPlan beginCleaning(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, std::span<const Garbage> batch) const;
    /// Only after each object of the unreferenced parts is gone. The caller takes all records out of the plan for which that is not
    /// proven. They stay in Keeper, and their parts stay in the list. Returns false if another cleaner has changed the list or finished
    /// one of the records. Then call `beginCleaning` again: the division can be another one by now. A write that grows.
    bool finishCleaning(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const CleaningPlan & plan) const;
    /// Only for `GarbageList::empty_entries`. Needs no lease, and Keeper accepts it also when it is short of memory.
    void removeEntries(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const VectorWithMemoryTracking<Int64> & entries) const;
    /// For `GarbageList::is_newest_garbage`. Does nothing if another entry has followed `newest_entry` already.
    /// A lost reply does no harm. A write that grows.
    void appendEmptyEntry(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const SharedMergeTree::LogEntry & entry, Int64 newest_entry) const;

    /// An open epoch without `active`, so its replica has no session. All of this was read at the same moment.
    struct InactiveEpoch
    {
        String epoch;
        String replica;
        UInt64 session_timeout_ms = 0;
        Int64 czxid = 0;
        /// Each reconnect changes it, also one whose session has ended again. The end of a session does not.
        Int64 pzxid = 0;
        Int32 alive_version = 0;
        Int32 position_version = 0;
        /// The replica holds back too much of the log. Then a sign of life does not protect its epoch.
        bool is_behind = false;

        /// Whether nobody has used the epoch between this read and the later one.
        bool isUnusedUntil(const InactiveEpoch & later) const;
    };

    /// The own epoch is never one of them. A stale read does no harm: `closeInactiveEpoch` compares all of it again.
    VectorWithMemoryTracking<InactiveEpoch> findInactiveEpochs(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, UInt64 max_log_entries) const;
    /// Only after the whole cutoff, with what was read when it began. Afterwards nothing that was written under this epoch can be
    /// committed, and cleaning does not wait for the replica. The replica stays a member and joins again when it comes back.
    /// Returns false if somebody has used the epoch since, or if it is closed already. A write that grows.
    bool closeInactiveEpoch(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const InactiveEpoch & epoch, const SharedMergeTree::LogEntry & close) const;

    enum class CompactResult
    {
        /// There are only a few nodes, or somebody else has changed the list at the same time.
        Nothing,
        /// This has written the list. More nodes can be left.
        Moved,
        /// The list has no room, so the nodes stay.
        Full,
    };
    /// Moves the proofs that epochs were closed from their own nodes into one list, if there are many. No proof is ever lost.
    /// A write that grows.
    CompactResult compactClosedEpochs(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    using UIDs = UnorderedSetWithMemoryTracking<String>;

    /// With a feature, places that `findOrphans` does not read can name an object. Returns a feature for which nobody has written down
    /// which ones these are, and what looks there.
    static std::optional<String> findFeatureWithoutSweep(const SharedMergeTree::Format & format);

    struct Orphans
    {
        /// No record names them, and none ever will. Only the session that has found them may delete their objects.
        UIDs uids;
        /// Keeper has neither the epoch of these uids nor the proof that it was closed, so it has lost writes. Nobody may delete them.
        UIDs unknown;
        Int64 session_id = 0;
    };

    /// Which of the uids belong to nobody. Their objects must have been listed before the call. `get_live` applies the log to its
    /// head in the same session and returns the uids of all live parts. Throws if anything contradicts the result, for example
    /// a reference to a part without a record.
    Orphans findOrphans(
        zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const UIDs & candidates, const std::function<UIDs()> & get_live) const;

    /// What Keeper shows about one replica.
    struct ReplicaStatus
    {
        enum class State : uint8_t
        {
            /// The record of the replica is damaged.
            Unknown = 0,
            Active = 1,
            /// The epoch is open without `active`.
            Silent = 2,
            Closed = 3,
        };

        String replica;
        String epoch;
        String server;
        State state = State::Unknown;
        /// The last write that shows that the replica was alive, in milliseconds. An active one does not have to write.
        Int64 last_sign_time = 0;
        std::optional<SharedMergeTree::Position> position;
        std::optional<UInt64> supported_layout;
        /// Whether no open epoch has applied less than this one, and the log goes on after that. Nothing if that is not known.
        std::optional<bool> holds_cleaning;
        /// What is wrong with the records. Damage of one replica does not hide the others.
        String exception;
    };
    using ReplicaStatuses = VectorWithMemoryTracking<ReplicaStatus>;

    /// Each name in the table, and each open epoch without a name, which is damage. Only for those who watch the table: not all
    /// of it is read at the same moment, so it proves nothing.
    ReplicaStatuses readReplicas(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    /// Nothing if no round of cleaning has ended yet. If the record is damaged, `error` says so.
    std::optional<SharedMergeTree::LastCleaning> readLastCleaning(zkutil::ZooKeeper & keeper) const;

    /// The number of the last entry of the log. The names of all entries can be a long list, so this looks for it above the
    /// position of the own epoch: no later entry is ever removed as long as that is open. Returns nothing if it was closed.
    std::optional<Int64> findLogHead(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, Int64 position) const;

    struct Floor
    {
        Int64 position;
        std::shared_ptr<void> pin;
    };

    struct Committed
    {
        Int64 sequence;
        /// Only of a move: the entry in the log of the table that the parts have left.
        std::optional<Int64> source_sequence;
    };

    /// Definite refusal, including for an insert. This fence cannot have
    /// another send outstanding. The caller can retry or discard the uid.
    /// An expired session observed before the send means `Reason::Fence`.
    struct Refused
    {
        enum class Reason
        {
            Epoch,
            Fence,
            Metadata,
            MissingInput,
            ExistingOutput,
            /// A token exists, a void one was replaced or removed meanwhile, or the void ranges of the partition have changed.
            /// This proves no duplicate. Call `readTokens` again.
            Token,
            /// There is another mutation by now. Read `mutations` again. A mutation also needs new block numbers after that.
            Mutations,
            /// Another statement has taken rows out of the partition. Call `readPartitions` again.
            Partition,
            /// The table was recovered in another Keeper, and everything goes on there.
            Replaced,
            Other,
        };
        Reason reason;
        Coordination::Error code;
        String path;
        std::optional<size_t> extra_index;
        /// Only of a move: whether the request belongs to the table that the parts leave.
        bool is_in_source = false;
    };

    struct Unknown
    {
        std::exception_ptr error;
    };

    using CommitResult = std::variant<Committed, Refused, Unknown>;
    class Insert;
    class Mutation;
    class Update;

    class Commit
    {
    public:
        Commit(const Commit &) = delete;
        Commit & operator=(const Commit &) = delete;
        ~Commit() noexcept;

        /// The other side of `MOVE PARTITION`: the table that the parts leave, with the fence of `allocateDrop`.
        struct MoveSource
        {
            /// `send` gives it back after a refusal, then it can be used again.
            std::unique_ptr<Commit> commit;
            SharedMergeTree::LogEntry entry;
            Floor floor;
            const PartitionViews & partitions;
            /// Of the schema that was compared with the one of the other table. A part with a newer one must not leave this table.
            Int32 metadata_version;
        };

        /// One send per fence, except that a drop can be sent again after a refusal, with another `id`. Its block number still holds
        /// back everything that could add a part below it. An `UPDATE` can be sent again too, see there.
        /// Use the exact input and output records in the entry. Extra operations follow the epoch check and precede the
        /// removals and creates. On refusal their index is relative to extra.
        /// A part can use the objects of another one only if the entry removes that one, or a part that uses them too. Then this
        /// creates the reference. Raise the acknowledged minimum to the committed sequence before
        /// returning success. An unknown outcome keeps the floor pinned.
        /// Creates each token of the entry. One that is `Void` in `tokens` is replaced.
        /// Adds the void ranges of the entry to `partitions`, which needs each partition that has one, or a patch for its rows.
        /// The commit is refused with the reason `Metadata` if the table does not have `metadata_version`. Without it, an insert
        /// checks the version of its part, and nothing else is checked. A higher version than the one of the part means that the
        /// caller has looked at everything that has happened in between, which this function cannot know.
        /// A move is one multi for both tables, in the session of both. The fence of this commit alone decides its outcome.
        CommitResult send(
            const SharedMergeTree::LogEntry & entry, Floor floor_, const Coordination::Requests & extra = {},
            const TokenView * tokens = nullptr, const PartitionViews * partitions = nullptr, std::optional<Int32> metadata_version = {},
            MoveSource * move_source = nullptr);

        /// Only after an unknown send. Hand off this object, even on query
        /// cancellation. Returns the sequence if committed, nullopt if absent,
        /// and throws while the outcome is unknown. A retry needs a new fence.
        /// Keep a uid, but never reuse a fence id as the next entry's id.
        std::optional<Int64> resolve(zkutil::ZooKeeper & live_session);
        /// Otherwise `resolve` asks a Keeper that can have started with an older copy of its data since, see `SharedMergeTreePartAttempt`.
        bool wasSentIn(const zkutil::ZooKeeper & live_session) const { return session.get() == &live_session; }
        /// After `resolve`, like the one of `Committed`. Not set if the entry is gone.
        std::optional<Int64> getSourceSequence() const { return source_sequence; }
        bool mayBeCommitted() const
        {
            return state == State::Unknown || state == State::Committed;
        }

        const String & fencePath() const
        {
            return fence;
        }

        /// Only of an insert, `allocateDrop`, `allocateAttach` or an `allocateReplace` that removes the parts below it.
        Int64 blockNumber() const
        {
            return block;
        }

        /// Only of `allocateReplace` and `allocateAdditions`: one for each new part, in ascending order within a partition.
        const VectorWithMemoryTracking<Int64> & blockNumbers() const
        {
            return new_blocks;
        }

    private:
        friend class SharedMergeTreeKeeper;
        friend class Insert;
        friend class Mutation;
        friend class Update;
        enum class Kind
        {
            Block,
            Drop,
            /// New parts in place of all others of the partition, or in addition to them.
            Replace,
            Job,
            Attempt,
            Mutation,
            Update,
        };
        enum class State
        {
            Allocated,
            Unknown,
            Committed,
            Absent,
            Rejected,
        };
        Commit(
            std::shared_ptr<ZooKeeperWithFaultInjection> client_, std::shared_ptr<zkutil::ZooKeeper> session_,
            const SharedMergeTreeKeeper & table, const JoinedEpoch & joined_, Kind kind_, String partition_);

        /// The index of the first request of each group in the multi.
        struct Layout
        {
            size_t epoch = 0;
            size_t fence = 0;
            size_t metadata = 0;
            size_t first_input = 0;
            size_t first_output = 0;
            size_t first_partition = 0;
            size_t first_token = 0;
            size_t replaced = 0;
            size_t log = 0;
        };

        void check(const SharedMergeTree::LogEntry & entry, const Floor & floor_) const;
        Layout append(
            Coordination::Requests & ops, const SharedMergeTree::LogEntry & entry, const Coordination::Requests & extra,
            const TokenView * tokens, const PartitionViews * partitions, std::optional<Int32> metadata_version = {}) const;
        static Refused getRefusal(const Layout & layout, size_t index, Coordination::Error code, const String & path);
        std::optional<Int64> resolveOwn(zkutil::ZooKeeper & live_session);

        std::shared_ptr<ZooKeeperWithFaultInjection> client;
        std::shared_ptr<zkutil::ZooKeeper> session;
        JoinedEpoch joined;
        String marker;
        String incarnation;
        String root;
        UInt64 shards;
        bool has_recovery;
        String epoch_path;
        Kind kind;
        String partition;
        String fence;
        Int64 block = 0;
        /// Besides `fence`, which alone decides about the outcome. They hold back merges, and are removed by the commit, too.
        Strings block_paths;
        VectorWithMemoryTracking<Int64> new_blocks;
        /// The partition of each of them.
        Strings new_partitions;
        State state = State::Allocated;
        String id;
        Floor floor{-1, {}};
        /// Set by `resolve`.
        std::optional<Int64> resolved_sequence;
        std::optional<Int64> source_sequence;
        /// Of a move, from `send` until the outcome is known.
        std::unique_ptr<Commit> source;
    };

    /// Adopt a confirmed fence together with the session that created it.
    /// The caller owns it until this returns. For a job the caller must compare
    /// the entry's uid, target and ordered inputs with the assignment before
    /// calling `send`. Resolution may outlive the table object.
    std::unique_ptr<Commit> adoptFence(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, std::shared_ptr<zkutil::ZooKeeper> session,
        const JoinedEpoch & joined, String fence_path) const;

    class Insert : private Commit
    {
    public:
        using Commit::send;
        using Commit::resolve;
        using Commit::wasSentIn;
        using Commit::mayBeCommitted;
        using Commit::fencePath;
        using Commit::blockNumber;

    private:
        friend class SharedMergeTreeKeeper;
        Insert(
            std::shared_ptr<ZooKeeperWithFaultInjection> client_, std::shared_ptr<zkutil::ZooKeeper> session_,
            const SharedMergeTreeKeeper & table, const JoinedEpoch & joined_, String partition_)
            : Commit(std::move(client_), std::move(session_), table, joined_, Kind::Block, std::move(partition_)) {}
    };

    /// The lowest open block number of each partition that has one. The session has to be the one of a joined replica.
    MapWithMemoryTracking<String, Int64> readFirstOpenBlocks(zkutil::ZooKeeper & keeper, const Strings & partitions) const;

    /// What a mutation has to read **before** it takes its block numbers. Whatever changes after that makes `allocateMutation` or
    /// the commit fail. So a mutation with a higher id has a higher number in every partition, and none appears below a known one.
    struct MutationsView
    {
        SharedMergeTree::Mutations mutations;
        Int32 version;
        /// Without the partitions of patch parts, which no mutation changes.
        Strings partitions;
        Int64 partitions_czxid;
        Int32 partitions_cversion;
    };

    MutationsView readMutations(zkutil::ZooKeeper & keeper) const;
    /// Every new mutation raises it. It can be too old, but then a request that checks it is refused.
    Int32 readMutationsVersion(zkutil::ZooKeeper & keeper) const;

    /// A mutation before its commit, or an `ALTER` that needs one.
    class Mutation : private Commit
    {
    public:
        using Commit::resolve;
        using Commit::mayBeCommitted;
        using Commit::fencePath;
        /// As in `ReplicatedMergeTreeMutationEntry`.
        using BlockNumbers = std::map<String, Int64>;

        /// The name of its node.
        const String & mutationID() const
        {
            return mutation_id;
        }

        const BlockNumbers & blockNumbers() const
        {
            return numbers;
        }

        /// The entry contains the mutation with its id. If it is the one of an `ALTER`, this also replaces the structure of the table.
        /// `metadata_version` is the version that the table has to have before.
        /// An `ALTER` is also refused with the reason `Mutations` if there is a new partition. Its parts can have the old structure, and
        /// without a number of the mutation there, nobody would ever convert them. For another mutation, a new partition comes later.
        /// `other_requests` do not belong to the table. If one of them is refused, the reason is `Other`.
        CommitResult send(
            const SharedMergeTree::LogEntry & entry, Floor floor_, Int32 metadata_version, const Coordination::Requests & other_requests = {});

    private:
        friend class SharedMergeTreeKeeper;
        Mutation(
            std::shared_ptr<ZooKeeperWithFaultInjection> client_, std::shared_ptr<zkutil::ZooKeeper> session_,
            const SharedMergeTreeKeeper & table, const JoinedEpoch & joined_)
            : Commit(std::move(client_), std::move(session_), table, joined_, Kind::Mutation, {}) {}

        String mutation_id;
        BlockNumbers numbers;
        SharedMergeTree::Mutations next;
        Int32 version = 0;
        /// That no partition was created after the view.
        Coordination::RequestPtr partitions_check;
    };

    /// Takes a block number in each of `partitions`, which are some of `view`. Returns nullptr if there is another mutation or
    /// another partition by now. Then read the view again, and select the partitions again.
    std::unique_ptr<Mutation> allocateMutation(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const MutationsView & view,
        const Strings & partitions, const SharedMergeTree::AttemptID & fence) const;

    /// A lightweight `UPDATE` before its commit. All its patch parts appear at once.
    class Update : private Commit
    {
    public:
        using Commit::resolve;
        using Commit::wasSentIn;
        using Commit::mayBeCommitted;
        using Commit::fencePath;
        using BlockNumbers = Mutation::BlockNumbers;

        /// The number in each partition whose rows can change. It is the version of the patches for this partition.
        const BlockNumbers & blockNumbers() const
        {
            return numbers;
        }

        /// Of `allocatePatches`: one for each patch part.
        const VectorWithMemoryTracking<Int64> & patchBlockNumbers() const
        {
            return new_blocks;
        }

        /// The parts of the entry have the numbers of `patchBlockNumbers`, in the same order. `view` has the partitions that they change.
        ///
        /// After some refusals the same parts can be sent again, because the numbers are still there:
        /// - `Partition`: a statement has taken rows out of a partition since `view` was read. Read it again.
        /// - `Metadata`: the table does not have `metadata_version`. Only if `StorageSharedMergeTree::getChangedStructure` finds nothing that the
        ///   `ALTER`s have done to the rows, the parts still fit to the table, and can be sent with the new version.
        /// After the reason `Fence` the rows that the `UPDATE` has read are going away. Then it has to begin again.
        CommitResult send(
            const SharedMergeTree::LogEntry & entry, Floor floor_, const PartitionViews & view, Int32 metadata_version,
            const Coordination::Requests & extra = {});

    private:
        friend class SharedMergeTreeKeeper;
        Update(
            std::shared_ptr<ZooKeeperWithFaultInjection> client_, std::shared_ptr<zkutil::ZooKeeper> session_,
            const SharedMergeTreeKeeper & table, const JoinedEpoch & joined_)
            : Commit(std::move(client_), std::move(session_), table, joined_, Kind::Update, {}) {}

        BlockNumbers numbers;
    };

    bool hasLightweightUpdates(zkutil::ZooKeeper & keeper) const;

    /// Adds the feature `Format::lightweight_updates` if the table does not have it, and creates the nodes for the locks of updates.
    /// Throws `SUPPORT_IS_DISABLED` as long as a replica of an older version is in the table: it would take a patch part for an ordinary
    /// one. After that, no such replica can join any more.
    void enableLightweightUpdates(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const;

    /// Takes a block number in each of `partitions`, which exist. From now on no job goes past these numbers.
    std::unique_ptr<Update> allocateUpdate(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const Strings & partitions,
        const SharedMergeTree::AttemptID & fence) const;

    /// Takes the own block number of each patch part. `partitions` are the ones of the parts, so one can be there several times.
    /// Called once, when all parts are written.
    void allocatePatches(Update & update, Strings partitions) const;

    struct ExistingToken
    {
        /// The first one found. Others can exist too.
        String hash;
    };

    /// Allocates nothing if one of the tokens exists. Do not pass the ones that are `Void`.
    std::variant<std::unique_ptr<Insert>, ExistingToken> allocateInsert(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition,
        const TokenHashes & absent) const;

    /// The fence of `DROP PARTITION`, a block number of its own. The commit removes parts below it, and its void range begins at 0
    /// and ends below it. `view` has to be older than this fence. Returns nullptr if no block can be below it.
    std::unique_ptr<Commit> allocateDrop(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition,
        const PartitionView & view) const;

    /// The block number of one attached part.
    std::unique_ptr<Commit> allocateAttach(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const String & partition) const;

    /// For `REPLACE PARTITION` and `ATTACH PARTITION FROM`: one block number for each of `count` new parts. With `view`, there is one
    /// more below them, and the commit removes all parts below that one, as the commit of a drop does. `view` has to be older than
    /// this call. Ask for them only when the new parts are complete, because no merge goes across these numbers.
    std::unique_ptr<Commit> allocateReplace(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const SharedMergeTree::AttemptID & fence,
        const String & partition, const PartitionView * view, size_t count, const String & type = "replace") const;
    /// For `RESTORE`: one block number for each new part, in the partition that has the same place in `partitions`. Nothing is removed.
    std::unique_ptr<Commit> allocateAdditions(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const SharedMergeTree::AttemptID & fence,
        const Strings & partitions) const;

    /// Requests for the commit of a move from the table `other` to this one. Throws if one of them has recovery, because
    /// `RECOVERY.md` needs more for that.
    Coordination::Requests checkNoRecovery(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & other) const;

    /// Removes each fence below the one of the drop whose operation can add a part. After that, only merges can change the parts
    /// below it. The operations notice it and take a new block number.
    void removeEarlierFences(const Commit & drop, const PartitionView & view, const std::function<void()> & check_cancelled = {}) const;

    /// The fence of a commit without a block number.
    std::unique_ptr<Commit> createAttempt(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const SharedMergeTree::AttemptID & fence,
        const String & type) const;

private:
    struct TableState
    {
        SharedMergeTree::TableMarker identity;
        SharedMergeTree::RegistryEntry location;
        String marker_data;
        String registry_data;
        Int64 marker_czxid;
        Int32 format_version;
        bool has_recovery;
        Coordination::RequestPtr checkMarker(const String & path) const;
    };

    static void sendCreation(zkutil::ZooKeeper & keeper, const Coordination::Requests & ops, Creation & creation);
    /// The marker is the node that proves that nobody adds anything below `table_path` any more. Releases all references of the records, or
    /// only those to the objects of one table.
    static void removeTree(
        zkutil::ZooKeeper & keeper, const String & table_path, const String & root, const String & incarnation, const String & marker_name,
        Int64 marker_czxid, Int32 format_version, const std::optional<String> & only_references_to, const std::function<void()> & check_cancelled);

    static OpenResult tryOpenOnce(
        zkutil::ZooKeeper & keeper, const String & table_path, const String & configured_root, const String & replica);
    static TableState readTableAt(
        zkutil::ZooKeeper & keeper, const String & path, const String & root, const String & incarnation,
        bool dropping, const String & replica, OpenResult * result);
    TableState readTable(zkutil::ZooKeeper & keeper, bool dropping = false) const;
    /// Part of every multi that commits, removes a record or prepares that. Not of `DROP TABLE`, and not of a join, although that can append an
    /// `empty` entry.
    void checkNotReplaced(Coordination::Requests & ops) const;
    /// The node that names the parts of the garbage.
    String recordPath(const Garbage & garbage) const;
    void checkCreation(const Creation & creation) const;
    /// The beginning of the multi that takes the path, for `CREATE` and for a recovery.
    Coordination::Requests preparePath(zkutil::ZooKeeper & keeper, const Creation & creation) const;
    String recoveringPath() const;

    struct LeaveResult
    {
        RemoveResult status;
        bool dropping = false;
        /// See `DropResult::NotCompared`.
        bool is_not_compared = false;
    };

    LeaveResult leave(
        zkutil::ZooKeeper & keeper, const String & replica, const String & expected_epoch,
        const SharedMergeTree::LogEntry & close, const SharedMergeTree::Replica * owner, const JoinedEpoch * author,
        DropAuthor drop_author = DropAuthor::FreshEpoch, std::optional<Observation> observation = {},
        const std::optional<String> & local_data_directory = {}, const std::optional<String> & must_not_exist = {},
        bool is_compared = false) const;

    std::unique_ptr<Commit> allocateNewParts(
        std::shared_ptr<ZooKeeperWithFaultInjection> client, const JoinedEpoch & joined, const SharedMergeTree::AttemptID & fence,
        const String & partition, const PartitionView * view, Strings new_partitions, const String & type) const;
    Int64 partitionBase(
        ZooKeeperWithFaultInjection & client, zkutil::ZooKeeper & session, const JoinedEpoch & joined, const String & partition) const;
    /// Of partitions that exist. The session has to have seen the epoch, see `partitionBase`.
    VectorWithMemoryTracking<Int64> readBases(zkutil::ZooKeeper & session, const Strings & partitions) const;
    void warnIfBlockIsHigh(Int64 block, const String & partition) const;
    /// Creates the fence of `commit` in `attempts`, and a block number in each partition. Returns nothing if a version in `checks`
    /// is another one. The first of them has to be the one of the epoch.
    std::optional<std::map<String, Int64>> allocateNumbers(
        Commit & commit, const Coordination::Requests & checks, const Strings & partitions, CommittingBlock::Op op,
        const SharedMergeTree::AttemptID & fence, const String & type) const;

    mutable std::mutex bases_mutex;
    mutable UnorderedMapWithMemoryTracking<String, Int64> bases;
    SharedMergeTree::TableMarker marker;
    SharedMergeTree::RegistryEntry registry;
    bool has_recovery;
};

struct SharedMergeTreeKeeper::OpenResult
{
    OpenState state;
    std::unique_ptr<SharedMergeTreeKeeper> table;
    /// A damaged result always carries the cause. Surface it before attempting any write.
    std::exception_ptr error;
    std::optional<SharedMergeTree::Replica> member;
    bool member_open = false;
    bool member_active = false;
    /// Present only for an open epoch.
    std::optional<Observation> observation;
    std::optional<String> member_data_directory;
    UInt64 member_session_timeout_ms = 0;
    Int64 member_epoch_czxid = 0;
    String metadata;
    String columns;
    Int32 metadata_version = 0;
    Int64 marker_czxid = 0;
    SharedMergeTree::Recovery recovery;
    Int32 recovery_version = 0;
};

}
