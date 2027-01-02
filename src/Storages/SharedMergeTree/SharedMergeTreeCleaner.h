#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Common/ActionBlocker.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>


namespace DB
{

class StorageSharedMergeTree;
struct RelativePathWithMetadata;

/// The deduplication tokens that a replica knows, with the nodes that it has seen.
class SharedMergeTreeKnownTokens
{
public:
    using TokenNode = SharedMergeTreeKeeper::TokenNode;
    using TokenNodes = SharedMergeTreeKeeper::TokenNodes;

    void add(const TokenNode & node);
    /// Keeps a newer node under the same hash.
    void remove(const TokenNode & node);
    void clear() { nodes.clear(); }
    bool empty() const { return nodes.empty(); }
    bool contains(const String & hash) const { return nodes.contains(hash); }
    /// The token that has replaced this one, or null.
    const TokenNode * findNewer(const TokenNode & node) const;

    /// In the order of creation: all except for the last `window` ones, and all that are more than `window_seconds` older than the
    /// last one. The time is the one of Keeper, so an idle table keeps its tokens.
    TokenNodes getOld(UInt64 window, UInt64 window_seconds) const;

private:
    UnorderedMapWithMemoryTracking<String, TokenNode> nodes;
};

/** Removes what a table does not need any more:
  * - Parts that were merged or dropped: their objects, and the entries of the log that name them.
  * - Old deduplication tokens. Every replica learns the new ones from the log. It reads the others from Keeper once in each epoch, as
  *   soon as there is a new one or `SYSTEM START CLEANUP` asks for it.
  * - Void ranges of blocks that no token has any more.
  * - Patch parts of lightweight updates that all parts have applied. They leave the table, and then they go like merged parts.
  * - Objects that belong to no part: of a server that was killed during an insert, or of an upload that arrived after its attempt was
  *   given up. Such a sweep lists all objects of the table once in `shared_merge_tree_sweep_period`.
  *
  * A part can go when every open epoch has passed the entry that removed it, no query uses it any more, and the entry is older than
  * `old_parts_lifetime`, or `shared_merge_tree_dropped_parts_lifetime` for `DROP PARTITION` and the like. The last one is only a
  * delay, so that somebody can switch off the deletion with the server setting `shared_merge_tree_delete_objects` and restore what
  * was dropped by mistake. So a replica that is dead or cut off from Keeper holds back all of that until `SYSTEM DROP REPLICA` closes
  * its epoch.
  *
  * A round needs many requests to Keeper, so it runs only when it is worth it: when enough entries can go, or one of them could have gone
  * for some time already. Usually the replica knows from the entries that it has applied that nothing can go yet. Otherwise it asks Keeper
  * once whether the other replicas have passed them. All of this only decides not to look closer, never what may go.
  */
class SharedMergeTreeCleaner
{
public:
    SharedMergeTreeCleaner(StorageSharedMergeTree & storage_, const StorageID & table_id, const ContextPtr & context);
    ~SharedMergeTreeCleaner();

    /// Nothing runs in the background before `start` and after `stop`.
    void start();
    void stop();

    /// For `SYSTEM STOP CLEANUP`. A round that runs already ends before its next batch.
    ActionLock getCleanupLock() { return cleanup_blocker.cancel(); }
    /// For `SYSTEM START CLEANUP`: a round runs at once, and not only after `cleanup_delay_period`, and so does a sweep.
    void wakeup();

    /// For each entry that is applied. Its multi has created the tokens, so they have its `czxid` and `ctime`.
    void onEntry(Int64 number, const SharedMergeTree::LogEntry & entry, Int64 czxid, Int64 ctime) noexcept;
    /// For a new epoch: this replica may not have seen each entry of the log.
    void onNewEpoch();

    /// How long ago this replica saw that a round is due, or nothing if none is. For metrics.
    std::optional<UInt64> getSecondsSinceDue() const;
    /// Only the ones that this replica has deleted, for merged and dropped parts and in sweeps.
    UInt64 getObjectsDeletedInLastHour() const;

private:
    using Joined = SharedMergeTreeSession::Joined;
    using JoinedPtr = SharedMergeTreeSession::JoinedPtr;
    using Lease = SharedMergeTreeKeeper::Lease;
    using TokenNodes = SharedMergeTreeKeeper::TokenNodes;
    using Garbage = SharedMergeTreeKeeper::Garbage;

    struct HeldLease
    {
        Lease lease;
        Stopwatch watch{};
    };

    void run();
    /// In one period, unless a run is scheduled already. One that is far away is brought forward, see `NextRun`. `is_urgent`: many entries
    /// wait, or the epoch is new.
    void scheduleNextRun(bool is_urgent);
    enum class NextRun : UInt8;
    void scheduleRun(UInt64 next_ms, NextRun kind);
    UInt64 getPeriodMs() const;
    /// So that the replicas of a table do not all begin at the same time.
    UInt64 getRandomDelayMs() const;
    /// How long an entry that can go waits at most until a round is worth it.
    UInt64 getMaxWaitMs() const;
    static double getRandomWaitPeriods();
    /// Somebody has asked for the round now, so it does not wait for the period, which can be much longer. Also if an entry of the log has
    /// arrived meanwhile, maybe the one of the last round, and has scheduled the next run after the period.
    void scheduleRequestedRun(UInt64 next_ms);
    /// Runs again when the first of the entries that are too young is old enough, or when the next sweep is due.
    void scheduleDistantRun();

    /// Returns false if a round could do nothing useful now. Then the next look is already scheduled.
    bool isRoundNeeded(const Joined & current);
    struct Estimate
    {
        bool is_worth_a_round = false;
        /// An entry could have gone for so long that a round would be worth it, but maybe a replica still needs it.
        bool is_late = false;
        /// Nothing could go, except for entries that are too young.
        bool is_finished = true;
        /// Until the first entry is late.
        std::optional<UInt64> wait_ms;
    };
    /// What could go by the entries that this replica knows. Without `look`, as if no other replica needed any of them.
    Estimate estimateWork(const SharedMergeTreeKeeper::CleaningLook * look) const;
    /// With the mutex.
    void setKeeperTime(Int64 time_ms);
    void forgetEntries(const VectorWithMemoryTracking<Int64> & numbers);

    /// So that a replica that never comes back does not hold back the cleaning for ever. Returns false while there is one.
    bool closeLostEpochs(const Joined & current);
    void compactClosedEpochs(const Joined & current);
    /// Returns false if something is left, also if it only has to wait.
    /// `has_seen_all`: this round has read everything that nobody needs any more.
    bool removeGarbage(const Joined & current, bool & has_seen_all);
    enum class Outcome
    {
        Done,
        /// The object storage has refused something. The others can go on.
        Failed,
        /// The lease was lost, Keeper is short of memory, or the deletion of objects was switched off.
        Stop,
    };
    /// Records that go together, because each request takes long and can be for many of them.
    using Batch = std::span<const Garbage>;
    /// The first ones of `garbage`. At least one, however large it is.
    Batch takeBatch(Batch garbage, bool goes_alone) const;
    struct RemovedRecords
    {
        VectorWithMemoryTracking<Int64> entries;
        /// Also the `retired` ones.
        size_t count = 0;
        size_t parts = 0;
    };
    /// `removed` is also set after `Failed`: the others are finished.
    Outcome removeBatch(const Joined & current, HeldLease & held, Batch batch, RemovedRecords & removed);
    /// Afterwards the plan has only the records without any object left.
    Outcome deleteObjects(const Joined & current, HeldLease & held, SharedMergeTreeKeeper::CleaningPlan & plan);
    /// Not more objects than one request can delete. Afterwards the list has only the ones that the object storage has not confirmed.
    Outcome deleteStep(const Joined & current, HeldLease & held, StoredObjects & step);
    /// Whether the lease is still the own one. Replaces it when it gets old, so that no other replica takes it away and begins the
    /// same entry again.
    bool keepLease(const Joined & current, HeldLease & held);
    /// Why no garbage with parts may go now, or nothing.
    std::string_view findObstacle() const;
    /// Whether it is proven that Keeper has not started with an older copy of its data, see `SharedMergeTreeMarks`. Otherwise nothing is deleted
    /// in this round. It costs a few requests in some minutes for all tables together, so only when there is something to delete.
    bool checkMarks(const Joined & current);
    /// The next mark will show it.
    bool isWaitingForMark() const { return marks_obstacle && marks_obstacle->ends_by_itself; }
    void countDeletedObjects(UInt64 count);
    /// So that the last entry can go, too.
    void appendEmptyEntry(const Joined & current, Int64 newest_entry);

    /// In `SharedMergeTreeCleanerSweep.cpp`. The sweep goes on over several rounds, so that a large table does not hold back the others.
    struct Sweep;
    /// Returns false if it goes on in the next round.
    bool sweep(const JoinedPtr & joined);
    /// Returns nothing if no sweep is due, or if another replica has the lease.
    std::shared_ptr<Sweep> beginSweep(const JoinedPtr & joined);
    /// Returns false when the time of this round is over.
    bool listCandidates(const Joined & current, Sweep & sweep, const Stopwatch & watch);
    /// Which of them no record names, and never will. Nothing if Keeper has lost writes. `were_orphans`: this was already proven once.
    std::optional<SharedMergeTreeKeeper::UIDs> findOrphans(
        const JoinedPtr & joined, const SharedMergeTreeKeeper::UIDs & candidates, bool were_orphans);
    /// All objects of the uid. None if one of them is too young.
    static StoredObjects listOldObjects(const Joined & current, const Sweep & sweep, const String & uid);
    static bool isOldObject(const Sweep & sweep, const RelativePathWithMetadata & object);
    /// Nothing for a name that no object of this table can have.
    static std::optional<String> tryGetUID(const Joined & current, const Sweep & sweep, const String & path);
    Outcome deleteOrphans(const JoinedPtr & joined, HeldLease & held, Sweep & sweep);
    /// `started` by the clock of Keeper in seconds.
    void finishSweep(Int64 started, String error);
    /// In seconds, 0 if there are no sweeps.
    Int64 getSweepPeriod() const;
    /// Nothing if there are no sweeps.
    std::optional<UInt64> getSweepDelayMs() const;
    void delaySweep(Int64 seconds);
    void delaySweepAfterError();
    /// The next sweep begins at once.
    void acceptSweepRequest();
    /// The next try of a sweep that somebody has asked for, if that is before the next round. Returns false if there is none.
    bool scheduleRequestedSweep();

    /// Returns false if old tokens can be left.
    bool removeOldTokens(const Joined & current);
    /// Asks only this replica, not Keeper.
    bool hasUnusedPatches() const;
    /// Returns false if a patch part can be left that no part needs.
    bool removeUnusedPatches(const Joined & current);
    /// Returns false if a range can be left that no token needs.
    bool removeVoidRanges(const Joined & current);
    /// Asks Keeper which of these nodes are still there. Usually another replica has already removed them.
    TokenNodes findExisting(const Joined & current, TokenNodes nodes);
    std::optional<Lease> takeLease(const Joined & current);
    void rememberError(String message);
    void writeLastCleaning(const Joined & current) noexcept;
    /// With the mutex.
    void setDue();
    void giveUpLease(const Joined & current, const Lease & lease) noexcept;
    /// For writes that grow. Returns false without a call if Keeper is short of memory. `send` returns whether it has written.
    static bool tryWrite(const Joined & current, const std::function<bool()> & send);
    bool isStopped() const { return stopped || cleanup_blocker.isCancelled(); }
    void checkStopped() const;

    struct Pace
    {
        /// The limit of S3 for one request.
        size_t objects_in_one_step = 1000;
        /// The deletion of the objects of one entry can take longer than `max_lease_ms`, so the lease is replaced in between.
        UInt64 renew_lease_ms = 60 * 1000;
        /// A holder that keeps the same lease for that long hangs.
        UInt64 max_lease_ms = 3 * 60 * 1000;
        UInt64 pause_ms = 0;
        bool has_one_record_in_batch = false;
    };
    static Pace getPace();

    /// So that a time in milliseconds cannot overflow.
    static constexpr Int64 max_lifetime_seconds = 100LL * 365 * 24 * 3600;

    StorageSharedMergeTree & storage;
    const LoggerPtr log;

    mutable std::mutex mutex;
    SharedMergeTreeKnownTokens tokens;
    /// Whether `tokens` has all tokens up to the last entry that was applied.
    bool is_complete = false;
    /// By `wakeup`. Then the tokens are also read if there is no new one.
    bool is_round_requested = false;
    bool is_sweep_requested = false;
    /// Runs since the last round of this replica without an error, if something has to go since then.
    std::optional<Stopwatch> due;
    /// Counts what makes a round due.
    UInt64 due_events = 0;
    /// Changes when the tokens are forgotten.
    UInt64 generation = 0;
    /// Whether there can be a void range that `range_tokens` does not know.
    bool must_check_ranges = true;
    /// In the time of Keeper, the first entry that brought such a range. All other reasons for `must_check_ranges` leave the old value, they need
    /// a round anyway.
    Int64 unchecked_ranges_time = 0;
    /// While each of them exists, no void range can go. So the tokens do not have to be read again.
    TokenNodes range_tokens;
    /// Whether a replica was lost, which can have released the last reference of a part without deleting it.
    bool must_check_references = false;
    /// By `wakeup`, or because something about an entry could not be remembered.
    bool is_full_round_requested = false;

    /// The entries of the log that were still there when this replica looked last, and the ones that it has applied since.
    struct WaitingEntry
    {
        SharedMergeTreeKeeper::Holding::Entry age{};
        bool has_removed_parts = false;
        /// It is older than the epoch, and no round could read it yet, so nothing of the above is known.
        bool is_unread = false;
    };
    MapWithMemoryTracking<Int64, WaitingEntry> waiting;
    /// A lower bound of the clock of Keeper, and the time since then.
    Int64 keeper_time_ms = 0;
    Stopwatch keeper_time_watch;

    /// Of the round that runs just now, for `T/last_cleaning`. The first error is kept.
    bool had_lease = false;
    String round_error;
    /// The answer of `checkMarks` in this round, if nothing may be deleted.
    std::optional<SharedMergeTreeSession::RecoveryProblem> marks_obstacle;

    /// Only for `task`.
    SharedMergeTreeKeeper::Holding holding;
    /// Since `holding.referenced` was empty.
    Stopwatch referenced_watch;

    /// The objects that this replica has deleted in each minute.
    struct DeletedObjects
    {
        UInt64 minute;
        UInt64 count;
    };
    DequeWithMemoryTracking<DeletedObjects> deleted_objects;
    Stopwatch deletion_watch;

    /// Taken after `mutex`.
    std::mutex schedule_mutex;
    /// What brings the scheduled run forward to one period from now. Only once, otherwise each further entry would push it back again.
    enum class NextRun : UInt8
    {
        /// Nothing, it comes soon.
        Soon,
        /// Many entries or a new epoch. The last look at Keeper was in vain, and a few entries more do not change that.
        AfterLookInVain,
        /// Any entry. Until then, nothing has to go.
        Distant,
    };
    NextRun next_run = NextRun::Soon;

    /// The lease of another replica, as long as it is the same one. Used only by the task.
    struct ObservedLease
    {
        Int64 czxid;
        Int64 session_id;
        Stopwatch watch{};
    };
    std::optional<ObservedLease> observed_lease;

    /// The epochs whose replicas have no session, since the first of the reads that showed them like that. Used only by the task.
    struct ObservedEpoch
    {
        SharedMergeTreeKeeper::InactiveEpoch epoch;
        Int64 session_id;
        UInt64 wait_ms;
        Stopwatch watch{};
    };
    MapWithMemoryTracking<String, ObservedEpoch> observed_epochs;
    bool has_reported_full_list = false;

    /// All used only by the task. The epoch of the last round, and what was seen in it.
    String last_epoch;
    /// Read before the last round, so whatever has changed since then is different in the next one.
    std::optional<SharedMergeTreeKeeper::CleaningLook> last_look;
    Stopwatch round_watch;
    /// Another one after each round.
    double wait_periods = getRandomWaitPeriods();
    /// It had an error or no lease, or it ended early, so something can be left that a look at Keeper does not show.
    bool must_repeat_round = false;
    /// Nothing was left after it, except for entries that are too young.
    bool was_round_finished = false;
    bool has_removed_something = false;
    /// The time until the next look at Keeper. It grows as long as nothing can be removed.
    UInt64 look_delay_ms = 0;
    std::shared_ptr<Sweep> current_sweep;
    /// The next sweep, or the next part of this one, begins that long after `sweep_watch` was started.
    UInt64 sweep_wait_ms = 0;
    Stopwatch sweep_watch;
    /// Until a sweep has ended that began after the request. An error, a new epoch, or an obstacle does not end it.
    bool is_sweep_requested_now = false;
    /// The request came while `current_sweep` was running.
    bool must_sweep_again = false;
    /// How long a sweep that somebody has asked for waits after the next error.
    Int64 next_retry_seconds = 0;
    bool has_sweep_failed = false;
    /// Then nothing of the table may be deleted any more.
    bool has_lost_writes = false;
    std::optional<SharedMergeTreeKeeper::Sweep> round_sweep;

    std::atomic<bool> stopped = true;
    ActionBlocker cleanup_blocker;
    BackgroundSchedulePoolTaskHolder task;
};

}
