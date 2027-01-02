#pragma once

#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadStatus.h>
#include <Common/Stopwatch.h>

#include <atomic>
#include <functional>
#include <mutex>


namespace DB
{

class SharedMergeTreeRecoveryObjects;
class StorageSharedMergeTree;

/** Everything that a table with the feature `Format::recovery` does while it is in use, see `RECOVERY.md`:
  * - It writes the entries of the log into the object storage as deltas, in each period, and at once if a statement waits for them.
  * - From time to time it folds them into a new state, a base, and deletes what is older. Otherwise a recovery would take longer and longer.
  * - It looks whether somebody has begun to recover the table in another Keeper. Then nothing may be committed or deleted here any more.
  * - In each new session it compares the log with the deltas. So a Keeper that has lost entries is noticed, even if no process
  *   remembers anything.
  *
  * For other tables, all functions return at once.
  */
class SharedMergeTreeRecovery
{
public:
    using Joined = SharedMergeTreeSession::Joined;
    using Problem = SharedMergeTreeSession::RecoveryProblem;
    using ComparisonStart = SharedMergeTreeSession::ComparisonStart;

    SharedMergeTreeRecovery(StorageSharedMergeTree & storage_, const StorageID & table_id, const ContextPtr & context);
    ~SharedMergeTreeRecovery();

    /// If Keeper loses entries, the objects of the last inserts belong to no part until somebody recovers the table. So no sweep may take
    /// younger ones. `CREATE` and `MODIFY SETTING` refuse a shorter lifetime, but a table that is loaded can still have one.
    static constexpr Int64 min_orphans_lifetime_seconds = 24 * 60 * 60;

    void start();
    void stop();

    /// Before anything is committed in a new session. Returns why nothing may be committed, if that is so. With `start`, the caller also has to call
    /// `writeIndexEntry` before that.
    std::optional<Problem> check(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid, const ComparisonStart * start);
    /// If Keeper has lost the table, the object storage can still tell which tables had this path.
    void writeIndexEntry(const String & table_path, const String & incarnation);
    /// The entry 0 creates the table, or says that it was recovered, and the entry 1 is the first join. Then there is no other replica yet that could
    /// drop the table, so nothing is lost with these two, and nobody waits for them.
    static constexpr Int64 first_join_entry = 1;
    /// Something was found in the current session that `check` has to look at.
    bool hasProblem() const { return has_problem; }
    /// Of the table that was checked last.
    bool isOn() const { return generation != 0; }
    /// Before that, nobody knows whether the table has recovery.
    bool wasChecked() const { return was_checked; }
    /// For how many seconds the table cannot be recovered completely: the object storage lacks an entry of the log, or an object is damaged. `run`
    /// finds that out, so it can be some seconds old.
    UInt64 getDelaySeconds() const;
    /// Since when this server knows that an object is damaged which a recovery would need. 0 if there is none.
    UInt64 getDamagedSeconds() const;
    /// The same for an entry that was committed at this moment, by the clock of Keeper.
    static UInt64 getSecondsSince(Int64 time_ms);
    /// Which entry of the log Keeper has lost, as long as the object storage would need it next. Otherwise empty.
    String getLostEntry() const;

    /// Before each commit. A recovery waits for ten periods before it looks for the last inserts, so nobody commits for longer than that
    /// without a look. Usually it is not longer ago, and then this costs nothing.
    void lookBeforeCommit();
    /// After the last read that decides which objects can go, and before they are deleted.
    void lookBeforeDeletion(const Joined & current);
    /// After an object of a part was not found, although the epoch that protects it is open. Returns why somebody outside of this Keeper could
    /// delete it. Nothing means that nobody was allowed to: a recovery closes the generation before anybody there deletes. Throws if that is
    /// not known, for example because the object storage does not answer for some seconds.
    std::optional<String> findForeignDeletion(const Joined & current, const std::function<void()> & check_cancelled);
    /// After the list of the objects that belong to nobody, and before they are deleted. A delta can arrive after `check`, from a server that has
    /// read the log before Keeper has started with an older copy of its data. It names parts that this Keeper does not know. But objects that
    /// are at least one day old belong to a commit whose delta has arrived by now.
    void compareBeforeSweep(const Joined & current);

    /// Returns when the object storage has this entry, so that a recovery does not undo it. The entry is committed, so nothing that this
    /// throws may make the caller do the same again. If the table cannot go on, or if Keeper has lost an entry before this one, this is
    /// `UNKNOWN_STATUS_OF_TRANSACTION`.
    void waitForEntry(Int64 entry, const std::function<void()> & check_cancelled);

    /// After the last replica has left the table, and before anything else is removed from Keeper. Writes the rest of the log, and then that
    /// the table was dropped, so nobody can recover it any more by itself. Returns why the nodes and objects of the table have to stay, if that
    /// is so: somebody has recovered it before, and then they belong to the new one, too, or Keeper has started with an older copy of its data.
    /// This can be called again, also at the same time.
    std::optional<String> finishDroppedTable(
        const zkutil::ZooKeeperPtr & keeper, const SharedMergeTreeKeeper & table, Int64 dropping_czxid, const std::function<void()> & check_cancelled) const;
    /// The same for a table with recovery that this server may not have. `objects` are the ones of its incarnation, and the caller has checked
    /// that they are in the object storage of this table. `find_older_keeper` returns the evidence if Keeper has started with an older copy of
    /// its data, and throws if that is not known.
    static std::optional<String> writeEndOfDroppedTable(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 dropping_czxid, const SharedMergeTreeRecoveryObjects & objects,
        const std::function<std::optional<String>()> & find_older_keeper, const std::function<void()> & check_cancelled);

    /// The S3 client repeats a request that fails for up to an hour, and only the group of its thread can tell it to stop. `check` throws if
    /// nobody waits for the request any more.
    static ThreadGroupPtr makeStoppableGroup(const ContextPtr & context, std::function<void()> check);

    /// After Keeper has refused a commit because of `T/replaced`.
    [[noreturn]] void throwReplaced();

    /// Whether another replica writes the next delta, after the one that has given `T/recovery` this version. Otherwise one server would write for
    /// all tables that it has created or changed, as long as it lives. All replicas get the same answer.
    static bool isChangeOfWriter(const String & incarnation, Int32 version);
    /// How long a replica waits after a delta before it writes the next one. Usually the one that has written it comes first, and the others see
    /// that in time. At a change, `hash` decides who comes first, so it has to be another one for each table, replica and change. `is_alone`: nobody
    /// else has written at the last change.
    static UInt64 getWaitMs(UInt64 period_ms, bool is_change, bool is_last_writer, bool is_alone, UInt64 hash);

private:
    /// A table that is the same in Keeper and in the object storage.
    struct Compared
    {
        UInt64 generation = 0;
        Int64 position = 0;
        /// Of `T/recovery`.
        Int32 version = 0;
        /// The newest state, and how many deltas follow it.
        Int64 base_position = 0;
        size_t deltas_after_base = 0;
        /// When the end of the generation was read.
        UInt64 look_ns = 0;
        /// The last object that Keeper knows. The table can be used, but not recovered.
        std::optional<SharedMergeTree::DamagedRecoveryObject> damaged;
    };

    /// Sets neither `compared` nor a problem if the recovery is not on.
    std::optional<Problem> compare(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid, std::optional<Compared> & compared,
        const ComparisonStart * start = nullptr) const;
    void run();
    /// What can take long, apart from `run`: meanwhile the log has to be written, and somebody has to look for the end of the generation.
    void runForBase();
    UInt64 getPeriodMs() const;
    /// Each delta raises the version of `T/recovery` by one, whoever has written it.
    void countDeltas(Int32 version);

    /// With `write_mutex`. Writes the next entries of the log up to `last_entry`, or as many as fit into one delta, and moves the position.
    /// Returns false if there are none. If another replica was faster, its delta counts. With `seen`, only if `T/recovery` still has this
    /// version, otherwise it returns false. `seen` gets the present one.
    bool writeDelta(const Joined & current, Int64 last_entry, std::optional<Int32> * seen = nullptr);
    /// After `writeDelta` has written nothing, although `last_entry` was committed. Throws `LostLogEntryException` if Keeper has lost the entry that
    /// comes next. `readRecoveryLog` finds that only if a later entry is in the same request.
    void checkHasNextEntry(const Joined & current, Int64 last_entry) const;
    /// For `getLostEntry`. Returns the message with what follows from it.
    String rememberLostEntry(const LostLogEntryException & e);
    /// The position of a table only goes up. That of another incarnation at the same path means nothing here.
    void advancePosition(const String & incarnation, Int64 new_position);
    /// The last entry of a replica that has joined, if the object storage lacks it. Its statement did not wait for that until the end. If more
    /// than one delta is missing, the newest entry, because nobody looks whether it has one.
    std::optional<Int64> findMissingJoin(const Joined & current) const;
    /// Whether this replica has to write a new state, as far as it knows.
    bool isBaseDue() const;
    /// Whether recovery would have to read many deltas. Whoever has written the newest state writes the next one, and the others only if twice as
    /// much is due. That only saves work: if two write at once, it does no harm.
    bool isEnoughForBase(Int64 beginning, Int64 end, size_t deltas) const;
    /// Replaces all deltas by a new state, and deletes what is older than the state before.
    void writeBase(const Joined & current);
    /// Remembers it, and since when, until `lookAtDamagedObject` finds that it was repaired or replaced.
    void setDamagedObject(const String & name);
    void lookAtDamagedObject(const Joined & current);
    /// Throws if the generation was closed.
    void look(const Joined & current);
    /// Throws if the table was dropped or recovered. Then only an older copy of Keeper still has it.
    void lookForEnd(const Joined & current);
    [[noreturn]] void throwLostEntries(const String & evidence);

    StorageSharedMergeTree & storage;
    const LoggerPtr log;

    /// Of the table that was checked last. The generation is 0 before that, and for a table without recovery.
    std::atomic<UInt64> generation = 0;
    std::atomic<bool> was_checked = false;
    /// The object storage has all entries up to this one, and Keeper knows that.
    std::atomic<Int64> position = -1;
    /// Of the table that was checked last, together with its position.
    std::mutex checked_mutex;
    String checked_incarnation;
    /// The first entry that the object storage lacks, and when it was committed. After a start this is the time of Keeper, and later the one
    /// at which `run` has seen it, so up to a third of the period later.
    std::atomic<Int64> missing_entry = 0;
    std::atomic<Int64> missing_since_ms = 0;
    /// An object of the chain that is damaged, with `checked_mutex`, and when it was found. Until it is repaired, no new state can be written.
    String damaged_object;
    std::atomic<Int64> damaged_since_ms = 0;
    /// Only for `runForBase`.
    std::optional<Stopwatch> since_look_at_damaged_object;
    mutable std::mutex lost_entry_mutex;
    /// The position from which nothing could be written any more. With another one, the message does not count.
    Int64 lost_entry_after = -1;
    String lost_entry_message;
    /// The start of the last look that has found nothing, by the monotonic clock.
    std::atomic<UInt64> last_look_ns = 0;
    /// The same for `end`, which can arrive after the comparison.
    std::atomic<UInt64> last_look_for_end_ns = 0;
    std::atomic<bool> has_problem = false;

    /// One delta of this process at a time. A statement that waits here often finds its entry in the delta of another one.
    std::timed_mutex write_mutex;

    /// Only for `run`: which version of `T/recovery` was seen last, in which epoch, and since when.
    std::optional<Int32> seen_version;
    String seen_epoch;
    Stopwatch since_seen;
    /// Only for `run`, see `getWaitMs`.
    bool is_alone = false;
    /// `run` has to call `findMissingJoin`: the session is new, or a statement has given up.
    std::atomic<bool> may_lack_join = false;
    /// `runForBase` has to write a new state if one is due.
    std::atomic<bool> wants_base = false;
    /// Only for `runForBase`: the time since the last attempt to write a base has failed. It is not repeated at once, because it reads all deltas.
    std::optional<Stopwatch> since_base_failed;

    /// The position of the newest state in the object storage, and how many deltas follow it. Another replica can have written a newer
    /// one since. Whoever wants to write a base finds that out.
    std::atomic<Int64> base_position = 0;
    std::atomic<size_t> deltas_after_base = 0;
    /// The version of `T/recovery` up to which they are counted.
    std::atomic<Int32> counted_version = 0;
    /// The position of the last state that this replica has written. After a failure or a restart it is as all others.
    std::atomic<Int64> last_own_base = -1;
    /// Of the table that this process has written to the index by path.
    String indexed_incarnation;
    /// Where the last delta ends that this replica has written.
    std::atomic<Int64> last_written = -1;

    std::atomic<bool> stopped = false;
    BackgroundSchedulePoolTaskHolder task;
    BackgroundSchedulePoolTaskHolder base_task;
};

}
