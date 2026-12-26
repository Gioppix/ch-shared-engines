#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/ActionBlocker.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <atomic>
#include <functional>
#include <mutex>


namespace DB
{

class StorageSharedMergeTree;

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
  *
  * A part can go when every open epoch has passed the entry that removed it, and no query uses it any more. So a replica that is dead
  * or cut off from Keeper holds back all of that until `SYSTEM DROP REPLICA` closes its epoch.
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
    /// For `SYSTEM START CLEANUP`: a round runs at once, and not only after `cleanup_delay_period`.
    void wakeup();

    /// For each entry that is applied. Its multi has created the tokens, so they have its `czxid` and `ctime`.
    void onEntry(const SharedMergeTree::LogEntry & entry, Int64 czxid, Int64 ctime) noexcept;
    /// For a new epoch: this replica may not have seen each entry of the log.
    void onNewEpoch();

    /// How long ago this replica saw that a round is due, or nothing if none is. For metrics.
    std::optional<UInt64> getSecondsSinceDue() const;

private:
    using Joined = SharedMergeTreeSession::Joined;
    using Lease = SharedMergeTreeKeeper::Lease;
    using TokenNodes = SharedMergeTreeKeeper::TokenNodes;
    using Garbage = SharedMergeTreeKeeper::Garbage;
    using RemovedParts = VectorWithMemoryTracking<SharedMergeTree::RemovedPart>;

    void run();
    void scheduleNextRun();

    /// Returns false if something is left, also if it only has to wait.
    bool removeGarbage(const Joined & current);
    enum class Outcome
    {
        Done,
        /// The object storage has refused something. The others can go on.
        Failed,
        /// The lease was lost, or Keeper is short of memory.
        Stop,
    };
    Outcome removeGarbage(const Joined & current, const Lease & lease, const Garbage & garbage);
    Outcome deleteObjects(const Joined & current, const Lease & lease, const RemovedParts & parts);
    /// So that the last entry can go, too.
    void appendEmptyEntry(const Joined & current, Int64 newest_entry);

    /// Returns false if old tokens can be left.
    bool removeOldTokens(const Joined & current);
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

    StorageSharedMergeTree & storage;
    const LoggerPtr log;

    mutable std::mutex mutex;
    SharedMergeTreeKnownTokens tokens;
    /// Whether `tokens` has all tokens up to the last entry that was applied.
    bool is_complete = false;
    /// By `wakeup`. Then the tokens are also read if there is no new one.
    bool is_round_requested = false;
    /// Runs since something was committed that no round has finished yet.
    std::optional<Stopwatch> due;
    /// Counts what makes a round due.
    UInt64 due_events = 0;
    /// Changes when the tokens are forgotten.
    UInt64 generation = 0;
    /// Whether there can be a void range that `range_tokens` does not know.
    bool must_check_ranges = true;
    /// While each of them exists, no void range can go. So the tokens do not have to be read again.
    TokenNodes range_tokens;

    /// Of the round that runs just now, for `T/last_cleaning`. The first error is kept.
    bool had_lease = false;
    String round_error;

    /// The lease of another replica, as long as it is the same one. Used only by the task.
    struct ObservedLease
    {
        Int64 czxid;
        Int64 session_id;
        Stopwatch watch{};
    };
    std::optional<ObservedLease> observed_lease;

    std::atomic<bool> stopped = true;
    ActionBlocker cleanup_blocker;
    BackgroundSchedulePoolTaskHolder task;
};

}
