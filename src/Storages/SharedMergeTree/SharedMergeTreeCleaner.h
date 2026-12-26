#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/ActionBlocker.h>
#include <Common/Stopwatch.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <atomic>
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

/** Removes what a table does not need any more. For now, these are only old deduplication tokens, and no object is deleted.
  *
  * Each insert creates tokens, so without this they would grow with the number of inserts. Every replica learns the new ones from
  * the log. It reads the others from Keeper once in each epoch, and only if there is a new one.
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

    /// For each entry that is applied. Its multi has created these tokens, so they have its `czxid` and `ctime`.
    void addTokens(const SharedMergeTreeKeeper::TokenHashes & hashes, Int64 czxid, Int64 ctime) noexcept;
    /// For a new epoch: this replica may not have seen each entry of the log.
    void forgetTokens();

private:
    using Joined = SharedMergeTreeSession::Joined;
    using Lease = SharedMergeTreeKeeper::Lease;
    using TokenNodes = SharedMergeTreeKeeper::TokenNodes;

    void run();
    void scheduleNextRun();
    /// Returns false if old tokens can be left.
    bool removeOldTokens(const Joined & current);
    /// Asks Keeper which of these nodes are still there. Usually another replica has already removed them.
    TokenNodes findExisting(const Joined & current, TokenNodes nodes);
    std::optional<Lease> takeLease(const Joined & current);
    bool isStopped() const { return stopped || cleanup_blocker.isCancelled(); }
    void checkStopped() const;

    StorageSharedMergeTree & storage;
    const LoggerPtr log;

    std::mutex mutex;
    SharedMergeTreeKnownTokens tokens;
    /// Whether `tokens` has all tokens up to the last entry that was applied.
    bool is_complete = false;
    /// Changes when the tokens are forgotten.
    UInt64 generation = 0;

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
