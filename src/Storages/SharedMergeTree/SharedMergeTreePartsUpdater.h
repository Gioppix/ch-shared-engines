#pragma once

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <set>
#include <variant>


namespace DB
{

class StorageSharedMergeTree;

/** Applies the log of a table to its set of parts on this server.
  *
  * Only this class changes the set of parts. Also a part that was written here becomes visible only when its log entry is
  * applied, so each state that a query sees is the state of the table after exactly one entry.
  *
  * Applying an entry needs nothing from object storage: a part from another replica is first known only by its record, and is
  * opened by a pool. Until then it is "unopened". A query that needs it waits, and fails if it cannot be opened. It is never
  * skipped.
  */
class SharedMergeTreePartsUpdater
{
public:
    using Joined = SharedMergeTreeSession::Joined;
    using JoinedPtr = SharedMergeTreeSession::JoinedPtr;
    using CheckCancelled = std::function<void()>;

    struct PartState
    {
        MergeTreePartInfo info;
        std::shared_ptr<const SharedMergeTree::PartRecord> record;
        /// Null while the part is not opened.
        MergeTreeData::DataPartPtr part;
        /// Why the last attempt to open it has failed. It is made again and again.
        std::exception_ptr error;
    };

    /// The structure of the table as it is written in Keeper. The definition on each server is a copy.
    struct Schema
    {
        String metadata;
        String columns;
        Int32 version = 0;
    };

    /// The parts and the mutations of the table after the entry `position`.
    struct Snapshot
    {
        Int64 position = -1;
        /// The last entry that has removed parts or changed the mutations. Whatever is mutated now was mutated after this entry already.
        Int64 last_removal = -1;
        VectorWithMemoryTracking<PartState> parts;
        /// The patch parts, which nobody may take for ordinary ones. With a list of partitions, those for the parts of these partitions.
        VectorWithMemoryTracking<PartState> patches;
        SharedMergeTreeMutationsPtr mutations;

        /// For the few who treat them alike.
        void forEachPart(auto && function) const
        {
            std::ranges::for_each(parts, function);
            std::ranges::for_each(patches, function);
        }
    };

    using Floor = SharedMergeTreeKeeper::Floor;

    struct TrackedPart;
    /// The parts of the table after the entry `position`, for a backup. Each one stays readable after it was merged or dropped until
    /// its pointer is gone: the entry that has removed it is in `in_use` for so long. They need not be open.
    struct HeldParts
    {
        Int64 position = -1;
        VectorWithMemoryTracking<std::shared_ptr<TrackedPart>> parts;
        /// The patch parts of the same partitions. Nothing holds them, a backup only has to know which parts still need them.
        VectorWithMemoryTracking<MergeTreePartInfo> patches;
        SharedMergeTreeMutationsPtr mutations;
        /// How many log entries stay because of parts that somebody holds. Updated with the position of the replica.
        std::shared_ptr<const std::atomic<size_t>> removing_entries;
    };

    /// A commit whose reply was lost. Nothing of it can be deleted until `resolveCommits` has found out what has become of it.
    /// `commit` keeps the floor, so its evidence stays in the log until then.
    struct Unresolved
    {
        using Commit = std::variant<
            std::unique_ptr<SharedMergeTreeKeeper::Insert>, std::unique_ptr<SharedMergeTreeKeeper::Commit>,
            std::unique_ptr<SharedMergeTreeKeeper::Update>>;
        /// Most commits have one, which needs no allocation. All are of the same epoch.
        using Attempts = InlinedVectorWithMemoryTracking<SharedMergeTreePartAttemptPtr, 1>;

        Unresolved() = default;
        Unresolved(Commit commit_, Attempts attempts_);
        Unresolved(Commit commit_, SharedMergeTreePartAttemptPtr attempt);

        const String & epoch() const { return attempts.front()->getJoined().epoch.epoch; }
        /// For messages.
        String describe() const;

        Commit commit;
        Attempts attempts;
    };

    SharedMergeTreePartsUpdater(StorageSharedMergeTree & storage_, const StorageID & table_id, ContextPtr context_);
    ~SharedMergeTreePartsUpdater();

    /// The steps of the membership, called by the session one after the other.
    /// Reads all parts and the log in the new epoch, and returns the number of the last entry that they contain.
    Int64 load(const Joined & joined_);
    /// Replaces the set of parts with the loaded one and follows the log.
    void activate(const JoinedPtr & joined_);
    /// The epoch of the last `activate` goes on in a new session, with the parts as they are. Returns what is wrong if Keeper has
    /// lost something that it had confirmed before, for example because it was restored from an older snapshot.
    std::optional<String> resume(const JoinedPtr & joined_);
    /// For a join with a new epoch, before it. The position has gone with the last epoch, so only the log is compared.
    std::optional<String> findLostEntries(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table) const;
    /// Without a session, queries can go on with the last state. Without an epoch they cannot: others may delete its data.
    void deactivate(bool can_read);
    /// For whoever finds that this epoch was closed. From now on no query is answered from its state, and the session looks
    /// at the epoch at once instead of waiting for its watch. Does nothing if the replica has joined again since.
    void handleClosedEpoch(const Joined & joined_);

    /// Nothing runs in the background before `start` and after `stop`.
    void start();
    void stop();

    /// Everything up to this entry is visible from now on, also if parts of it are still being loaded, see `DelayedInsert`. It need not be
    /// applied yet. For whoever has told a client that the entry exists, and for those who must see all that is applied.
    void show(Int64 entry);

    /// All that is applied. A part of a delayed insert looks as if it were not open.
    Snapshot getSnapshot() const;
    Snapshot getSnapshot(const NameSet & partition_ids) const;

    /// The records of the detached parts at the same position, by their uid. No query reads such a part, so none of them is open.
    using DetachedParts = MapWithMemoryTracking<String, std::shared_ptr<const SharedMergeTree::PartRecord>>;
    DetachedParts getDetachedParts() const;
    /// Nothing if there is none with this uid.
    std::shared_ptr<const SharedMergeTree::PartRecord> tryGetDetachedPart(const String & uid) const;

    /// Applies the log up to the head in the session of `joined_`, and returns the parts of these partitions. Throws if
    /// `joined_` is not the current one any more.
    Snapshot applyToHead(const JoinedPtr & joined_, const NameSet & partition_ids, const CheckCancelled & check_cancelled);
    /// The same for a task of the background schedule pool. If nobody applies the log at the moment, this thread does it itself. Otherwise it
    /// waits for the end of a run that has begun after this call, and throws if that takes too long. Not for queries, because the memory
    /// limit of a query, or its end, could stop it in the middle.
    Snapshot applyToHeadInBackground(const JoinedPtr & joined_, const NameSet & partition_ids);
    /// The same without the parts. Returns false after the timeout.
    bool waitForHead(const JoinedPtr & joined_, const CheckCancelled & check_cancelled, std::optional<UInt64> timeout_ms = {});
    /// Throws if `joined_` is not the current session any more. Otherwise `activate` has not run since it was the current one.
    void checkCurrent(const JoinedPtr & joined_) const;

    /// After something else than an entry of the log has let the position go on.
    void schedule();

    /// After a proven commit, before the client gets the answer: queries that start later wait for this entry.
    /// Returns only when a recovery without Keeper would not undo the change, too. Inserts and merges do not wait for that: a recovery
    /// offers the parts of the inserts, and merges can run again.
    /// This can throw after the commit, for example if the query is cancelled while it waits. So the caller has to note before that its
    /// attempts are committed. Otherwise it would delete the objects of parts that are in the table.
    enum class Durability
    {
        ObjectStorage,
        Keeper,
    };
    void acknowledge(Int64 entry, const String & id, Durability durability = Durability::ObjectStorage);
    void waitForEntry(Int64 entry, const CheckCancelled & check_cancelled);
    /// Returns false after the timeout, or if the replica is readonly.
    bool tryWaitForEntry(Int64 entry, UInt64 timeout_ms);

    /// False before the first join, and if the epoch was closed.
    bool isReadable() const;
    /// Whoever has taken parts must call this before using them. Otherwise the epoch that protects their objects can have been
    /// closed just before: `isAnyPartInUse` sees either the parts that were taken, or this throws.
    void checkReadable() const;
    /// Returns nothing if other replicas do not keep the objects of the part any more, because this one has joined again since.
    std::optional<SharedMergeTreeSession::Protector> tryGetProtector(const IMergeTreeDataPart & part) const;
    /// For a part that belongs to the current state of the table.
    std::optional<SharedMergeTreeSession::Protector> getProtector() const;
    /// After `stop`: whether a query, an insert or a backup of this server still holds a part.
    bool isAnyPartInUse() const;
    /// Before a query takes its snapshot. Throws if this replica has no state that it may show.
    /// With `needs_all_inserts`, everything that is applied becomes visible, see `DelayedInsert`.
    void waitForQuery(
        bool sequential_consistency, bool needs_all_inserts, const JoinedPtr & joined_, const CheckCancelled & check_cancelled);
    /// All parts at one position, opened, and the patch parts among them. With a partition only its parts and the patch parts for them, so
    /// that an unreadable part of another one does not matter.
    /// Everything that is applied when this is called becomes visible, see `DelayedInsert`: a statement that copies, moves or merges
    /// parts must not miss an insert.
    /// `mutations_of_state` gets the mutations at the same position.
    MergeTreeData::DataPartsVector getOpenedParts(
        const CheckCancelled & check_cancelled, const std::optional<String> & partition_id = {},
        SharedMergeTreeMutationsPtr * mutations_of_state = nullptr);
    /// Only for the snapshot of a query, after `waitForQuery`: the same without the inserts that are delayed.
    MergeTreeData::DataPartsVector getVisibleParts(const CheckCancelled & check_cancelled);
    /// Never null.
    SharedMergeTreeMutationsPtr getMutations() const;
    /// Without partitions all parts.
    HeldParts holdParts(const std::optional<NameSet> & partition_ids);
    /// Opens the part if necessary, also if it was removed in the meantime.
    MergeTreeData::DataPartPtr openHeldPart(const std::shared_ptr<TrackedPart> & part, const CheckCancelled & check_cancelled);
    /// Changes with each part that is added without being opened.
    UInt64 getUnopenedGeneration() const { return unopened_generation; }
    size_t getUnopenedCount() const { return unopened_count; }
    /// Changes with each patch part that is added or removed.
    UInt64 getPatchesGeneration() const { return patches_generation; }
    size_t getPatchesCount() const { return patches_count; }

    struct Totals
    {
        /// Without the rows of patch parts, which only have new values for rows of other parts.
        size_t rows = 0;
        size_t bytes = 0;
        size_t uncompressed_bytes = 0;
    };
    /// Of all parts that queries see, opened or not.
    Totals getTotals() const;
    size_t getPartsCount() const;

    /// As long as the pin exists, no entry after the position is trimmed from the log. Taken before a commit is sent.
    Floor pinFloor();
    Int64 getPosition() const { return position; }
    /// Whether a new entry has to do without small files.
    bool isLogTooLongForSmallFiles() const;
    /// The newest entry that this server has applied or committed.
    Int64 getNewestEntry() const { return std::max<Int64>(position, acknowledged); }
    /// The number of entries in the log, if this server knows it without a request. Others can have made it shorter since.
    /// Nothing if there is an entry that the updater has not read yet, no matter who has written it and whether its writer knows that.
    /// The updater can be stuck, so nobody may take the last known length for the present one then.
    std::optional<UInt64> tryGetLogLength() const;
    UInt64 readLogLength(const Joined & current);
    /// The number of entries when the log was read for the last time.
    UInt64 getLogLength() const { return log_length; }

    /// `T/recovery` as it was when the log was read for the last time, for a table with recovery. It is in the same request, so replicas
    /// that only look whether another one has written a delta send none of their own.
    struct SeenRecovery
    {
        String epoch;
        Int32 version = 0;
        String record;
        /// When this version was read for the first time, by the monotonic clock.
        UInt64 since_ns = 0;
    };
    /// Nothing if the log was not read in this epoch yet.
    std::optional<SeenRecovery> tryGetSeenRecovery(const String & epoch) const;

    /// Since when there is an entry that is not applied, in milliseconds. 0 if there is none. For an entry that was read, by the clock of
    /// Keeper. If nobody has read it yet, for example because the task gets no thread, by the clock of this server.
    Int64 getOldestUnappliedTime() const;
    /// When the set of parts has changed for the last time.
    time_t getLastUpdateTime() const { return last_update_time; }
    /// Why the position does not move. Empty if the last run has succeeded.
    String getLastFailure() const;
    /// The commits of the current epoch whose outcome is unknown.
    size_t getUnresolvedCount() const;

    /// A part that this server has written. It is used as it is when an entry adds its uid.
    void addLocalPart(const String & uid, MergeTreeData::MutableDataPartPtr part);
    void removeLocalPart(const String & uid);
    /// For a commit that nobody waits for any more. From now on the updater finds out whether it has succeeded.
    void addUnresolved(Unresolved commit);
    /// Asks Keeper about these commits. A task does the same in the background.
    void resolveCommits(std::optional<UInt64> max_ms = {});
    /// For new marks of the attempts.
    void schedulePositionWrite();
    /// Does not wait for the end of the period, because a statement can wait until all replicas have applied the entry.
    void publishPosition(Int64 entry);

    /// Only for this class. Others just keep pointers to it.
    struct TrackedPart
    {
        MergeTreePartInfo info;
        std::shared_ptr<const SharedMergeTree::PartRecord> record;
        /// The copy from this log entry, until the part is open. Only used by whoever opens the part.
        std::optional<String> small_files;
        Int64 small_files_entry = -1;
        /// Another server has inserted it, and its data goes into the filesystem cache in the background.
        bool should_load = false;
        /// The entry of a `DelayedInsert` that has this part, otherwise -1. Changes under the lock of the parts and `opening_mutex`.
        Int64 delayed_entry = -1;

        /// Guarded by `opening_mutex`.
        MergeTreeData::DataPartPtr part;
        /// The same while its insert is delayed. The storage does not know it yet. For everybody else it is not open.
        MergeTreeData::MutableDataPartPtr delayed_part;
        /// Until its data is in the filesystem cache or cannot be loaded.
        bool is_loading = false;
        bool is_opening = false;
        bool is_removed = false;
        /// A backup has asked for it. Then it keeps `part` after it was removed, and can still be opened: another object for the
        /// same part would need the same directory. Never goes back, since without a holder nothing keeps a removed part.
        bool is_held = false;
        size_t failures = 0;
        std::exception_ptr error;
    };

private:
    using TrackedPartPtr = std::shared_ptr<TrackedPart>;
    using TrackedParts = MapWithMemoryTracking<MergeTreePartInfo, TrackedPartPtr>;

    struct Floors
    {
        std::mutex mutex;
        std::multiset<Int64> positions;
    };

    /// An entry of the log. The number alone does not identify it: a Keeper that has lost entries gives out their numbers again.
    struct EntryID
    {
        Int64 number = -1;
        String id;
    };

    /// An applied entry whose removed parts are still used on this server: by a query, by a merge whose inputs another replica has
    /// taken, or by a thread that opens one of them. Nothing can begin to use them any more.
    struct RemovedParts
    {
        Int64 entry = -1;
        VectorWithMemoryTracking<std::weak_ptr<const TrackedPart>> tracked_parts;
        VectorWithMemoryTracking<std::weak_ptr<const IMergeTreeDataPart>> parts;

        bool isInUse() const;
        /// Not by a query.
        bool isHeld() const;
    };

    /** An applied insert of another server that no query sees yet, because its parts are still being loaded into the filesystem cache.
      * Otherwise nearly every query would wait for such a part while somebody inserts all the time.
      *
      * Queries never see a state that did not exist. They see the state after an older entry, so all inserts after the first one that is
      * delayed are delayed as well. Everything becomes visible in the order of the log, and all parts of an entry at once.
      *
      * Only merges that keep all rows can become visible before an older insert. Every other entry shows all inserts before it. For example, if
      * a merge removes an expired row, and the insert of the row that replaces it were still delayed, queries would see neither of them.
      */
    struct DelayedInsert
    {
        Int64 entry = -1;
        VectorWithMemoryTracking<TrackedPartPtr> parts;
        /// Then it becomes visible in any case. Milliseconds of a monotonic clock.
        UInt64 deadline = 0;

        bool isLoading() const;
    };

    /// What an entry is for the inserts that are delayed.
    enum class EntryKind : uint8_t
    {
        Insert,
        /// Queries get the same result before and after it.
        MergeWithSameRows,
        Other,
    };

    /// One state of the table that is not visible yet.
    struct LoadedState
    {
        Int64 position = -1;
        String last_entry_id;
        Schema schema;
        TrackedParts parts;
        DetachedParts detached;
        SharedMergeTreeMutations mutations;
    };

    struct DetachedChange
    {
        DetachedParts added;
        VectorWithMemoryTracking<String> removed;
    };

    TrackedPartPtr track(const SharedMergeTree::PartRecord & record) const;
    /// An earlier version could give a part the metadata version of the table from which it was copied. Then readers took later `ALTER`s for done
    /// that the part does not have. Replaces the record by one with the right version if this one is above the version of the table. Keeper gets
    /// it with the next merge or mutation of the part.
    void repairMetadataVersion(
        std::shared_ptr<const SharedMergeTree::PartRecord> & record, bool is_detached, Int32 table_version,
        const SharedMergeTreeMutations & known_mutations) const;
    /// With the partitions of the commands that name some. A query that applies mutations while it reads leaves out a command
    /// whose partitions are not known.
    SharedMergeTreeMutations::EntryPtr parseMutation(const SharedMergeTree::Mutation & mutation) const;
    struct ReadEntry
    {
        Int64 number;
        SharedMergeTree::LogEntry entry;
        /// The multi of the entry has also created its deduplication tokens, so they have the same values.
        Int64 czxid;
        Int64 ctime;
    };
    struct LogRead
    {
        VectorWithMemoryTracking<ReadEntry> entries;
        /// The size of the entries in Keeper.
        size_t bytes = 0;
        /// More than `max_lag` entries have not been applied. Then `entries` is empty.
        bool is_too_far_behind = false;
        /// The entry after the next one was missing, and `watch` is set on it since the same moment.
        bool is_second_watched = false;
    };
    /// Reads the entries after `last` together with the own epoch. An incomplete batch means that this is the head.
    /// Returns nothing if the epoch was closed. With `watch`, it is set on the entry after the next one in the same request.
    std::optional<LogRead> readLog(
        const Joined & current, Int64 last, size_t max_entries, std::optional<UInt64> max_lag, const Coordination::WatchCallbackPtr & watch = {});
    static size_t getNextReadSize(size_t max_entries, const LogRead & last);

    std::optional<String> findLostWrites(const Joined & current) const;
    /// Compares the log with the last entries that this process has applied and acknowledged. `last_trimmable` is the last one
    /// that others can have removed.
    std::optional<String> compareEntries(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 last_trimmable) const;
    /// False if its epoch is over. Then nobody can ask any more, and `activate` has read whether the part exists.
    bool keepUnresolved(Unresolved & commit);
    /// The parts of a commit that this server has written. If they appear in the log after all, they are read from their objects.
    void forgetLocalParts(const Unresolved & commit);
    /// The part of an own insert, if the log has not decided about it yet.
    MergeTreeData::MutableDataPartPtr takeLocalPart(const String & uid);

    void run();
    /// Needs `apply_mutex`.
    void applyLog();
    /// Takes the small files out of the entry.
    void applyEntry(Int64 number, SharedMergeTree::LogEntry & entry);
    /// Whether a watch on the next entry is set and has not fired. Then there is no newer entry that this server was told about.
    bool isWatchingNextEntry() const;
    /// Sets the watch and looks in one step, so no entry is missed in between. Returns true if the entry is already there.
    bool watchNextEntry(const Joined & current);
    struct EntryWatch;
    /// The callback fires it and schedules the task.
    Coordination::WatchCallbackPtr makeWatchCallback(EntryWatch & watch, Int64 entry);
    void setNextEntryWatch(EntryWatch watch);
    /// For an entry that is there already, or can be.
    EntryWatch makeFiredWatch() const;
    /// Everything that belongs to one position changes under one lock.
    /// `new_mutations` is null if they stay the same.
    void change(
        EntryKind kind, TrackedParts added, const VectorWithMemoryTracking<TrackedPartPtr> & removed, DetachedChange detached,
        SharedMergeTreeMutationsPtr new_mutations, EntryID last_entry);
    /// Makes the inserts that are delayed visible up to this entry. Needs `opening_mutex` as well.
    void showInserts(Int64 last_entry, DataPartsLock & lock);
    void showAllInserts();
    /// Those that are loaded, or have waited too long.
    void showLoadedInserts() noexcept;
    /// The data of the part is in the filesystem cache, or it will not be loaded.
    void onLoaded(const TrackedPartPtr & part) noexcept;
    void writePosition(const Joined & current);
    void startPositionPeriod(time_t now);
    /// Can become earlier with each new entry.
    time_t getNextPositionWrite(time_t now) const;
    /// Without this, removed parts would stay in memory although nobody reads them, and all of them would count as used.
    /// A task of its own, because it waits until their directories are deleted, and a slow disk must not hold back the log.
    void forgetRemovedParts() noexcept;
    /// Returns false as long as the position should wait for `forgetRemovedParts`. Without that, each merge would need two writes.
    bool tryForgetRemovedParts(time_t now);
    void startForgetting(time_t now);

    void scheduleOpening(const TrackedPartPtr & part);
    void scheduleAllOpenings();
    void open(const TrackedPartPtr & part);
    /// Returns false if nobody needs the part any more.
    bool addOpenedPart(const TrackedPartPtr & part, const MergeTreeData::MutableDataPartPtr & opened);

    MergeTreeData::MutableDataPartPtr findLocalPart(const String & uid) const;

    MergeTreeData::DataPartsVector waitForOpenedParts(
        const CheckCancelled & check_cancelled, bool shows_delayed_inserts, const std::optional<String> & partition_id,
        SharedMergeTreeMutationsPtr * mutations_of_state);

    /// Returns false after the timeout.
    bool wait(
        std::unique_lock<std::mutex> & lock, const CheckCancelled & check_cancelled, const std::function<bool()> & is_done,
        std::optional<UInt64> timeout_ms = {});
    [[noreturn]] void throwNotCurrent() const;

    StorageSharedMergeTree & storage;
    const LoggerPtr log;

    /// The current state. Guarded by the lock of the parts of the storage, like the parts that are opened.
    TrackedParts parts;
    DetachedParts detached_parts;
    std::atomic<Int64> position = -1;
    /// Changes together with the parts.
    Int64 last_removal = -1;
    std::atomic<UInt64> unopened_generation = 0;
    /// Without the parts of delayed inserts.
    std::atomic<size_t> unopened_count = 0;
    std::atomic<UInt64> patches_generation = 0;
    std::atomic<size_t> patches_count = 0;
    /// The end of the loading is reported by jobs that can outlive the table.
    struct LoadingListener
    {
        /// Held while one of them uses this class. Taken before the lock of the parts.
        std::mutex mutex;
        bool is_stopped = false;
    };
    const std::shared_ptr<LoadingListener> loading_listener = std::make_shared<LoadingListener>();
    /// In the order of the log. Changes under the lock of the parts and `opening_mutex`.
    ListWithMemoryTracking<DelayedInsert> delayed_inserts;
    std::atomic<size_t> delayed_parts_count = 0;
    /// Everything up to this entry has to be visible as soon as it is applied. Guarded by `opening_mutex`.
    Int64 shown_entry = -1;
    /// A backup can still use it when the table is gone.
    const std::shared_ptr<std::atomic<size_t>> removing_entries = std::make_shared<std::atomic<size_t>>(0);
    std::atomic<Int64> oldest_unapplied_time = 0;
    std::atomic<time_t> last_update_time = 0;
    /// Replaced under the lock of the parts too, so with this lock it fits to them. Taken last.
    mutable std::mutex mutations_mutex;
    SharedMergeTreeMutationsPtr mutations = std::make_shared<const SharedMergeTreeMutations>();

    mutable std::mutex seen_recovery_mutex;
    std::optional<SeenRecovery> seen_recovery;

    struct EntryWatch
    {
        Int64 entry = -1;
        /// In milliseconds by the clock of this server. 0 until it fires.
        std::shared_ptr<std::atomic<Int64>> fired_at;
    };

    /// Held while entries are applied, so by the task, by `applyToHeadInBackground` or by `activate`. Taken before the lock of the parts.
    mutable std::mutex apply_mutex;
    LoadedState loaded;
    /// The `id` of the entry `position`. Both change together, because another pair looks as if Keeper had lost writes.
    String last_applied_id;
    /// In the order of the entries.
    ListWithMemoryTracking<RemovedParts> removed_parts_in_use;
    /// The storage has outdated parts.
    std::atomic<bool> has_removed_parts = false;
    enum class Forgetting : uint8_t
    {
        No,
        Running,
        Done, /// and the position was not written since.
    };
    std::atomic<Forgetting> forgetting = Forgetting::No;
    time_t forgetting_since = 0;
    /// The last watch that was set in this session. Changed only by `setNextEntryWatch`.
    EntryWatch next_entry_watch;
    /// Usually each run finds one new entry. So the request that reads it also sets a watch on the one after it, and this becomes `next_entry_watch`
    /// without another request. Only if that entry was missing when the watch was set in this session.
    EntryWatch second_entry_watch;
    size_t entries_in_last_read = 0;
    /// The last content of the position node.
    SharedMergeTree::Position published;
    /// False after a write that has failed, because only its reply can be lost.
    bool is_published_known = false;
    /// The beginning of the period, and the number that its random part comes from.
    time_t position_write_time = 0;
    UInt64 position_jitter = 0;
    /// Until this position is published, the period does not count.
    std::atomic<Int64> awaited_position = -1;

    mutable std::mutex state_mutex;
    std::condition_variable state_changed;
    JoinedPtr joined;
    /// In contrast to `joined`, it stays after the epoch was closed.
    std::optional<SharedMergeTreeSession::Protector> protector;
    /// The parts that were gone when the replica joined again, and those that were removed before. Queries can still read them.
    ListWithMemoryTracking<RemovedParts> parts_of_closed_epochs;
    bool stopped = false;
    bool readable = false;
    /// Whoever needs the head raises `requested`. A run that began later and has reached the head raises `completed`.
    UInt64 requested = 0;
    UInt64 completed = 0;
    UInt64 failed = 0;
    /// Only grows.
    size_t failed_runs = 0;
    size_t failures_in_a_row = 0;
    std::exception_ptr failure;
    UnorderedMapWithMemoryTracking<String, MergeTreeData::MutableDataPartPtr> local_parts;
    VectorWithMemoryTracking<Unresolved> unresolved;
    /// How many more `resolveCommits` has taken out for a moment.
    size_t resolving_commits = 0;

    /// Of the last request that has read it.
    std::atomic<UInt64> log_length = 0;
    /// `fired_at` of `next_entry_watch`, for those who must not wait for `apply_mutex`. Guarded by `state_mutex`.
    std::shared_ptr<std::atomic<Int64>> has_unread_since;
    /// Since the last join, there was a moment without an entry left to apply.
    bool has_reached_head = false;
    std::atomic<Int64> acknowledged = -1;
    /// The same with the `id`. Guarded by `state_mutex`.
    EntryID last_acknowledged;
    const std::shared_ptr<Floors> floors = std::make_shared<Floors>();

    /// Taken after the lock of the parts.
    mutable std::mutex opening_mutex;
    std::condition_variable part_opened;
    /// Changes under `opening_mutex`.
    std::atomic<bool> opening_stopped = true;
    /// The threads that open parts belong to it. After each failed request, a read asks the group of its thread whether it was cancelled.
    const ThreadGroupPtr opening_group;
    ThreadPool opening_pool;

    /// Held while commits are resolved. Taken before all others.
    std::mutex resolving_mutex;
    /// The shutdown does the rest itself, within its own time limit. So the task ends after the commit that it is asking about.
    std::atomic<bool> is_shutdown_resolving = false;
    size_t resolving_failures = 0;

    BackgroundSchedulePoolTaskHolder opening_task;
    BackgroundSchedulePoolTaskHolder showing_task;
    BackgroundSchedulePoolTaskHolder resolving_task;
    BackgroundSchedulePoolTaskHolder forgetting_task;
    BackgroundSchedulePoolTaskHolder task;
};

}
