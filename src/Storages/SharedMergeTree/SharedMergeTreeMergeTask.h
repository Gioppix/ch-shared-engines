#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/IExecutableTask.h>
#include <Storages/MergeTree/MergeTask.h>
#include <Storages/MergeTree/MutateTask.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeJobs.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Storages/TableLockHolder.h>
#include <Common/Stopwatch.h>
#include <Common/scope_guard_safe.h>

#include <condition_variable>
#include <mutex>
#include <span>


namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class StorageSharedMergeTree;

/// Runs a merge or the mutation of a part that this replica has assigned to itself, and commits it with one transaction in Keeper.
/// In the comments, a merge is both, unless they say something else.
///
/// The new part becomes a part of the table only when its log entry is applied, also on this server. If the commit is refused,
/// for example because an input was dropped in the meantime, the new part is discarded. The sources are never touched.
class SharedMergeTreeMergeTask final : public IExecutableTask
{
public:
    struct Selected
    {
        /// Declared first: it deletes the objects, so it must outlive the part and its uploads.
        SharedMergeTreePartAttemptPtr attempt;
        std::unique_ptr<SharedMergeTreeJobs::Assignment> assignment;
        SharedMergeTree::Job job;
        /// Exactly the inputs of the job, with their uids.
        VectorWithMemoryTracking<SharedMergeTree::RemovedPart> removed;
        FutureMergedMutatedPartPtr future_part;
        StorageMetadataPtr metadata_snapshot;
        /// What had expired by a TTL at this time can be deleted. It is from before the log was read, so if a mutation of the values is not
        /// known here, they had expired before it came.
        time_t read_time = 0;
        ReservationSharedPtr reserved_space;
        TableLockHolder table_lock;
        /// From `OPTIMIZE`.
        bool deduplicate = false;
        Names deduplicate_by_columns;
        bool cleanup = false;
        /// Only for a merge that was selected because of a TTL. The time of the last such merge in the partition is set back, unless
        /// this one is committed.
        MergeList::TTLMergeSlot ttl_merge_slot;
        scope_guard ttl_merge_time;

        /// Only for the mutation of a part.
        struct Mutation
        {
            Strings ids;
            MutationCommandsConstPtr commands;
            std::shared_ptr<const SharedMergeTree::PartRecord> source;
            /// The metadata version of the last `ALTER` among them, or 0.
            Int32 alter_version = 0;
        };
        std::optional<Mutation> mutation;
    };

    SharedMergeTreeMergeTask(
        StorageSharedMergeTree & storage_, Selected selected_, TaskResultCallback callback_, ThreadGroupPtr query_thread_group, QueryStatusPtr query_status_);
    ~SharedMergeTreeMergeTask() override;

    bool executeStep() override;
    void setWaitingForPoolSlot(bool waiting) noexcept override;
    void onCompleted() override;
    void cancel() noexcept override;
    StorageID getStorageID() const override;
    String getQueryId() const override;
    Priority getPriority() const override { return priority; }

    /// The merge can never be committed any more, so it stops at its next block. Can be called from any thread.
    void stop() noexcept;
    bool hasInput(const String & uid) const;
    bool hasMutation(const String & id) const;
    /// Empty for a merge.
    std::span<const String> getMutationIDs() const;
    bool isCommitted() const { return committed_entry.has_value(); }
    /// Whether it was wrong to select it. A merge that was stopped has not failed.
    bool hasFailed() const { return has_failed; }
    /// For patch parts the partition whose rows they change.
    String getOriginalPartitionId() const;
    const SharedMergeTree::Job & getJob() const { return selected.job; }
    /// A merge of an epoch that is closed cannot be committed. A new session of the same epoch does not end it.
    bool isOf(const SharedMergeTreeSession::Joined & joined) const { return joined.epoch.epoch == epoch; }
    /// The number of the log entry, after the last step.
    Int64 getEntry() const { return committed_entry.value(); }

private:
    enum class State : uint8_t
    {
        Prepare,
        Execute,
        Commit,
        Done,
    };

    /// For messages.
    String describe() const;
    void prepare();
    void keepSmallFiles();
    /// Takes the finished part from the merge. If it has no rows, there is no new part.
    void finishPart();
    /// The TTLs with which the bounds in the new part were calculated.
    DataTTLHashes getTTLHashesOfNewPart() const;
    /// A merge that has lost rows because of a mistake must not look like one that was allowed to remove them.
    void checkRows() const;
    void commit();
    SharedMergeTree::LogEntry makeEntry() const;
    /// Sends the commit under the current job. Returns nothing if it is proven that the entry does not exist, so that it can be
    /// sent again. Throws if it was refused. If the outcome stays unknown, it also throws, and the attempt is given away.
    std::optional<Int64> send(const SharedMergeTree::LogEntry & entry);
    /// Reserves the same inputs with a new job. Returns false if they are not free any more, or if the epoch is over.
    bool assignAgain();
    /// Returns nothing if the epoch is over. Without a session it waits until there is one.
    SharedMergeTreeSession::JoinedPtr waitForSession();
    /// Whether a merge in the background has to give up its wait for Keeper. It holds a thread that all tables of the server share,
    /// also those that do not need Keeper. So only half of these threads may wait at the same time.
    bool isWaitOver();
    /// Only if the part was not committed for sure.
    void discard();
    bool isStopped();
    void throwIfStopped();
    /// After a lost reply: waits until it is known whether the entry exists. Returns nothing if it is proven that it does not.
    std::optional<Int64> resolve(std::unique_ptr<SharedMergeTreeKeeper::Commit> commit, const std::exception_ptr & error);
    /// The merge has the same result without them, so an exception is only logged.
    void writePartLog(const ExecutionStatus & status) noexcept;
    void prewarmCaches() noexcept;
    /// For tests: an allocation that the memory limit refuses, unless the memory limit is locked out.
    void injectMemoryLimit();
    /// Throws unless the entry says exactly what the job has reserved.
    void checkEntry(const SharedMergeTree::LogEntry & entry) const;

    StorageSharedMergeTree & storage;
    Selected selected;
    const TaskResultCallback callback;
    /// Only for a merge that runs for a query.
    const QueryStatusPtr query_status;
    const bool is_in_background;
    Priority priority;
    State state = State::Prepare;
    std::optional<Int64> committed_entry;
    bool has_failed = false;
    const String epoch;

    ContextMutablePtr context;
    ThreadGroupPtr thread_group;
    std::unique_ptr<MergeListEntry> merge_list_entry;
    Stopwatch watch;
    /// Since the first request of the commit.
    Stopwatch commit_watch;
    UInt64 max_wait_ms = 0;
    /// Counts this merge from its first wait until its end.
    scope_guard waits;

    std::mutex stop_mutex;
    std::condition_variable stop_event;
    bool stopped = false;

    /// Without it, all rows of all sources are expired, so nothing has to be read.
    MergeTaskPtr merge_task;
    MutateTaskPtr mutate_task;
    bool keeps_small_files = false;
    bool drops_all_rows = false;
    /// Without it, the merge has left no rows. Then its entry only removes the sources.
    MergeTreeData::MutableDataPartPtr new_part;
    /// The updater knows the part, so from here on only `discard` may forget it.
    bool is_handed_over = false;

    /// Declared last: nobody can stop the merge any more when its members are destroyed.
    scope_guard registration;
};

using SharedMergeTreeMergeTaskPtr = std::shared_ptr<SharedMergeTreeMergeTask>;

}
