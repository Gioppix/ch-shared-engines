#pragma once

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/SharedMergeTree/PartRecord.h>
#include <Common/Logger_fwd.h>
#include <Common/ThreadStatus.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>


namespace DB
{

/** Loads new parts of other servers into the filesystem cache of this one, in the background.
  *
  * The data of a part that another server has inserted is only in object storage, so the first query that meets it would wait for a request.
  * While somebody inserts all the time, that would be nearly every query.
  *
  * The parts are visible to queries when they are loaded, but at the latest after `shared_merge_tree_max_loading_delay_ms`, see
  * `SharedMergeTreePartsUpdater::DelayedInsert`. If this class fails, the query reads the part itself. A query that comes while a part is
  * being loaded waits for that request in the filesystem cache and sends no other one.
  *
  * One request for each new part costs money, so only the parts of tables are loaded that somebody queries on this server.
  */
class SharedMergeTreeNewPartsLoader
{
public:
    SharedMergeTreeNewPartsLoader(const MergeTreeData & storage_, DiskPtr disk_, LoggerPtr log_);

    void onQuery() noexcept;

    /// For a part that comes with the log entry of an insert.
    bool shouldLoad(const SharedMergeTree::PartRecord & record) const;

    /// Loads the archive of an open part. Returns at once. If too many parts of the table are waiting already, the part is left out.
    /// `DROP` and the shutdown of the table do not wait for this, because the object storage can hang. So a job uses nothing of the table.
    /// `on_end` runs here or in another thread, also if the loading fails or the part is left out. The table can be gone by then.
    void schedule(const MergeTreeData::DataPartPtr & part, std::function<void()> on_end) noexcept;

    /// The same in this thread, for a part that is not open yet. `path` is on the disk of the table.
    void load(const String & path, size_t size) const noexcept;

    /// A merge has removed a part that was loaded here. When nobody uses it any more, `onForgotten` drops its archive from the filesystem cache.
    /// Only the server that deletes the object does this otherwise, and the others would fill their caches with merged parts, with all their
    /// columns. Not for parts that were removed in another way, because then a clone often uses the same object.
    void onMerged(const String & part_directory, const String & object_path);
    void onForgotten(const String & part_directory) noexcept;

    /// The end of the server waits for all jobs. So those that have not begun end without a request, and the others do not try again when their
    /// request fails.
    void stop() noexcept { is_stopped->store(true); }

private:
    const MergeTreeData & storage;
    const DiskPtr disk;
    const LoggerPtr log;

    /// Milliseconds of a monotonic clock. Zero if there was none.
    std::atomic<UInt64> last_query_time = 0;

    std::mutex merged_mutex;
    /// The path of the archive in the object storage by the directory of the part
    UnorderedMapWithMemoryTracking<String, String> merged_parts;

    const std::shared_ptr<std::atomic<bool>> is_stopped = std::make_shared<std::atomic<bool>>(false);
    /// All jobs of the table belong to it. After each failed request, a read asks the group of its thread whether it was cancelled.
    const ThreadGroupPtr thread_group;

    /// Of this table, waiting or running. Shared with them, because nobody waits for them.
    const std::shared_ptr<std::atomic<size_t>> jobs = std::make_shared<std::atomic<size_t>>(0);
};

}
