#pragma once

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/SharedMergeTree/PartRecord.h>
#include <Common/Logger_fwd.h>

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>


namespace DB
{

/** Loads new parts of other servers into the filesystem cache of this one, in the background.
  *
  * A part that another server has inserted is visible here as soon as its log entry is applied. But its data is only in object storage, so the
  * first query that meets it waits for a request. While somebody inserts all the time, that is nearly every query.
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
    ~SharedMergeTreeNewPartsLoader();

    void onQuery() noexcept;

    /// For a part that comes with the log entry of an insert.
    bool shouldLoad(const SharedMergeTree::PartRecord & record) const;

    /// Loads the archive of an open part. Returns at once. If too many parts of the table are waiting already, the part is left out.
    /// `on_end` runs in any case, here or in another thread: when the part is loaded, when that has failed, and when it is left out.
    void schedule(const MergeTreeData::DataPartPtr & part, std::function<void()> on_end) noexcept;

    /// The same in this thread, for a part that is not open yet. `path` is on the disk of the table.
    void load(const String & path, size_t size) const noexcept;

    /// The jobs use the table, so it must not go before them.
    void wait();

private:
    const MergeTreeData & storage;
    const DiskPtr disk;
    const LoggerPtr log;

    /// Milliseconds of a monotonic clock. Zero if there was none.
    std::atomic<UInt64> last_query_time = 0;

    std::mutex mutex;
    std::condition_variable job_ended;
    size_t jobs = 0;
};

}
