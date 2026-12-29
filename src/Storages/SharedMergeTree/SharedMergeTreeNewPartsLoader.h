#pragma once

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/SharedMergeTree/PartRecord.h>
#include <Common/Logger_fwd.h>

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>


namespace DB
{

/** Loads new parts of other servers into the filesystem cache of this one, in the background.
  *
  * A part that another server has inserted is visible here as soon as its log entry is applied. But its data is only in object storage, so the
  * first query that meets it waits for a request. While somebody inserts all the time, that is nearly every query.
  *
  * Nothing depends on this class. It holds back neither the log nor the visibility of a part, and if it fails, the query reads the
  * part itself. A query that comes while a part is being loaded waits for that request in the filesystem cache and sends no other one.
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
    void schedule(const MergeTreeData::DataPartPtr & part) noexcept;

    /// The same in this thread, for a part that is not open yet. `path` is on the disk of the table.
    void load(const String & path, size_t size) const noexcept;

    /// No job uses the table after that, and no new one begins. Waits only for those that are loading a part at the moment. The others can
    /// stand behind those of all other tables, and end without a request when it is their turn.
    void stop();

private:
    const MergeTreeData & storage;
    const DiskPtr disk;
    const LoggerPtr log;

    /// Milliseconds of a monotonic clock. Zero if there was none.
    std::atomic<UInt64> last_query_time = 0;

    /// Shared with the jobs, because those that have not begun can outlive the table.
    struct Jobs
    {
        std::mutex mutex;
        std::condition_variable job_ended;
        size_t waiting = 0;
        size_t running = 0;
        bool stopped = false;
    };
    const std::shared_ptr<Jobs> jobs = std::make_shared<Jobs>();
};

}
