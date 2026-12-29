#include <Storages/SharedMergeTree/SharedMergeTreeNewPartsLoader.h>

#include <Disks/IDisk.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>

#include <filesystem>


namespace ProfileEvents
{
    extern const Event SharedMergeTreeNewPartsLoaded;
    extern const Event SharedMergeTreeNewPartsNotLoaded;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char smt_load_new_part_fail[];
    extern const char smt_load_new_part_pause[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_bytes_of_new_part_to_load;
}

using SharedMergeTree::PartRecord;

namespace
{

constexpr UInt64 max_time_since_query_ms = 5 * 60 * 1000;
constexpr size_t max_jobs_of_table = 256;

UInt64 getTime()
{
    return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
}

}

SharedMergeTreeNewPartsLoader::SharedMergeTreeNewPartsLoader(const MergeTreeData & storage_, DiskPtr disk_, LoggerPtr log_)
    : storage(storage_), disk(std::move(disk_)), log(std::move(log_))
{
}

SharedMergeTreeNewPartsLoader::~SharedMergeTreeNewPartsLoader()
{
    wait();
}

void SharedMergeTreeNewPartsLoader::onQuery() noexcept
{
    last_query_time.store(getTime(), std::memory_order_relaxed);
}

bool SharedMergeTreeNewPartsLoader::shouldLoad(const PartRecord & record) const
{
    const UInt64 max_bytes = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_bytes_of_new_part_to_load];
    const UInt64 last_query = last_query_time.load(std::memory_order_relaxed);
    if (!max_bytes || !last_query || last_query + max_time_since_query_ms < getTime())
        return false;
    if (record.storage != "packed" || !disk->supportsCache() || !getSharedMergeTreeCacheHintsThreadPool().isInitialized())
        return false;

    const auto archive = std::ranges::find(record.blobs, DataPartStorageOnDiskPacked::DATA_FILE_NAME, &SharedMergeTree::Blob::path);
    /// If the first bytes are the whole archive, nothing is left to load after the part is open.
    return archive != record.blobs.end() && archive->size <= max_bytes && record.metadata_end < archive->size;
}

void SharedMergeTreeNewPartsLoader::schedule(const MergeTreeData::DataPartPtr & part, std::function<void()> on_end) noexcept
{
    bool is_full = false;
    {
        std::lock_guard lock(mutex);
        is_full = jobs >= max_jobs_of_table;
        if (!is_full)
            ++jobs;
    }
    if (is_full)
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeNewPartsNotLoaded);
        on_end();
        return;
    }

    auto end_job = [this]
    {
        /// Under the lock, because `wait` can destroy this object right after it.
        std::lock_guard lock(mutex);
        --jobs;
        job_ended.notify_all();
    };

    bool is_scheduled = false;
    try
    {
        is_scheduled = getSharedMergeTreeCacheHintsThreadPool().get().trySchedule([this, end_job, on_end, weak_part = std::weak_ptr(part)]
        {
            /// The part goes before the job ends, because it uses the table.
            SCOPE_EXIT({
                on_end();
                end_job();
            });
            setThreadName(ThreadName::MERGETREE_PREWARM_CACHE);
            /// It can be merged by now. The state is `Temporary` as long as the table does not have it.
            const auto locked_part = weak_part.lock();
            if (!locked_part || (locked_part->getState() != MergeTreeDataPartState::Active && locked_part->getState() != MergeTreeDataPartState::Temporary))
                return;
            const auto path = std::filesystem::path(locked_part->getDataPartStorage().getRelativePath()) / DataPartStorageOnDiskPacked::DATA_FILE_NAME;
            load(path, disk->getFileSize(path));
        });
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot load a new part in the background", LogsLevel::information);
    }

    if (!is_scheduled)
    {
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeNewPartsNotLoaded);
        on_end();
        end_job();
    }
}

void SharedMergeTreeNewPartsLoader::load(const String & path, size_t size) const noexcept
{
    try
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_load_new_part_pause);
        fiu_do_on(FailPoints::smt_load_new_part_fail,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while a new part is loaded");
        });

        auto settings = storage.getContext()->getReadSettings();
        if (!settings.enable_filesystem_cache)
            return;
        settings.filesystem_cache_settings.read_if_exists_otherwise_bypass = false;
        settings.remote_fs_settings.method = RemoteFSReadMethod::read;
        settings.remote_fs_settings.prefetch = false;

        /// Reading the whole file with one request writes it to the cache. The bytes themselves are not needed.
        auto in = disk->readFile(path, settings.adjustBufferSize(size), size);
        in->setReadUntilPosition(size);
        in->ignore(size);
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeNewPartsLoaded);
    }
    catch (...)
    {
        /// The query that needs the part reads it itself, and reports the error if there still is one.
        tryLogCurrentException(log, fmt::format("Cannot load {} into the filesystem cache", path), LogsLevel::information);
    }
}

void SharedMergeTreeNewPartsLoader::wait()
{
    std::unique_lock lock(mutex);
    job_ended.wait(lock, [this] { return jobs == 0; });
}

}
