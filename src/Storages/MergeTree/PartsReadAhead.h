#pragma once

#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/defines.h>

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>

namespace DB
{

/// Loads what the analysis of data parts needs, for example their primary indexes, ahead of the threads that analyze them. A merge
/// uses it in the same way for the statistics of its source parts, there with one thread.
///
/// The number of these threads is limited by the CPU: `max_threads`, the slots of `use_concurrency_control`, and
/// `max_threads_min_free_memory_per_thread`. But a thread that loads from object storage only waits. Without this class a
/// query that has to look into 1000 parts on object storage waits for 1000 requests, only a few of them at a time.
///
/// The parts must be analyzed about in the order of their numbers. Only a window of parts ahead of the analysis is loaded,
/// and what was loaded for a part is kept until its analysis is finished. The analysis must use what `start` returns: a cache
/// that is smaller than the indexes of all parts may have evicted the index before the analysis gets to the part, and asking
/// the cache would load it a second time.
class PartsReadAhead
{
public:
    /// Loads one part and returns what has to be kept. Called at most once for each part, on a thread of the pool that is
    /// attached to the thread group of the query, or by `start`.
    using Load = std::function<std::shared_ptr<const void>(size_t part_index)>;

    struct Part
    {
        /// Parts that need no loading are skipped.
        bool needs_loading = false;
        /// The approximate size of what is loaded, for the limit of the window.
        size_t bytes = 0;
    };

    struct Window
    {
        size_t max_parts = 0;
        size_t max_bytes = 0;
    };

    /// The pool must have an unlimited queue, because jobs are scheduled under a lock that running jobs need.
    PartsReadAhead(ThreadPool & pool, VectorWithMemoryTracking<Part> parts_, Window window_, Load load_);

    /// Jobs that have not started do nothing. Waits for the others.
    ~PartsReadAhead();

    /// Before the analysis of a part. Waits if the part is being loaded, and loads it on this thread if no job has started
    /// with it yet. Rethrows the exception of the job. Returns what was loaded, or nullptr if the part needs no loading.
    std::shared_ptr<const void> start(size_t part_index);

    /// After the analysis of a part. Frees what was loaded and moves the window. Not needed if the analysis failed.
    void finish(size_t part_index);

private:
    enum class State : uint8_t
    {
        /// Not in the window yet, or in the window and its job has not started.
        Pending,
        Loading,
        Loaded,
        Finished,
    };

    struct PartState
    {
        State state = State::Pending;
        bool in_window = false;
        std::shared_ptr<const void> loaded;
        std::exception_ptr exception;
    };

    /// Must be called for a part in the state `Loading`, without the lock.
    void load(size_t part_index);
    void moveWindow() TSA_REQUIRES(mutex);

    const VectorWithMemoryTracking<Part> parts;
    const Window window;
    const Load load_part;

    std::mutex mutex;
    std::condition_variable loaded_cv;
    VectorWithMemoryTracking<PartState> states TSA_GUARDED_BY(mutex);
    size_t next_part TSA_GUARDED_BY(mutex) = 0;
    size_t parts_in_window TSA_GUARDED_BY(mutex) = 0;
    size_t bytes_in_window TSA_GUARDED_BY(mutex) = 0;

    /// The last member: its destructor joins the jobs, which use the others.
    ThreadPoolCallbackRunnerLocal<void> runner TSA_GUARDED_BY(mutex);
};

}
