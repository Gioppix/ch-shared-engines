#include <Storages/MergeTree/PartsReadAhead.h>

#include <Common/ThreadPool.h>
#include <Common/setThreadName.h>

namespace DB
{

PartsReadAhead::PartsReadAhead(ThreadPool & pool, VectorWithMemoryTracking<Part> parts_, Window window_, Load load_)
    : parts(std::move(parts_))
    , window(window_)
    , load_part(std::move(load_))
    , states(parts.size())
    , runner(pool, ThreadName::MERGETREE_INDEX)
{
    /// With a limited queue, scheduling could wait under the lock for a job that waits for the lock.
    chassert(pool.getQueueSize() == 0);

    std::lock_guard lock(mutex);
    moveWindow();
}

PartsReadAhead::~PartsReadAhead() = default;

void PartsReadAhead::moveWindow()
{
    for (; next_part < parts.size(); ++next_part)
    {
        auto & state = states[next_part];
        if (!parts[next_part].needs_loading || state.state != State::Pending)
            continue;

        /// One part is always allowed, whatever its size.
        if (parts_in_window && (parts_in_window >= window.max_parts || bytes_in_window + parts[next_part].bytes > window.max_bytes))
            return;

        /// Scheduled before it is counted, so an exception leaves the window as it is. The job waits for the lock.
        runner.enqueueAndKeepTrack([this, part_index = next_part]
        {
            {
                std::lock_guard job_lock(mutex);
                if (states[part_index].state != State::Pending)
                    return;
                states[part_index].state = State::Loading;
            }
            load(part_index);
        });

        state.in_window = true;
        ++parts_in_window;
        bytes_in_window += parts[next_part].bytes;
    }
}

void PartsReadAhead::load(size_t part_index)
{
    std::shared_ptr<const void> loaded;
    std::exception_ptr exception;
    try
    {
        loaded = load_part(part_index);
    }
    catch (...)
    {
        /// Rethrown by `start`. If the analysis stops before this part, nobody needs it.
        exception = std::current_exception();
    }

    {
        std::lock_guard lock(mutex);
        auto & state = states[part_index];
        state.state = State::Loaded;
        state.loaded = std::move(loaded);
        state.exception = std::move(exception);
    }
    loaded_cv.notify_all();
}

std::shared_ptr<const void> PartsReadAhead::start(size_t part_index)
{
    if (!parts[part_index].needs_loading)
        return nullptr;

    bool load_here = false;
    {
        std::lock_guard lock(mutex);
        if (states[part_index].state == State::Pending)
        {
            states[part_index].state = State::Loading;
            load_here = true;
        }
    }

    if (load_here)
        load(part_index);

    std::unique_lock lock(mutex);
    const auto & state = TSA_SUPPRESS_WARNING_FOR_READ(states)[part_index]; /// The analysis does not see `std::unique_lock`.
    loaded_cv.wait(lock, [&] { return state.state != State::Loading; });
    if (state.exception)
        std::rethrow_exception(state.exception);
    return state.loaded;
}

void PartsReadAhead::finish(size_t part_index)
{
    if (!parts[part_index].needs_loading)
        return;

    /// Freed without the lock.
    std::shared_ptr<const void> loaded;

    std::lock_guard lock(mutex);
    auto & state = states[part_index];
    state.state = State::Finished;
    loaded = std::move(state.loaded);
    if (state.in_window)
    {
        state.in_window = false;
        --parts_in_window;
        bytes_in_window -= parts[part_index].bytes;
    }
    moveWindow();
}

}
