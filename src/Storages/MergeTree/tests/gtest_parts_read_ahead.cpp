#include <gtest/gtest.h>

#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>
#include <Storages/MergeTree/PartsReadAhead.h>

#include <atomic>
#include <chrono>
#include <future>
#include <latch>
#include <thread>

namespace CurrentMetrics
{
    extern const Metric LocalThread;
    extern const Metric LocalThreadActive;
    extern const Metric LocalThreadScheduled;
}

using namespace DB;

namespace
{

ThreadPool makePool(size_t threads)
{
    return ThreadPool(
        CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, CurrentMetrics::LocalThreadScheduled,
        threads, /*max_free_threads=*/ 0, /*queue_size=*/ 0);
}

VectorWithMemoryTracking<PartsReadAhead::Part> makeParts(size_t count, size_t bytes)
{
    return VectorWithMemoryTracking<PartsReadAhead::Part>(count, PartsReadAhead::Part{.needs_loading = true, .bytes = bytes});
}

}

/// More loads are running than threads analyze parts: all four jobs must run at once to pass the latch.
TEST(PartsReadAhead, LoadsInParallelForOneAnalysisThread)
{
    static constexpr size_t parallel = 4;
    auto pool = makePool(parallel);
    std::latch all_running(parallel);

    PartsReadAhead read_ahead(pool, makeParts(parallel, 1), {.max_parts = parallel, .max_bytes = 100}, [&](size_t part_index)
    {
        all_running.arrive_and_wait();
        return std::make_shared<const size_t>(part_index);
    });

    /// Not before all jobs have started, otherwise `start` could load a part itself.
    all_running.wait();
    for (size_t part_index = 0; part_index < parallel; ++part_index)
    {
        read_ahead.start(part_index);
        read_ahead.finish(part_index);
    }
}

/// Many analysis threads: every part is loaded once, and it is loaded and still kept while it is analyzed.
TEST(PartsReadAhead, LoadsEachPartOnceAndKeepsIt)
{
    static constexpr size_t num_parts = 500;
    auto pool = makePool(8);
    std::vector<std::atomic<size_t>> loads(num_parts);
    std::vector<std::weak_ptr<const size_t>> loaded(num_parts);

    auto parts = makeParts(num_parts, 1);
    for (size_t part_index = 0; part_index < num_parts; part_index += 7)
        parts[part_index].needs_loading = false;

    {
        PartsReadAhead read_ahead(pool, parts, {.max_parts = 16, .max_bytes = 1000}, [&](size_t part_index)
        {
            ++loads[part_index];
            auto result = std::make_shared<const size_t>(part_index);
            loaded[part_index] = result;
            return result;
        });

        std::atomic<size_t> next = 0;
        std::vector<ThreadFromGlobalPool> threads;
        for (size_t i = 0; i < 4; ++i)
        {
            threads.emplace_back([&]
            {
                while (true)
                {
                    const size_t part_index = next.fetch_add(1);
                    if (part_index >= num_parts)
                        return;
                    /// The analysis gets the same object, so it does not need to look it up in a cache.
                    auto value = std::static_pointer_cast<const size_t>(read_ahead.start(part_index));
                    ASSERT_EQ(value != nullptr, parts[part_index].needs_loading);
                    if (value)
                    {
                        ASSERT_EQ(*value, part_index);
                        ASSERT_EQ(value, loaded[part_index].lock());
                        value.reset();
                        ASSERT_FALSE(loaded[part_index].expired());
                    }
                    read_ahead.finish(part_index);
                    ASSERT_TRUE(loaded[part_index].expired());
                }
            });
        }
        for (auto & thread : threads)
            thread.join();
    }

    for (size_t part_index = 0; part_index < num_parts; ++part_index)
        ASSERT_EQ(loads[part_index], parts[part_index].needs_loading ? 1 : 0) << part_index;
}

/// Without progress of the analysis only the window is loaded, whichever limit is reached first.
TEST(PartsReadAhead, WindowIsLimited)
{
    auto loaded_parts = [](size_t bytes, PartsReadAhead::Window window)
    {
        std::atomic<size_t> loads = 0;
        auto pool = makePool(8);
        PartsReadAhead read_ahead(pool, makeParts(100, bytes), window, [&](size_t)
        {
            ++loads;
            return nullptr;
        });
        pool.wait();
        return loads.load();
    };

    EXPECT_EQ(loaded_parts(1, {.max_parts = 10, .max_bytes = 1000}), 10);
    EXPECT_EQ(loaded_parts(100, {.max_parts = 10, .max_bytes = 350}), 3);
    /// A part larger than the limit must not stop the read.
    EXPECT_EQ(loaded_parts(1000, {.max_parts = 10, .max_bytes = 350}), 1);
}

/// After the analysis of a part the pool loads the next part behind the window, before the analysis gets there.
/// Without that `start` would still load every part once, but one after another.
TEST(PartsReadAhead, WindowMoves)
{
    static constexpr size_t num_parts = 6;
    static constexpr size_t window = 2;
    auto pool = makePool(window);
    std::vector<std::promise<std::thread::id>> loaded_by(num_parts);

    PartsReadAhead read_ahead(pool, makeParts(num_parts, 1), {.max_parts = window, .max_bytes = 100}, [&](size_t part_index)
    {
        loaded_by[part_index].set_value(std::this_thread::get_id());
        return nullptr;
    });

    for (size_t part_index = 0; part_index + window < num_parts; ++part_index)
    {
        read_ahead.start(part_index);
        read_ahead.finish(part_index);

        auto next = loaded_by[part_index + window].get_future();
        ASSERT_EQ(next.wait_for(std::chrono::seconds(60)), std::future_status::ready) << part_index + window;
        EXPECT_NE(next.get(), std::this_thread::get_id());
    }
}

TEST(PartsReadAhead, RethrowsTheExceptionOfThePart)
{
    auto pool = makePool(2);
    PartsReadAhead read_ahead(pool, makeParts(4, 1), {.max_parts = 4, .max_bytes = 100}, [](size_t part_index) -> std::shared_ptr<const void>
    {
        if (part_index == 2)
            throw std::runtime_error("cannot read part 2");
        return nullptr;
    });

    for (size_t part_index : {0, 1, 3})
    {
        EXPECT_NO_THROW(read_ahead.start(part_index));
        read_ahead.finish(part_index);
    }
    EXPECT_THROW(read_ahead.start(2), std::runtime_error);
}

/// The query stops early: the jobs that have not started do nothing, also those that the pool takes later.
TEST(PartsReadAhead, DoesNotLoadAfterDestruction)
{
    auto pool = makePool(1);
    std::atomic<size_t> loads = 0;
    std::latch started(1);
    std::latch may_finish(1);

    auto read_ahead = std::make_unique<PartsReadAhead>(pool, makeParts(50, 1), PartsReadAhead::Window{.max_parts = 50, .max_bytes = 100}, [&](size_t)
    {
        /// The pool may take more jobs before the destruction.
        if (loads.fetch_add(1) == 0)
            started.count_down();
        may_finish.wait();
        return nullptr;
    });

    started.wait();
    may_finish.count_down();
    read_ahead.reset();

    const size_t loads_before_destruction = loads;
    pool.wait();
    EXPECT_EQ(loads, loads_before_destruction);
}
