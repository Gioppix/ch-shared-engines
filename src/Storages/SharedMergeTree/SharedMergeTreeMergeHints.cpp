#include <Storages/SharedMergeTree/SharedMergeTreeMergeHints.h>

#include <Common/Stopwatch.h>

#include <algorithm>
#include <limits>


namespace DB
{

using SharedMergeTree::Job;

namespace
{

constexpr UInt64 foreign_job_period_ms = 10'000;
constexpr UInt64 nothing_selected_period_ms = 1'000;
constexpr UInt64 min_failure_pause_ms = 1'000;
constexpr UInt64 max_failure_pause_ms = 300'000;

}

UInt64 SharedMergeTreeMergeHints::getTime()
{
    return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
}

void SharedMergeTreeMergeHints::removeExpired(UInt64 now)
{
    std::lock_guard lock(mutex);
    for (auto & partitions : postponed_partitions)
        std::erase_if(partitions, [&](const auto & entry) { return entry.second <= now; });
    std::erase_if(postponed_parts, [&](const auto & entry) { return entry.second <= now; });
    std::erase_if(failures, [&](const auto & entry) { return entry.second.time + 2 * max_failure_pause_ms <= now; });
}

bool SharedMergeTreeMergeHints::isPostponed(const String & part_name, UInt64 now) const
{
    std::lock_guard lock(mutex);
    const auto it = postponed_parts.find(part_name);
    return it != postponed_parts.end() && now < it->second;
}

bool SharedMergeTreeMergeHints::isPartitionPostponed(const String & partition_id, UInt64 now, Work work) const
{
    std::lock_guard lock(mutex);
    const auto & partitions = postponed_partitions[static_cast<size_t>(work)];
    const auto it = partitions.find(partition_id);
    return it != partitions.end() && now < it->second;
}

bool SharedMergeTreeMergeHints::hasPostponed(UInt64 now) const
{
    std::lock_guard lock(mutex);
    auto ends_later = [&](const auto & entry) { return now < entry.second && entry.second != std::numeric_limits<UInt64>::max(); };
    return std::ranges::any_of(postponed_parts, ends_later)
        || std::ranges::any_of(postponed_partitions, [&](const auto & partitions) { return std::ranges::any_of(partitions, ends_later); });
}

void SharedMergeTreeMergeHints::postpone(const Job & job, UInt64 until)
{
    for (const auto & input : job.inputs)
    {
        auto & current = postponed_parts[input];
        current = std::max(current, until);
    }
}

void SharedMergeTreeMergeHints::onListedJob(const Job & job, UInt64 now)
{
    std::lock_guard lock(mutex);
    postpone(job, now + foreign_job_period_ms);
}

void SharedMergeTreeMergeHints::onStarted(const Job & job)
{
    std::lock_guard lock(mutex);
    postpone(job, std::numeric_limits<UInt64>::max());
}

void SharedMergeTreeMergeHints::onCommitted(const Job & job, UInt64 now)
{
    std::lock_guard lock(mutex);
    for (const auto & input : job.inputs)
        if (auto it = postponed_parts.find(input); it != postponed_parts.end())
            it->second = now + foreign_job_period_ms;
}

void SharedMergeTreeMergeHints::onStopped(const Job & job)
{
    std::lock_guard lock(mutex);
    for (const auto & input : job.inputs)
        postponed_parts.erase(input);
}

void SharedMergeTreeMergeHints::onFailed(const Job & job, UInt64 now)
{
    std::lock_guard lock(mutex);
    auto & failure = failures[job.target];
    const auto pause = std::min(max_failure_pause_ms, min_failure_pause_ms << std::min<size_t>(failure.count, 20));
    ++failure.count;
    failure.time = now;
    for (const auto & input : job.inputs)
        postponed_parts[input] = now + pause;
}

void SharedMergeTreeMergeHints::onNothingSelected(const String & partition_id, UInt64 now, Work work)
{
    std::lock_guard lock(mutex);
    postponed_partitions[static_cast<size_t>(work)][partition_id] = now + nothing_selected_period_ms;
}

}
