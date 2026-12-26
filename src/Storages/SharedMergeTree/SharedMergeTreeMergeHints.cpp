#include <Storages/SharedMergeTree/SharedMergeTreeMergeHints.h>

#include <Common/SipHash.h>
#include <Common/Stopwatch.h>

#include <algorithm>
#include <limits>


namespace DB
{

using SharedMergeTree::Job;

namespace
{

/// Enough for the replica before to read the jobs of the partition and to add its own one.
constexpr UInt64 delay_for_rank_ms = 100;
/// The first replicas can be busy, stopped or gone. After this time, everybody may merge.
constexpr UInt64 delay_for_others_ms = 10'000;
constexpr UInt64 replicas_period_ms = 60'000;
constexpr UInt64 foreign_job_period_ms = 10'000;
constexpr UInt64 nothing_selected_period_ms = 1'000;
constexpr UInt64 min_failure_pause_ms = 1'000;
constexpr UInt64 max_failure_pause_ms = 300'000;
/// The order of the replicas for a partition changes after so many blocks. Most tables have only one partition, and otherwise one
/// replica would do nearly all their merges.
constexpr Int64 blocks_with_same_order = 1'000;

}

UInt64 SharedMergeTreeMergeHints::getTime()
{
    return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
}

bool SharedMergeTreeMergeHints::needsReplicas(UInt64 now) const
{
    std::lock_guard lock(mutex);
    return replicas.empty() || now - replicas_time >= replicas_period_ms;
}

void SharedMergeTreeMergeHints::setReplicas(const String & incarnation_, Strings replicas_, UInt64 now)
{
    std::lock_guard lock(mutex);
    incarnation = incarnation_;
    replicas = std::move(replicas_);
    replicas_time = now;
}

size_t SharedMergeTreeMergeHints::getRank(const String & partition_id, Int64 max_block) const
{
    auto get_weight = [&](const String & name)
    {
        SipHash hash;
        for (const String & value : {incarnation, partition_id, name})
        {
            hash.update(value.size());
            hash.update(value);
        }
        hash.update(max_block / blocks_with_same_order);
        return hash.get64();
    };

    const auto own = get_weight(replica);
    return std::ranges::count_if(replicas, [&](const auto & name) { return name != replica && get_weight(name) > own; });
}

Strings SharedMergeTreeMergeHints::choosePartitions(
    const MapWithMemoryTracking<String, Int64> & partitions, bool only_small_merges, UInt64 max_replicas, UInt64 now)
{
    std::lock_guard lock(mutex);
    if (!only_small_merges)
        std::erase_if(waits, [&](const auto & entry) { return !partitions.contains(entry.first); });
    std::erase_if(postponed_partitions, [&](const auto & entry) { return entry.second <= now; });
    std::erase_if(postponed_parts, [&](const auto & entry) { return entry.second <= now; });
    std::erase_if(failures, [&](const auto & entry) { return entry.second.time + 2 * max_failure_pause_ms <= now; });

    std::vector<std::pair<size_t, String>> chosen;
    for (const auto & [partition_id, max_block] : partitions)
    {
        /// The wait begins after the pause, or all replicas would come at once.
        if (postponed_partitions.contains(partition_id))
            continue;
        const auto rank = getRank(partition_id, max_block);
        auto & wait = waits.emplace(partition_id, Wait{now, rank}).first->second;
        if (rank > wait.rank)
            wait.since = now;
        wait.rank = rank;
        const auto waited = now - wait.since;
        const auto delay = rank < max_replicas ? std::min(rank * delay_for_rank_ms, delay_for_others_ms) : delay_for_others_ms;
        if (!max_replicas || waited >= delay)
            chosen.emplace_back(rank, partition_id);
    }
    std::ranges::sort(chosen);

    Strings res;
    for (auto & [_, partition_id] : chosen)
        res.push_back(std::move(partition_id));
    return res;
}

bool SharedMergeTreeMergeHints::isPostponed(const String & part_name, UInt64 now) const
{
    std::lock_guard lock(mutex);
    const auto it = postponed_parts.find(part_name);
    return it != postponed_parts.end() && now < it->second;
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

void SharedMergeTreeMergeHints::onNothingSelected(const String & partition_id, UInt64 now)
{
    std::lock_guard lock(mutex);
    postponed_partitions[partition_id] = now + nothing_selected_period_ms;
    waits.erase(partition_id);
}

void SharedMergeTreeMergeHints::onConflict(const String & partition_id)
{
    std::lock_guard lock(mutex);
    waits.erase(partition_id);
}

void SharedMergeTreeMergeHints::onJoined()
{
    std::lock_guard lock(mutex);
    waits.clear();
}

}
