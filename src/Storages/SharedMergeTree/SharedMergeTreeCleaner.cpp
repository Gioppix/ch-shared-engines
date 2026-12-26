#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <limits>
#include <random>
#include <tuple>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 cleanup_delay_period_random_add;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window;
    extern const MergeTreeSettingsUInt64 replicated_deduplication_window_seconds;
}

namespace
{

/// After that, a replica gives up the lease, so that the work spreads over the replicas.
constexpr UInt64 max_round_ms = 60 * 1000;
/// A round is much shorter, so a holder that keeps the same lease for that long hangs.
constexpr UInt64 max_lease_ms = 3 * 60 * 1000;
constexpr size_t tokens_in_one_step = 10 * zkutil::MULTI_BATCH_SIZE;

}

void SharedMergeTreeKnownTokens::add(const TokenNode & node)
{
    auto [it, inserted] = nodes.emplace(node.hash, node);
    if (!inserted && it->second.czxid < node.czxid)
        it->second = node;
}

void SharedMergeTreeKnownTokens::remove(const TokenNode & node)
{
    if (auto it = nodes.find(node.hash); it != nodes.end() && it->second.czxid <= node.czxid)
        nodes.erase(it);
}

SharedMergeTreeKnownTokens::TokenNodes SharedMergeTreeKnownTokens::getOld(UInt64 window, UInt64 window_seconds) const
{
    if (nodes.empty())
        return {};

    VectorWithMemoryTracking<const TokenNode *> sorted;
    sorted.reserve(nodes.size());
    for (const auto & [_, node] : nodes)
        sorted.push_back(&node);
    /// By the order of creation and not by the time: after a change of the leader of Keeper, the clock can be behind. Then the new
    /// tokens would look older than the last ones before, and the token of an insert that was just acknowledged could be removed.
    std::ranges::sort(sorted, {}, [](const auto * node) { return std::tie(node->czxid, node->hash); });

    const Int64 last_ctime = sorted.back()->ctime;
    const UInt64 max_age_ms = 1000 * std::min(window_seconds, std::numeric_limits<UInt64>::max() / 1000);
    const size_t beyond_window = sorted.size() - std::min<size_t>(sorted.size(), window);
    TokenNodes result;
    for (size_t i = 0; i < sorted.size(); ++i)
    {
        const Int64 age_ms = last_ctime - sorted[i]->ctime;
        if (i < beyond_window || (age_ms > 0 && static_cast<UInt64>(age_ms) > max_age_ms))
            result.push_back(*sorted[i]);
    }
    return result;
}

SharedMergeTreeCleaner::SharedMergeTreeCleaner(StorageSharedMergeTree & storage_, const StorageID & table_id, const ContextPtr & context)
    : storage(storage_)
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreeCleaner)"))
{
    task = context->getSchedulePool()->createTask(
        table_id, table_id.getFullTableName() + " (SharedMergeTreeCleaner)", [this] { run(); });
}

SharedMergeTreeCleaner::~SharedMergeTreeCleaner()
{
    stop();
}

void SharedMergeTreeCleaner::start()
{
    stopped = false;
    task->activate();
    /// An idle table keeps its tokens, so nothing has to be read for it.
    std::lock_guard lock(mutex);
    if (!tokens.empty())
        scheduleNextRun();
}

void SharedMergeTreeCleaner::stop()
{
    stopped = true;
    task->deactivate();
}

void SharedMergeTreeCleaner::wakeup()
{
    task->schedule();
}

void SharedMergeTreeCleaner::addTokens(const SharedMergeTreeKeeper::TokenHashes & hashes, Int64 czxid, Int64 ctime) noexcept
{
    if (hashes.empty())
        return;

    try
    {
        std::lock_guard lock(mutex);
        /// If memory is short, the next round reads them from Keeper.
        const bool was_complete = std::exchange(is_complete, false);
        for (const auto & hash : hashes)
            tokens.add({hash, czxid, ctime});
        is_complete = was_complete;
        scheduleNextRun();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remember new deduplication tokens");
    }
}

void SharedMergeTreeCleaner::forgetTokens()
{
    std::lock_guard lock(mutex);
    tokens.clear();
    is_complete = false;
    ++generation;
}

void SharedMergeTreeCleaner::scheduleNextRun()
{
    const auto settings = storage.getSettings();
    const UInt64 max_random_ms = 1000 * (*settings)[MergeTreeSetting::cleanup_delay_period_random_add];
    const UInt64 delay_ms = 1000 * std::max<UInt64>(1, (*settings)[MergeTreeSetting::cleanup_delay_period])
        + std::uniform_int_distribution<UInt64>(0, max_random_ms)(thread_local_rng);
    task->scheduleAfter(delay_ms, /*overwrite=*/ false);
}

void SharedMergeTreeCleaner::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeCleaner::run");
    /// `wakeup` starts it again.
    if (isStopped())
        return;

    bool is_done = false;
    try
    {
        if (const auto current = storage.session->tryGetJoined())
            is_done = removeOldTokens(*current);
    }
    catch (...)
    {
        if (isStopped())
            return;
        tryLogCurrentException(log, "Cannot remove old deduplication tokens, will try again");
    }
    if (!is_done)
        scheduleNextRun();
}

void SharedMergeTreeCleaner::checkStopped() const
{
    if (isStopped())
        throw Exception(ErrorCodes::ABORTED, "The cleaning was stopped");
}

bool SharedMergeTreeCleaner::removeOldTokens(const Joined & current)
{
    UInt64 listed_generation = 0;
    bool must_list = false;
    {
        std::lock_guard lock(mutex);
        listed_generation = generation;
        must_list = !is_complete;
    }
    if (must_list)
    {
        const auto listed = current.table->listTokens(*current.keeper, [&](const String & hash)
        {
            std::lock_guard lock(mutex);
            return tokens.contains(hash);
        });
        std::lock_guard lock(mutex);
        if (generation != listed_generation)
            return false;
        for (const auto & node : listed)
            tokens.add(node);
        is_complete = true;
        LOG_DEBUG(log, "Read {} deduplication tokens that were created before", listed.size());
    }

    const auto settings = storage.getSettings();
    TokenNodes old;
    {
        std::lock_guard lock(mutex);
        old = tokens.getOld(
            (*settings)[MergeTreeSetting::replicated_deduplication_window],
            (*settings)[MergeTreeSetting::replicated_deduplication_window_seconds]);
    }
    old = findExisting(current, std::move(old));
    if (old.empty())
        return true;

    checkStopped();
    const auto lease = takeLease(current);
    if (!lease)
        return false;
    SCOPE_EXIT({
        try
        {
            current.table->removeLease(*current.keeper, current.epoch, *lease);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot give up the lease on cleaning");
        }
    });

    const Stopwatch watch;
    for (size_t start = 0; start < old.size(); start += tokens_in_one_step)
    {
        if (watch.elapsedMilliseconds() >= max_round_ms)
            return false;
        const TokenNodes nodes(old.begin() + start, old.begin() + std::min(start + tokens_in_one_step, old.size()));
        if (!current.table->removeTokens(*current.keeper, current.epoch, *lease, nodes, [this] { checkStopped(); }))
            return false;
        std::lock_guard lock(mutex);
        for (const auto & node : nodes)
            tokens.remove(node);
    }
    LOG_DEBUG(log, "Removed {} old deduplication tokens", old.size());
    return true;
}

SharedMergeTreeCleaner::TokenNodes SharedMergeTreeCleaner::findExisting(const Joined & current, TokenNodes nodes)
{
    if (nodes.empty())
        return nodes;

    SharedMergeTreeKeeper::TokenHashes hashes;
    hashes.reserve(nodes.size());
    for (const auto & node : nodes)
        hashes.push_back(node.hash);
    UnorderedMapWithMemoryTracking<String, SharedMergeTreeKeeper::TokenNode> existing;
    for (auto & node : current.table->readTokenNodes(*current.keeper, hashes))
        existing.emplace(node.hash, node);

    std::lock_guard lock(mutex);
    std::erase_if(nodes, [&](const auto & node)
    {
        const auto it = existing.find(node.hash);
        if (it != existing.end() && it->second.czxid == node.czxid)
            return false;
        tokens.remove(node);
        /// An insert has replaced it because its rows were removed.
        if (it != existing.end())
            tokens.add(it->second);
        return true;
    });
    return nodes;
}

std::optional<SharedMergeTreeCleaner::Lease> SharedMergeTreeCleaner::takeLease(const Joined & current)
{
    auto request = SharedMergeTreeKeeperBackoff::get(*current.keeper)->tryStart();
    if (request.remainingPauseMs())
        return {};

    std::optional<Lease> lease;
    request.run([&]
    {
        lease = current.table->takeLease(*current.keeper, current.epoch);
        return lease && lease->is_own;
    });
    if (!lease)
        return {};
    if (lease->is_own)
    {
        observed_lease.reset();
        return lease;
    }

    const auto session_id = current.keeper->getClientID();
    if (!observed_lease || observed_lease->czxid != lease->czxid || observed_lease->session_id != session_id)
        observed_lease = ObservedLease{lease->czxid, session_id};
    else if (observed_lease->watch.elapsedMilliseconds() >= max_lease_ms)
    {
        LOG_WARNING(log, "Another replica has held the lease on cleaning for {} ms, so it is taken away", observed_lease->watch.elapsedMilliseconds());
        current.table->removeLease(*current.keeper, current.epoch, *lease);
        observed_lease.reset();
    }
    return {};
}

}
