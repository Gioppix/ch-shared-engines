#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>

#include <Core/BackgroundSchedulePool.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/removeObjects.h>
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
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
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
constexpr size_t entries_in_one_step = 1000;
/// The limit of S3 for one request.
constexpr size_t objects_in_one_step = 1000;
/// So that the time in milliseconds cannot overflow.
constexpr Int64 max_lifetime_seconds = 100LL * 365 * 24 * 3600;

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
    {
        std::lock_guard lock(mutex);
        is_round_requested = true;
    }
    task->schedule();
}

void SharedMergeTreeCleaner::onEntry(const SharedMergeTreeKeeper::TokenHashes & new_tokens, Int64 czxid, Int64 ctime) noexcept
{
    try
    {
        /// First, because the entry itself has to go one day, too.
        scheduleNextRun();
        if (new_tokens.empty())
            return;

        std::lock_guard lock(mutex);
        /// If memory is short, the next round reads them from Keeper.
        const bool was_complete = std::exchange(is_complete, false);
        for (const auto & hash : new_tokens)
            tokens.add({hash, czxid, ctime});
        is_complete = was_complete;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remember new deduplication tokens");
    }
}

void SharedMergeTreeCleaner::onNewEpoch()
{
    std::lock_guard lock(mutex);
    tokens.clear();
    is_complete = false;
    ++generation;
    /// The table can have garbage that nobody has removed yet.
    scheduleNextRun();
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

    const auto current = storage.session->tryGetJoined();
    bool is_done = current != nullptr;
    auto run_step = [&](const char * what, auto && step)
    {
        if (!current || isStopped())
            return;
        try
        {
            is_done &= step();
        }
        catch (...)
        {
            is_done = false;
            if (!isStopped())
                tryLogCurrentException(log, fmt::format("Cannot remove {}, will try again", what));
        }
    };
    /// Each on its own, so that a problem with one of them does not hold back the other.
    run_step("old deduplication tokens", [&] { return removeOldTokens(*current); });
    run_step("unused parts", [&] { return removeGarbage(*current); });
    if (!is_done)
        scheduleNextRun();
}

void SharedMergeTreeCleaner::checkStopped() const
{
    if (isStopped())
        throw Exception(ErrorCodes::ABORTED, "The cleaning was stopped");
}

bool SharedMergeTreeCleaner::removeGarbage(const Joined & current)
{
    auto & keeper = *current.keeper;
    const auto & table = *current.table;

    checkStopped();
    /// Before anything is read, because the entries can be large, and one replica is enough for that.
    const auto lease = takeLease(current);
    if (!lease)
    {
        /// While Keeper is short of memory, nobody can take the lease. These requests only remove, so they help.
        if (SharedMergeTreeKeeperBackoff::get(keeper)->tryStart().remainingPauseMs())
        {
            holding.holds_all = true;
            table.removeEntries(keeper, current.epoch, table.findGarbage(keeper, current.epoch, entries_in_one_step, holding).empty_entries);
        }
        return false;
    }
    SCOPE_EXIT({ giveUpLease(current, *lease); });

    /// By the clock of Keeper alone, so the one of this server does not matter.
    const Int64 lifetime_seconds = (*storage.getSettings())[MergeTreeSetting::old_parts_lifetime].totalSeconds();
    holding.max_ctime = lease->ctime - 1000 * std::min(lifetime_seconds, max_lifetime_seconds);

    const Stopwatch watch;
    size_t removed_entries = 0;
    size_t removed_parts = 0;
    SCOPE_EXIT({
        if (removed_entries)
            LOG_DEBUG(log, "Removed {} entries of the log and {} parts", removed_entries, removed_parts);
    });
    while (true)
    {
        holding.holds_all = !SharedMergeTree::isObjectDeletionEnabled();
        const auto found = table.findGarbage(keeper, current.epoch, entries_in_one_step, holding);
        if (holding.holds_all && found.newly_held)
            LOG_WARNING(log, "The server setting `shared_merge_tree_delete_objects` has switched off the deletion of objects, "
                "so {} entries of the log have to stay", found.held);
        if (found.garbage.empty() && found.empty_entries.empty())
        {
            /// There can be others behind them.
            if (found.newly_held && watch.elapsedMilliseconds() < max_round_ms)
            {
                checkStopped();
                continue;
            }
            if (found.is_newest_garbage)
                appendEmptyEntry(current, found.newest_entry);
            return found.is_finished;
        }

        table.removeEntries(keeper, current.epoch, found.empty_entries);
        removed_entries += found.empty_entries.size();

        bool has_failed = false;
        for (const auto & garbage : found.garbage)
        {
            if (watch.elapsedMilliseconds() >= max_round_ms)
                return false;
            const auto outcome = removeGarbage(current, *lease, garbage);
            if (outcome == Outcome::Stop)
                return false;
            if (outcome == Outcome::Failed)
            {
                has_failed = true;
                continue;
            }
            ++removed_entries;
            removed_parts += garbage.parts.size();
        }
        checkStopped();
        if (has_failed || watch.elapsedMilliseconds() >= max_round_ms)
            return false;
    }
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::removeGarbage(const Joined & current, const Lease & lease, const Garbage & garbage)
{
    while (true)
    {
        checkStopped();
        if (!SharedMergeTree::isObjectDeletionEnabled())
            return Outcome::Stop;
        std::optional<SharedMergeTreeKeeper::CleaningPlan> plan;
        if (!tryWrite(current, [&]
            {
                plan = current.table->beginCleaning(*current.keeper, current.epoch, garbage);
                return plan && plan->has_changed_list;
            }))
            return Outcome::Stop;
        /// Another cleaner has finished it.
        if (!plan)
            return Outcome::Done;

        if (const auto outcome = deleteObjects(current, lease, plan->unreferenced); outcome != Outcome::Done)
            return outcome;

        bool is_finished = false;
        if (!tryWrite(current, [&]
            {
                is_finished = current.table->finishCleaning(*current.keeper, current.epoch, *plan);
                return is_finished;
            }))
            return Outcome::Stop;
        if (is_finished)
            return Outcome::Done;
        /// Another cleaner has changed the list. The parts are divided again, and to delete an object twice does no harm.
    }
}

SharedMergeTreeCleaner::Outcome SharedMergeTreeCleaner::deleteObjects(const Joined & current, const Lease & lease, const RemovedParts & parts)
{
    const auto & marker = current.table->getMarker();
    const auto object_storage = storage.overlay_disk->getObjectStorage();
    StoredObjects objects;
    /// The object with the highest number can be the manifest, which names all others of its part. So it goes when they are gone.
    StoredObjects last_objects;

    auto delete_step = [&](StoredObjects & step)
    {
        if (step.empty())
            return Outcome::Done;
        checkStopped();
        if (!SharedMergeTree::isObjectDeletionEnabled())
            return Outcome::Stop;
        /// Not for safety: whoever has taken the lease away does the same work.
        if (!current.table->isLeaseHeld(*current.keeper, lease))
            return Outcome::Stop;
        try
        {
            const auto removed = SharedMergeTree::removeObjects(object_storage, step);
            if (removed.size() != step.size())
            {
                LOG_WARNING(log, "The object storage has deleted only {} of {} objects, will try again. The first one of them is {}",
                    removed.size(), step.size(), step.front().remote_path);
                return Outcome::Failed;
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot delete {} objects, will try again. The first one of them is {}",
                step.size(), step.front().remote_path));
            return Outcome::Failed;
        }
        step.clear();
        return Outcome::Done;
    };

    for (const auto & part : parts)
    {
        const auto id = SharedMergeTree::AttemptID::parse(part.uid);
        for (UInt64 number = 0; number < part.own_blobs; ++number)
        {
            auto & target = number + 1 == part.own_blobs ? last_objects : objects;
            target.emplace_back(storage.getObjectPath(id.blobKey(marker.incarnation, marker.shards, number)));
            if (objects.size() < objects_in_one_step)
                continue;
            if (const auto outcome = delete_step(objects); outcome != Outcome::Done)
                return outcome;
        }
    }
    if (const auto outcome = delete_step(objects); outcome != Outcome::Done)
        return outcome;

    for (size_t start = 0; start < last_objects.size(); start += objects_in_one_step)
    {
        StoredObjects step(
            last_objects.begin() + start, last_objects.begin() + std::min(start + objects_in_one_step, last_objects.size()));
        if (const auto outcome = delete_step(step); outcome != Outcome::Done)
            return outcome;
    }
    return Outcome::Done;
}

void SharedMergeTreeCleaner::appendEmptyEntry(const Joined & current, Int64 newest_entry)
{
    SharedMergeTree::LogEntry entry;
    entry.type = "empty";
    entry.epoch = current.epoch.epoch;
    entry.id = storage.session->makeFence(current).toString();
    entry.resolved = current.attempts->getResolved();
    entry.replica = storage.zookeeper_info.replica_name;
    entry.created = time(nullptr);
    tryWrite(current, [&]
    {
        current.table->appendEmptyEntry(*current.keeper, current.epoch, entry, newest_entry);
        return true;
    });
}

bool SharedMergeTreeCleaner::removeOldTokens(const Joined & current)
{
    UInt64 listed_generation = 0;
    bool must_list = false;
    {
        std::lock_guard lock(mutex);
        /// No insert since this epoch has begun. An idle table keeps its tokens, so they do not have to be read, unless somebody asks.
        if (tokens.empty() && !is_round_requested)
            return true;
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
        is_round_requested = false;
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
    SCOPE_EXIT({ giveUpLease(current, *lease); });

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

bool SharedMergeTreeCleaner::tryWrite(const Joined & current, const std::function<bool()> & send)
{
    auto request = SharedMergeTreeKeeperBackoff::get(*current.keeper)->tryStart();
    if (request.remainingPauseMs())
        return false;
    request.run(send);
    return true;
}

void SharedMergeTreeCleaner::giveUpLease(const Joined & current, const Lease & lease) noexcept
{
    try
    {
        current.table->removeLease(*current.keeper, current.epoch, lease);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot give up the lease on cleaning");
    }
}

std::optional<SharedMergeTreeCleaner::Lease> SharedMergeTreeCleaner::takeLease(const Joined & current)
{
    std::optional<Lease> lease;
    tryWrite(current, [&]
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
