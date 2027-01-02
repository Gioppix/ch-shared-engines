#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTablesCleaner.h>

#include <Core/BackgroundSchedulePool.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryRight.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSignOfLife.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <filesystem>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int S3_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace FailPoints
{
    extern const char smt_another_root_is_silent[];
    extern const char smt_drop_table_throw_before_cleanup[];
    extern const char smt_dropped_table_pause_before_delete[];
    extern const char smt_dropped_table_throw_after_chain[];
    extern const char smt_dropped_table_throw_after_index[];
    extern const char smt_dropped_table_throw_after_marker[];
    extern const char smt_dropped_tables_have_no_lifetime[];
}

using namespace SharedMergeTree;

namespace
{

std::atomic<UInt64> lifetime_seconds = 24 * 60 * 60;

/// So that a time in milliseconds cannot overflow.
constexpr UInt64 max_lifetime_seconds = 100ULL * 365 * 24 * 3600;
/// An upload that was sent before the drop can arrive late. So the registration stays for so many further lifetimes, and for at least a
/// day, because how late an upload can be does not depend on the setting.
constexpr UInt64 quiet_lifetimes = 7;
constexpr UInt64 min_quiet_ms = 24ULL * 3600 * 1000;
/// Usually the server that has dropped the table removes its records itself.
constexpr Int64 max_wait_for_records_ms = 60 * 1000;
constexpr UInt64 min_period_ms = 10 * 1000;
constexpr UInt64 max_period_ms = 3600 * 1000;
/// Each look lists all shards.
constexpr UInt64 min_wait_after_look_ms = 3600 * 1000;
constexpr UInt64 renew_lease_ms = 60 * 1000;
/// The next one is written in so much time, after a new session begins.
constexpr UInt64 wait_for_mark_ms = 30 * 1000;
/// Only then a table that another root has dropped is deleted for good in its place. Nothing depends on this time, because nobody can use the
/// objects of a dropped table. It gives the other side the chance to come back and to stop its own deletion.
constexpr UInt64 min_silence_of_another_root_ms = 7ULL * 24 * 3600 * 1000;
/// Not more than one request can delete.
constexpr size_t objects_in_one_step = 1000;

}

class SharedMergeTreeDroppedTablesCleaner::Worker
{
public:
    Worker(
        const ContextPtr & context_, const Location & location_, const ObjectStoragePtr & object_storage_,
        std::shared_ptr<SharedMergeTreeMarks> marks_)
        : context(context_->getGlobalContext())
        , location(location_)
        , marks(std::move(marks_))
        , storage_with_caches(object_storage_)
        , object_storage(object_storage_)
        , prefix((std::filesystem::path(location.prefix) / "").string())
        , holder(getRandomHolder())
        , log(getLogger("SharedMergeTreeDroppedTablesCleaner"))
    {
        while (auto underlying = object_storage->getUnderlying())
            object_storage = std::move(underlying);
        task = context->getSchedulePool()->createTask(
            StorageID::createEmpty(), "SharedMergeTreeDroppedTablesCleaner", [this] { run(); });
        task->activateAndSchedule();
    }

    void wakeup() { task->schedule(); }

    /// Does not wait. The request that is under way is the last one.
    void beginToStop() { stopped = true; }

    void stop()
    {
        beginToStop();
        task->deactivate();
    }

    String getLastError(const String & incarnation) const
    {
        std::lock_guard lock(mutex);
        const auto it = errors.find(incarnation);
        return it == errors.end() ? String() : it->second;
    }

private:
    using Lease = SharedMergeTreeDroppedTable::Lease;

    struct HeldLease
    {
        Lease lease;
        Stopwatch watch{};
    };

    struct Times
    {
        UInt64 lifetime_ms;
        UInt64 quiet_ms;
        UInt64 wait_after_look_ms;
        UInt64 period_ms;
        UInt64 silence_ms;

        bool operator==(const Times &) const = default;
    };

    static Times getTimes()
    {
        UInt64 silence_ms = min_silence_of_another_root_ms;
        fiu_do_on(FailPoints::smt_another_root_is_silent, { silence_ms = 0; });
        const Times without_waiting{.lifetime_ms = 0, .quiet_ms = 0, .wait_after_look_ms = 0, .period_ms = 1000, .silence_ms = silence_ms};
        fiu_do_on(FailPoints::smt_dropped_tables_have_no_lifetime, { return without_waiting; });
        const UInt64 lifetime_ms = 1000 * SharedMergeTreeDroppedTablesCleaner::getLifetime();
        return {
            .lifetime_ms = lifetime_ms,
            .quiet_ms = std::max(quiet_lifetimes * lifetime_ms, min_quiet_ms),
            .wait_after_look_ms = std::max(lifetime_ms, min_wait_after_look_ms),
            .period_ms = std::clamp(lifetime_ms / 24, min_period_ms, max_period_ms),
            .silence_ms = silence_ms};
    }

    struct Recovery
    {
        /// Only if the table had recovery.
        RecoveryRight right{};
        bool has_recovery = false;
        bool has_table = false;
        VectorWithMemoryTracking<String> chain{};
        VectorWithMemoryTracking<String> attempts{};
    };

    struct Waiting
    {
        Times times;
        UInt64 wait_ms;
        Stopwatch watch{};

        /// Another lifetime counts at once.
        bool isTooEarly() const { return times == getTimes() && watch.elapsedMilliseconds() < wait_ms; }
    };

    static String getRandomHolder()
    {
        auto result = toString(UUIDHelpers::generateV4());
        std::erase(result, '-');
        return result;
    }

    void checkStopped() const
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The server is shutting down");
    }

    [[noreturn]] static void throwDeletionIsDisabled()
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The server setting `shared_merge_tree_delete_objects` has switched off the deletion of objects");
    }

    static void checkDeletionIsEnabled()
    {
        if (!isObjectDeletionEnabled())
            throwDeletionIsDisabled();
    }

    void run()
    {
        auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeDroppedTablesCleaner::run");
        if (stopped)
            return;
        waits_for_mark = false;
        try
        {
            /// Otherwise the server could not stop for as long as the object storage does not answer.
            const ThreadGroupSwitcher switcher(
                SharedMergeTreeRecovery::makeStoppableGroup(context, [this] { checkStopped(); }),
                ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
            current_keeper = context->getDefaultOrAuxiliaryZooKeeper(location.zookeeper_name);
            const auto keeper = current_keeper;
            const auto incarnations = SharedMergeTreeDroppedTable::list(*keeper, location.root);
            auto is_gone = [&](const auto & entry) { return std::ranges::find(incarnations, entry.first) == incarnations.end(); };
            std::erase_if(waiting, is_gone);
            {
                std::lock_guard lock(mutex);
                std::erase_if(errors, is_gone);
            }
            for (const auto & incarnation : incarnations)
            {
                if (stopped)
                    return;
                if (const auto it = waiting.find(incarnation); it != waiting.end() && it->second.isTooEarly())
                    continue;
                waiting.erase(incarnation);
                String error;
                try
                {
                    error = process(*keeper, incarnation);
                }
                catch (...)
                {
                    if (stopped)
                        return;
                    error = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
                    tryLogCurrentException(log, fmt::format("Cannot delete the objects of the dropped table {}, will try again", incarnation));
                    /// The others would fail for the same reason.
                    if (keeper->expired())
                        break;
                }
                std::lock_guard lock(mutex);
                if (error.empty())
                    errors.erase(incarnation);
                else
                    errors[incarnation] = std::move(error);
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot read the list of dropped tables, will try again");
        }
        current_keeper.reset();
        const UInt64 period_ms = getTimes().period_ms;
        task->scheduleAfter(waits_for_mark ? std::min(period_ms, wait_for_mark_ms) : period_ms);
    }

    /// Throws if nothing proves that Keeper has everything that it had confirmed before. An older copy can lack references to the objects of the
    /// table, or that it was recovered.
    void checkMarks(const String & root_id, bool has_recovery)
    {
        const auto objects = getObjects(fmt::format("recovery_cross/{}/", root_id));
        auto comparison = marks->compareSometimes(current_keeper, objects);
        /// A version without marks can have dropped the table, and no other table with recovery is in use here since then. So nobody else begins.
        if (comparison.age == SharedMergeTreeMarks::Age::NoMarks && has_recovery)
        {
            marks->write(current_keeper, objects);
            comparison = marks->compare(current_keeper, objects);
        }
        waits_for_mark |= comparison.age == SharedMergeTreeMarks::Age::Unknown;
        if (const auto obstacle = SharedMergeTreeMarks::findObstacle(comparison, has_recovery))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{}", *obstacle);
    }

    /// Why the objects of a table that another root has dropped have to stay for now.
    std::optional<String> findSignOfAnotherRoot(const String & incarnation, const String & other_root_id, const Times & times) const
    {
        if (!times.silence_ms)
            return {};
        const auto last_sign = SharedMergeTreeSignOfLife::findLastSign(getObjects(fmt::format("recovery_cross/{}/", other_root_id)));
        if (!last_sign)
            return fmt::format("The table was dropped under the root with the id {}, which has left no sign of life in the object storage. "
                "So nobody knows whether it is still there, and the data stays", other_root_id);
        const Int64 silence_s = getRecoveryObjects(incarnation).getStorageTime() - *last_sign;
        const Int64 min_silence_s = static_cast<Int64>(times.silence_ms / 1000);
        if (silence_s >= min_silence_s)
            return {};
        return fmt::format("The table was dropped under the root with the id {}, whose last sign of life is {} seconds old. "
            "Its data is deleted only after {} seconds without one", other_root_id, silence_s, min_silence_s);
    }

    /// Returns why the objects stay, if that is no error.
    String process(zkutil::ZooKeeper & keeper, const String & incarnation)
    {
        String data;
        Coordination::Stat stat;
        if (!keeper.tryGet(SharedMergeTreeDroppedTable::listPath(location.root) + "/" + incarnation, data, &stat))
            return {};
        const auto registry = parseRecord<RegistryEntry>(data);
        /// Its objects are somewhere else, so this is the matter of the servers that have such a disk.
        if (registry.endpoint != location.endpoint || registry.bucket != location.bucket || registry.prefix != location.prefix)
            return {};

        const auto root_id = parseRecord<RootID>(keeper.get(location.root + "/id")).root_id;
        const SharedMergeTreeDroppedTable table(location.root, root_id, incarnation, registry, stat);
        const auto lease = table.takeLease(keeper, holder);
        if (!lease || !lease->is_own)
            return {};
        HeldLease held{*lease};
        bool is_removed = false;
        SCOPE_EXIT({
            if (is_removed)
                return;
            try
            {
                table.removeLease(keeper, held.lease);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot give up the lease on a dropped table");
            }
        });

        /// By the clock of Keeper alone. If it has gone back, the table is young.
        const Int64 age_ms = lease->ctime - table.getDropTime();
        const auto times = getTimes();
        const Int64 lifetime_ms = static_cast<Int64>(times.lifetime_ms);
        /// Nothing can happen before, so do not ask Keeper about each of many tables in every round.
        auto wait = [&](UInt64 wait_ms) { waiting.insert_or_assign(incarnation, Waiting{times, wait_ms}); };
        if (table.isRecordLeft(keeper))
        {
            /// The next round looks again.
            if (age_ms < std::min(max_wait_for_records_ms, lifetime_ms))
                return {};
            finishDrop(keeper, table, root_id);
        }
        if (age_ms < lifetime_ms)
        {
            wait(static_cast<UInt64>(std::min(lifetime_ms - age_ms, lifetime_ms)));
            return {};
        }

        /// Also if there is nothing to delete, so that `last_error` has the reason why the table stays.
        auto recovery = checkRecovery(registry, root_id, /*can_decide=*/ registry.foreign.has_value());
        checkMarks(root_id, recovery.has_recovery);
        if (recovery.has_recovery && !recovery.right.is_deleted && !recovery.right.successor && !recovery.right.is_lost_attempt)
        {
            /// From here on nobody can bring the table back.
            checkDeletionIsEnabled();
            AfterDrop decision{.decision = "deleted", .root_id = recovery.right.owner, .successor = {}, .extensions = {}};
            if (recovery.right.is_dropped_by_another_root)
            {
                /// Directly before the decision.
                if (auto reason = findSignOfAnotherRoot(incarnation, recovery.right.owner, times))
                {
                    wait(max_period_ms);
                    return std::move(*reason);
                }
                LOG_INFO(log, "Nobody can bring back the table {} at {} any more, which was dropped under the root with the id {}",
                    incarnation, registry.table_path, recovery.right.owner);
                /// Every version reads the other key and expects there the root that has dropped the table. This one is for whoever looks for lost data.
                decision.extensions.push_back("x-written by: " + root_id);
            }
            getRecoveryObjects(incarnation).writeOnce(after_drop_name, decision);
            /// Somebody can have brought it back a moment ago.
            recovery = checkRecovery(registry, root_id);
        }
        table.checkIsKnown(keeper, recovery.right.last_incarnation);
        const bool has_attempts = registerRelatives(keeper, table, recovery);

        /// What is left after that belongs to other tables, too, or is an upload that arrives late.
        if (deleteObjects(keeper, table, root_id, recovery, held) || has_attempts || age_ms < lifetime_ms + static_cast<Int64>(times.quiet_ms))
        {
            wait(times.wait_after_look_ms);
            return {};
        }
        /// Nothing is left. The registration goes last: without it nobody would look for the other objects any more.
        checkDeletionIsEnabled();
        checkMarks(root_id, recovery.has_recovery);
        /// A table without parts had no batch that has proven it, and a living one needs these objects.
        table.checkIsDropped(keeper);
        removeRecoveryObjects(registry, root_id);
        is_removed = table.remove(keeper, held.lease);
        if (is_removed)
            LOG_INFO(log, "All objects of the dropped table {} at {} are deleted", incarnation, registry.table_path);
        return {};
    }

    /// The server that has dropped the table does this itself, unless it has stopped in the middle.
    void finishDrop(zkutil::ZooKeeper & keeper, const SharedMergeTreeDroppedTable & table, const String & root_id)
    {
        const auto & registry = table.getRegistry();
        const auto check_cancelled = [this] { checkStopped(); };
        const auto opened = SharedMergeTreeKeeper::tryOpen(keeper, registry.table_path, location.root, /*replica=*/ {}, check_cancelled);
        if (opened.error)
            std::rethrow_exception(opened.error);
        /// Somebody else was faster, and the path can belong to another table by now.
        if (opened.state != SharedMergeTreeKeeper::OpenState::Dropping || opened.table->getMarker().incarnation != registry.incarnation)
            return;
        LOG_INFO(log, "Finishing the drop of the table {} at {}", registry.incarnation, registry.table_path);
        /// It writes that the table was dropped, and removes its references to objects of others.
        checkMarks(root_id, opened.table->hasRecovery());
        if (opened.table->hasRecovery())
        {
            /// The records have to be in the object storage before they go from Keeper. `end` is written after them, and decides whose they are.
            if (!checkEnd(registry))
            {
                checkTableObject(registry);
                const auto reason = SharedMergeTreeRecovery::writeEndOfDroppedTable(
                    keeper, *opened.table, opened.marker_czxid, getRecoveryObjects(registry.incarnation),
                    /*find_older_keeper=*/ [] { return std::optional<String>(); }, check_cancelled);
                if (!checkEnd(registry))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The dropped table {} {}, so its records stay",
                        registry.incarnation, reason.value_or("has no end any more"));
            }
        }
        else
            checkRecovery(registry, registry.root_id);
        fiu_do_on(FailPoints::smt_drop_table_throw_before_cleanup,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before the nodes of a dropped table are removed");
        });
        table.finishDrop(keeper, check_cancelled);
    }

    /// Two services can have the same names, and nobody would find what is written into the wrong one.
    void checkTableObject(const RegistryEntry & registry) const
    {
        const auto object = getRecoveryObjects(registry.incarnation).tryRead<TableObject>("table", /*is_expected=*/ true);
        if (!object || object->incarnation != registry.incarnation || object->table_path != registry.table_path || object->root != location.root
            || object->root_id != registry.root_id || object->shards != registry.shards)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The object {}recovery/{}/table is missing or describes another table than the dropped one at {}, so its records stay in Keeper",
                prefix, registry.incarnation, registry.table_path);
    }

    /// Registers what belongs to the dropped table, and what nobody else cleans: the attempts to recover it that have lost, and the tables from
    /// which it was recovered, if it was not released before. Returns whether an attempt still has objects, because without this
    /// registration nobody would find it any more.
    bool registerRelatives(zkutil::ZooKeeper & keeper, const SharedMergeTreeDroppedTable & table, const Recovery & recovery) const
    {
        const auto & registry = table.getRegistry();
        const auto objects = getRecoveryObjects(registry.incarnation);
        VectorWithMemoryTracking<RegistryEntry> others;
        /// One without objects was cleaned already, or it has stopped before it wrote anything.
        auto add_if_left = [&](const String & incarnation, const String & root_id, UInt64 shards)
        {
            checkStopped();
            if (!hasObjects(incarnation, shards))
                return false;
            auto other = registry;
            other.incarnation = incarnation;
            other.root_id = root_id;
            other.shards = shards;
            other.foreign = 1;
            other.returnable = {};
            other.extensions.clear();
            others.push_back(std::move(other));
            return true;
        };

        bool has_attempts = false;
        for (const auto & attempt : recovery.attempts)
        {
            if (attempt == recovery.right.successor)
                continue;
            if (const auto root = objects.tryRead<RecoveryAttempt>(getRecoveryAttemptName(attempt)))
                has_attempts |= add_if_left(attempt, root->root_id, registry.shards);
        }
        if (recovery.right.is_deleted)
            if (const auto record = objects.tryRead<Predecessors>("predecessors"))
                for (const auto & predecessor : record->predecessors)
                    add_if_left(predecessor.incarnation, predecessor.root_id, predecessor.shards);
        table.registerOthers(keeper, others);
        return has_attempts;
    }

    bool hasObjects(const String & incarnation, UInt64 shards) const
    {
        if (getRecoveryObjects(incarnation).tryRead<TableObject>("table"))
            return true;
        for (UInt64 shard = 0; shard < shards; ++shard)
            if (object_storage->iterate(
                    fmt::format("{}{:02x}/{}/", prefix, shard, incarnation), /*max_keys=*/ 1, /*with_tags=*/ false, /*start_after=*/ {})->isValid())
                return true;
        return false;
    }

    /// Returns whether there were any.
    bool deleteObjects(
        zkutil::ZooKeeper & keeper, const SharedMergeTreeDroppedTable & table, const String & root_id, Recovery & recovery, HeldLease & held)
    {
        const auto & registry = table.getRegistry();
        SetWithMemoryTracking<String> given_up;
        auto has_given_up = [&](const String & other, bool is_registered)
        {
            if (!given_up.contains(other) && hasGivenUpReferences(other, is_registered, get_recovery_objects))
                given_up.insert(other);
            return given_up.contains(other);
        };
        size_t found = 0;
        size_t deleted = 0;
        String foreign;
        MapWithMemoryTracking<String, StoredObjects> batch;
        size_t batch_size = 0;
        auto delete_batch = [&]
        {
            if (batch.empty())
                return;
            checkStopped();
            checkDeletionIsEnabled();
            if (held.watch.elapsedMilliseconds() >= renew_lease_ms)
            {
                const auto renewed = table.renewLease(keeper, holder, held.lease);
                if (!renewed || !renewed->is_own)
                    throw Exception(ErrorCodes::ABORTED, "Another server looks after the dropped table {} now", registry.incarnation);
                held = HeldLease{*renewed};
            }

            /// Before the reads below, because the proof is about the whole session.
            checkMarks(root_id, recovery.has_recovery);
            SharedMergeTreeDroppedTable::UIDs uids;
            for (const auto & [uid, _] : batch)
                uids.insert(uid);
            const auto last_incarnation = recovery.right.last_incarnation;
            const auto unused = table.findUnused(keeper, uids, has_given_up, last_incarnation);
            /// After the last read from Keeper, because these objects decide who may delete. With recovery, the ones that are never deleted
            /// are enough. Without it, only a new list can show that nobody has recovered the table nevertheless.
            if (recovery.has_recovery)
                recovery.right = checkRight(registry, root_id);
            else
                recovery = checkRecovery(registry, root_id);
            if (recovery.right.last_incarnation && recovery.right.last_incarnation != last_incarnation)
                throw Exception(ErrorCodes::ABORTED, "The dropped table {} was recovered as {} meanwhile, so the next round looks again",
                    registry.incarnation, *recovery.right.last_incarnation);
            if (!recovery.has_table)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "The object {}recovery/{}/table of a dropped table is missing, so its data stays", prefix, registry.incarnation);
            FailPointInjection::pauseFailPoint(FailPoints::smt_dropped_table_pause_before_delete);
            StoredObjects objects;
            for (auto & [uid, listed] : batch)
                if (unused.contains(uid))
                    std::ranges::move(listed, std::back_inserter(objects));
            remove(objects);
            deleted += objects.size();
            batch.clear();
            batch_size = 0;
        };

        for (UInt64 shard = 0; shard < registry.shards; ++shard)
        {
            checkStopped();
            for (auto it = object_storage->iterate(
                     fmt::format("{}{:02x}/{}/", prefix, shard, registry.incarnation), /*max_keys=*/ 0, /*with_tags=*/ false, /*start_after=*/ {});
                 it->isValid(); it->next())
            {
                const auto path = it->current()->relative_path;
                ++found;
                const auto id = path.starts_with(prefix)
                    ? AttemptID::tryParseBlobKey(std::string_view(path).substr(prefix.size()), registry.incarnation, registry.shards)
                    : std::nullopt;
                if (!id)
                {
                    foreign = path;
                    continue;
                }
                batch[id->toString()].emplace_back(path);
                if (++batch_size == objects_in_one_step)
                    delete_batch();
            }
        }
        delete_batch();
        if (deleted)
            LOG_INFO(log, "Deleted {} of {} objects of the dropped table {} at {}", deleted, found, registry.incarnation, registry.table_path);
        if (!foreign.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {} has a name that no object of the dropped table can have, so it stays", foreign);
        return found != 0;
    }

    /// Whether this side may delete the data and the records of the dropped table, or somebody else may need them. Throws if it may not.
    /// Keeper itself cannot tell: `T/format` is gone, and the table can have been recovered under another Keeper.
    /// `can_decide`: does not throw if another root has dropped the table, and nobody has decided yet whether it comes back.
    Recovery checkRecovery(const RegistryEntry & registry, const String & root_id, bool can_decide = false) const
    {
        Recovery result;
        /// In this order. Whoever recovers the table writes `attempt-...` first and then looks for `end`. So either they find it and stop,
        /// or the list has their object.
        result.right = findRecoveryRight(registry.incarnation, root_id, get_recovery_objects);
        for (auto & name : getRecoveryObjects(registry.incarnation).list())
        {
            const auto kind = getRecoveryObjectKind(name);
            if (kind == RecoveryObjectKind::Table)
            {
                result.has_table = true;
                continue;
            }
            result.has_recovery = true;
            if (auto attempt = tryParseRecoveryAttemptName(name))
                result.attempts.push_back(std::move(*attempt));
            else if (kind == RecoveryObjectKind::Chain)
                result.chain.push_back(std::move(name));
            else if (kind == RecoveryObjectKind::Unknown || (kind == RecoveryObjectKind::Relative && name != "predecessors"))
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "The dropped table {} has the object {}, which this version does not know, so its data stays", registry.incarnation, name);
        }
        if (result.has_recovery && !(can_decide && result.right.is_dropped_by_another_root))
            throwIfNotAllowed(result.right);
        return result;
    }

    /// The same if the names of the objects are known already.
    RecoveryRight checkRight(const RegistryEntry & registry, const String & root_id) const
    {
        auto right = findRecoveryRight(registry.incarnation, root_id, get_recovery_objects);
        throwIfNotAllowed(right);
        return right;
    }

    static void throwIfNotAllowed(const RecoveryRight & right)
    {
        if (!right.obstacle.empty())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{}, so its data stays", right.obstacle);
    }

    /// Returns whether there is an `end`. Throws if it does not say that this side has dropped the table.
    bool checkEnd(const RegistryEntry & registry) const
    {
        const auto end = getRecoveryObjects(registry.incarnation).tryRead<IncarnationEnd>(incarnation_end_name);
        if (!end)
            return false;
        if (end->successor || end->decision != "dropped")
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The dropped table {} was recovered as {}, so its data stays", registry.incarnation, end->successor.value_or("another one"));
        /// The registration has the same one as `<root>/id`, see `checkIsDropped`.
        if (end->root_id != registry.root_id)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The table {} was dropped under the root with the id {}, but this one has {}, so its data stays",
                registry.incarnation, end->root_id, registry.root_id);
        return true;
    }

    /// When no blob is left. What was decided stays for ever, so if the server stops between two steps, the next round goes on.
    void removeRecoveryObjects(const RegistryEntry & registry, const String & root_id) const
    {
        const auto objects = getRecoveryObjects(registry.incarnation);
        auto remove_from = [](const SharedMergeTreeRecoveryObjects & from, const VectorWithMemoryTracking<String> & names)
        {
            if (!from.remove(names))
                throwDeletionIsDisabled();
        };
        auto inject_failure = [&]
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while the last objects of the dropped table {} are deleted", registry.incarnation);
        };

        auto recovery = checkRecovery(registry, root_id);
        if (recovery.has_recovery)
        {
            remove_from(getObjects(fmt::format("recovery_index/{}/", getRecoveryIndexName(registry.table_path))), {registry.incarnation});
            fiu_do_on(FailPoints::smt_dropped_table_throw_after_index, { inject_failure(); });
            /// A writer that was stalled can add one late.
            for (; !recovery.chain.empty(); recovery = checkRecovery(registry, root_id))
            {
                checkStopped();
                remove_from(objects, recovery.chain);
            }
            fiu_do_on(FailPoints::smt_dropped_table_throw_after_chain, { inject_failure(); });
        }
        remove_from(objects, {"table"});
        fiu_do_on(FailPoints::smt_dropped_table_throw_after_marker, { inject_failure(); });
    }

    SharedMergeTreeRecoveryObjects getObjects(const String & directory) const
    {
        return {storage_with_caches, prefix + directory, context->getReadSettings(), context->getWriteSettings()};
    }

    SharedMergeTreeRecoveryObjects getRecoveryObjects(const String & incarnation) const
    {
        return getObjects(fmt::format("recovery/{}/", incarnation));
    }

    void remove(const StoredObjects & objects) const
    {
        if (objects.empty())
            return;
        const auto removed = removeObjects(storage_with_caches, objects);
        if (removed.size() == objects.size())
            return;
        /// It can have been switched off meanwhile.
        checkDeletionIsEnabled();
        throw Exception(ErrorCodes::S3_ERROR, "The object storage has deleted only {} of {} objects. The first one of them is {}",
                removed.size(), objects.size(), objects.front().remote_path);
    }

    const ContextPtr context;
    const Location location;
    const std::shared_ptr<SharedMergeTreeMarks> marks;
    /// To delete, so that the entries of the caches go, too.
    const ObjectStoragePtr storage_with_caches;
    /// To list.
    ObjectStoragePtr object_storage;
    const String prefix;
    const String holder;
    const LoggerPtr log;
    const std::function<SharedMergeTreeRecoveryObjects(const String &)> get_recovery_objects
        = [this](const String & incarnation) { return getRecoveryObjects(incarnation); };

    /// The tables with which there is nothing to do for now. Only for the task.
    MapWithMemoryTracking<String, Waiting> waiting;
    /// Only during a round of the task.
    std::shared_ptr<zkutil::ZooKeeper> current_keeper;
    bool waits_for_mark = false;

    mutable std::mutex mutex;
    MapWithMemoryTracking<String, String> errors;

    std::atomic<bool> stopped = false;
    BackgroundSchedulePoolTaskHolder task;
};

SharedMergeTreeDroppedTablesCleaner & SharedMergeTreeDroppedTablesCleaner::instance()
{
    static SharedMergeTreeDroppedTablesCleaner cleaner;
    return cleaner;
}

SharedMergeTreeDroppedTablesCleaner::~SharedMergeTreeDroppedTablesCleaner() = default;

void SharedMergeTreeDroppedTablesCleaner::add(
    const ContextPtr & context, const Location & location, const ObjectStoragePtr & object_storage)
{
    std::lock_guard lock(mutex);
    if (is_shut_down)
        return;
    if (!workers.contains(location))
        workers.emplace(location, std::make_shared<Worker>(context, location, object_storage, getMarksLocked(location)));
    getSignOfLifeLocked(context, location, object_storage);
}

void SharedMergeTreeDroppedTablesCleaner::addSignOfLife(
    const ContextPtr & context, const Location & location, const ObjectStoragePtr & object_storage)
{
    std::lock_guard lock(mutex);
    if (!is_shut_down)
        getSignOfLifeLocked(context, location, object_storage)->begin();
}

std::shared_ptr<SharedMergeTreeSignOfLife> SharedMergeTreeDroppedTablesCleaner::getSignOfLifeLocked(
    const ContextPtr & context, const Location & location, const ObjectStoragePtr & object_storage)
{
    if (const auto found = signs_of_life.find(location); found != signs_of_life.end())
        return found->second;
    /// If this throws, there must be no entry without an object.
    auto sign = std::make_shared<SharedMergeTreeSignOfLife>(
        context, location.zookeeper_name, location.root, location.endpoint + "\n" + location.bucket + "\n" + location.prefix,
        getMarksLocked(location), object_storage, (std::filesystem::path(location.prefix) / "").string());
    return signs_of_life.emplace(location, std::move(sign)).first->second;
}

std::shared_ptr<SharedMergeTreeMarks> SharedMergeTreeDroppedTablesCleaner::getMarksLocked(Location location)
{
    /// With the endpoint: two services can have the same names, and what one of them answers says nothing about the other.
    /// With or without a slash, it is the same place.
    location.prefix = (std::filesystem::path(location.prefix) / "").string();
    if (const auto found = marks.find(location); found != marks.end())
        return found->second;
    auto result = std::make_shared<SharedMergeTreeMarks>(location.root, location.bucket, location.prefix);
    return marks.emplace(std::move(location), std::move(result)).first->second;
}

std::shared_ptr<SharedMergeTreeMarks> SharedMergeTreeDroppedTablesCleaner::getMarks(Location location)
{
    std::lock_guard lock(mutex);
    return getMarksLocked(std::move(location));
}

void SharedMergeTreeDroppedTablesCleaner::wakeup()
{
    std::lock_guard lock(mutex);
    for (const auto & [_, worker] : workers)
        worker->wakeup();
}

void SharedMergeTreeDroppedTablesCleaner::shutdown()
{
    decltype(workers) stopping;
    decltype(signs_of_life) stopping_signs;
    {
        std::lock_guard lock(mutex);
        is_shut_down = true;
        stopping.swap(workers);
        stopping_signs.swap(signs_of_life);
    }
    /// Each can wait for a request that the object storage does not answer. So they all begin to stop before the first one is waited for.
    for (const auto & [_, worker] : stopping)
        worker->beginToStop();
    for (const auto & [_, sign] : stopping_signs)
        sign->beginToStop();
    for (const auto & [_, worker] : stopping)
        worker->stop();
    for (const auto & [_, sign] : stopping_signs)
        sign->stop();
}

void SharedMergeTreeDroppedTablesCleaner::setLifetime(UInt64 seconds)
{
    seconds = std::min(seconds, max_lifetime_seconds);
    /// The task can sleep for an hour, and a shorter time has to count at once.
    if (lifetime_seconds.exchange(seconds) != seconds)
        instance().wakeup();
}

UInt64 SharedMergeTreeDroppedTablesCleaner::getLifetime()
{
    return lifetime_seconds;
}

Strings SharedMergeTreeDroppedTablesCleaner::getZooKeeperNames(const String & root) const
{
    Strings result;
    std::lock_guard lock(mutex);
    for (const auto & [location, _] : workers)
        if (location.root == root && std::ranges::find(result, location.zookeeper_name) == result.end())
            result.push_back(location.zookeeper_name);
    return result;
}

String SharedMergeTreeDroppedTablesCleaner::getLastError(const String & zookeeper_name, const String & root, const String & incarnation) const
{
    std::lock_guard lock(mutex);
    for (const auto & [location, worker] : workers)
        if (location.zookeeper_name == zookeeper_name && location.root == root)
            if (auto error = worker->getLastError(incarnation); !error.empty())
                return error;
    return {};
}

}
