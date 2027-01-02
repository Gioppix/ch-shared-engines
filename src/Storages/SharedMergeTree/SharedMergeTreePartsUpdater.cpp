#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/thread_local_rng.h>

#include <algorithm>
#include <limits>


namespace CurrentMetrics
{
    extern const Metric MergeTreePartsLoaderThreads;
    extern const Metric MergeTreePartsLoaderThreadsActive;
    extern const Metric MergeTreePartsLoaderThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event SharedMergeTreeInsertsShownBeforeLoaded;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 shared_merge_tree_max_loading_delay_ms;
}

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_STATUS_OF_INSERT;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds old_parts_lifetime;
}

namespace FailPoints
{
    extern const char smt_updater_fail_at_request[];
    extern const char smt_apply_log_pause_before_entry[];
    extern const char smt_keep_unknown_outcome[];
    extern const char smt_load_parts_fail[];
    extern const char smt_load_parts_out_of_memory[];
    extern const char smt_open_part_pause[];
    extern const char smt_log_limit_for_small_files_is_three[];
    extern const char smt_position_write_lose_reply[];
    extern const char smt_remove_parts_pause[];
    extern const char smt_unpublished_entries_limit_is_three[];
    extern const char smt_updater_pause[];
    extern const char smt_updater_task_pause[];
}

using namespace SharedMergeTree;
using Coordination::Error;

namespace
{

constexpr size_t parts_in_one_read = 1000;
/// Usually there is one new entry. A replica that is far behind reads more and more at once.
constexpr size_t min_entries_in_one_read = 4;
/// Each entry can contain small files, so more of them would make the replies of Keeper long.
constexpr size_t max_entries_in_one_read = 16;
constexpr size_t max_bytes_in_one_read = 4 * 1024 * 1024;
/// In a longer log, new entries have no small files. They would stay in Keeper as long as the slowest replica holds back the log.
constexpr UInt64 max_log_length_for_small_files = 10'000;
/// Reads that wait for a part spend their time in object storage, so there can be more of them than cores.
constexpr size_t max_opening_threads = 32;
constexpr size_t max_retry_ms = 10'000;
constexpr time_t position_period_seconds = 10;
/// Usually others need the position only to clean, and that waits for `old_parts_lifetime`. So the period is a small part of it, up to this.
constexpr time_t max_position_period_seconds = 30;
constexpr time_t position_periods_in_lifetime = 16;
/// The period does not get longer with so many new entries. Otherwise the log of a table with very many inserts would grow.
constexpr Int64 max_unpublished_entries = 1000;
constexpr size_t pinned_position_period_ms = 100;
/// How often a waiting query looks whether it was cancelled.
constexpr auto cancellation_period = std::chrono::milliseconds(100);
/// How long a task of the background schedule pool waits for another thread that applies the log.
constexpr UInt64 max_background_wait_ms = 5000;

/// In milliseconds, as Keeper has it in `ctime`. Whoever reads it needs only seconds.
Int64 getLocalTime()
{
    return 1000 * static_cast<Int64>(time(nullptr));
}

UInt64 getTime()
{
    return clock_gettime_ns(CLOCK_MONOTONIC) / 1'000'000;
}

size_t getRetryDelay(size_t failures)
{
    return std::min<size_t>(max_retry_ms, 100ul << std::min<size_t>(failures, 10));
}

/// Several queries can throw the same exception at the same time, and each of them adds its own details.
[[noreturn]] void rethrowCopy(const std::exception_ptr & exception, const String & message)
{
    try
    {
        std::rethrow_exception(exception);
    }
    catch (const Coordination::Exception & e)
    {
        /// `copyMutableException` would make a `DB::Exception` of it, and then nobody would try again after a lost session.
        auto copy = e;
        copy.addMessage(message);
        throw copy;
    }
    catch (...)
    {
        try
        {
            std::rethrow_exception(copyMutableException(std::current_exception()));
        }
        catch (Exception & e)
        {
            e.addMessage(message);
            throw;
        }
    }
}

}

SharedMergeTreePartsUpdater::SharedMergeTreePartsUpdater(StorageSharedMergeTree & storage_, const StorageID & table_id, ContextPtr context_)
    : storage(storage_)
    , log(getLogger(table_id.getNameForLogs() + " (SharedMergeTreePartsUpdater)"))
    , opening_group(ThreadGroup::createWithoutQueryContext(context_->getGlobalContext()))
    , opening_pool(
        CurrentMetrics::MergeTreePartsLoaderThreads,
        CurrentMetrics::MergeTreePartsLoaderThreadsActive,
        CurrentMetrics::MergeTreePartsLoaderThreadsScheduled,
        max_opening_threads, /*max_free_threads=*/ 0, /*queue_size=*/ 0)
{
    opening_group->setQueryCancellationPredicates(
        [this] { return opening_stopped.load(); },
        [this]
        {
            if (opening_stopped)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table is shut down, so its parts are not opened any more");
        });

    /// Tasks of the common pool wait for what these do, so they need threads that nobody else can take.
    auto own_pool = context_->getSharedMergeTreeSchedulePool();
    auto pool = context_->getSchedulePool();
    opening_task = own_pool->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreePartsUpdater, opening)", [this] { scheduleAllOpenings(); });
    opening_task->deactivate();
    showing_task = own_pool->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreePartsUpdater, showing)", [this] { showLoadedInserts(); });
    showing_task->deactivate();
    resolving_task = pool->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreePartsUpdater, resolving)", [this] { resolveCommits(); });
    resolving_task->deactivate();
    forgetting_task = pool->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreePartsUpdater, removed parts)", [this] { forgetRemovedParts(); });
    forgetting_task->deactivate();
    task = own_pool->createTask(table_id, table_id.getFullTableName() + " (SharedMergeTreePartsUpdater)", [this]
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_updater_task_pause);
        run();
    });
    task->deactivate();
}

SharedMergeTreePartsUpdater::~SharedMergeTreePartsUpdater()
{
    stop();
}

void SharedMergeTreePartsUpdater::start()
{
    /// Holds the lock to the end, so `stop` either prevents this or stops the tasks after it.
    std::lock_guard lock(state_mutex);
    if (stopped)
        return;
    {
        std::lock_guard opening_lock(opening_mutex);
        opening_stopped = false;
    }
    opening_task->activateAndSchedule();
    showing_task->activate();
    resolving_task->activateAndSchedule();
    forgetting_task->activate();
    task->activateAndSchedule();
}

void SharedMergeTreePartsUpdater::stop()
{
    {
        std::lock_guard lock(state_mutex);
        stopped = true;
        readable = false;
        joined.reset();
    }
    {
        std::lock_guard lock(opening_mutex);
        opening_stopped = true;
    }
    state_changed.notify_all();
    part_opened.notify_all();

    task->deactivate();
    forgetting_task->deactivate();
    resolving_task->deactivate();
    opening_task->deactivate();
    opening_pool.wait();
    {
        /// The loading of parts goes on without the table.
        std::lock_guard lock(loading_listener->mutex);
        loading_listener->is_stopped = true;
    }
    showing_task->deactivate();
    try
    {
        /// The storage has to know all parts that are open.
        showAllInserts();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot give the last parts to the table before it is shut down");
    }
}

SharedMergeTreePartsUpdater::TrackedPartPtr SharedMergeTreePartsUpdater::track(const PartRecord & record) const
{
    auto res = std::make_shared<TrackedPart>();
    res->info = MergeTreePartInfo::fromPartName(record.name, storage.format_version);
    res->record = std::make_shared<const PartRecord>(record);
    return res;
}

void SharedMergeTreePartsUpdater::repairMetadataVersion(
    std::shared_ptr<const PartRecord> & record, bool is_detached, Int32 table_version, const SharedMergeTreeMutations & known_mutations) const
{
    if (record->metadata_version <= table_version)
        return;
    /// An insert from before a recovery can have the structure of an `ALTER` that was lost with Keeper. Then its version is right.
    if (record->unconfirmed)
        return;

    /// Only mutations have given such a version to a part: first one that had nothing to do in it, and later ones have kept it. A merge writes
    /// the right one. So the number of the last mutation tells what the part has. It has each `ALTER` with a mutation up to this number, because
    /// no command is ever skipped because of the version: it only decides how a part is read, and if a renamed column would be lost, the mutation
    /// fails. And it has none with a higher number, because such an `ALTER` is not committed before all earlier mutations are done. An `ALTER` is
    /// not forgotten as long as a part does not have its mutation, except by `KILL MUTATION`. A part that was attached has a new number, but
    /// `ATTACH` has always refused a version above the one of the table.
    Int32 version = table_version;
    const Int32 altered = known_mutations.getAltered();
    bool has_last_alter = !altered;
    const auto info = MergeTreePartInfo::fromPartName(record->name, storage.format_version);
    if (const auto in_partition = known_mutations.getByPartition().find(info.getPartitionId());
        in_partition != known_mutations.getByPartition().end())
        for (const auto & [number, entry] : in_partition->second)
        {
            if (!entry->isAlterMutation())
                continue;
            if (number > info.getDataVersion())
                version = std::min(version, entry->alter_version - 1);
            else if (entry->alter_version == altered)
                has_last_alter = true;
        }
    /// Nothing keeps a mutation for a detached part. If the last one of an `ALTER` is not known any more, the part may have been detached before
    /// it. Then it must not be attached, see `checkHasMutationsOfAlters`.
    if (is_detached && !has_last_alter)
        version = std::min(version, altered - 1);

    LOG_WARNING(log, "The {}part {} ({}) has the metadata version {}, but the table has only {}. An earlier version of the server has taken it from "
        "another table. The part is used with the version {}",
        is_detached ? "detached " : "", record->name, record->uid, record->metadata_version, table_version, version);
    auto repaired = std::make_shared<PartRecord>(*record);
    repaired->metadata_version = version;
    record = std::move(repaired);
}

SharedMergeTreeMutations::EntryPtr SharedMergeTreePartsUpdater::parseMutation(const Mutation & mutation) const
{
    auto entry = SharedMergeTreeMutations::parse(mutation);
    /// Whoever committed it has replaced every expression with the `ID '...'` of its partition, so nothing is evaluated here.
    storage.resolvePartitionIdsOfScopedCommands(entry->commands, storage.getContext(), /*only_pinned=*/ true);
    return entry;
}

std::optional<SharedMergeTreePartsUpdater::LogRead> SharedMergeTreePartsUpdater::readLog(
    const Joined & current, Int64 last, size_t max_entries, std::optional<UInt64> max_lag, const Coordination::WatchCallbackPtr & watch)
{
    Strings paths{current.table->epochPath(current.epoch.epoch), current.table->logPath()};
    if (current.table->hasRecovery())
        paths.push_back(current.table->recoveryPath());
    const size_t first_entry = paths.size();
    for (size_t i = 1; i <= max_entries; ++i)
        paths.push_back(current.table->logPath(last + static_cast<Int64>(i)));
    /// The numbers have no gaps, so this entry exists if and only if the replica is too far behind. All entries that it has not
    /// applied are still there, so in a short log there is nothing to look for.
    const size_t end = paths.size();
    if (max_lag && log_length > *max_lag)
        paths.push_back(current.table->logPath(last + static_cast<Int64>(*max_lag) + 1));

    /// One request. Entries are trimmed only if every open epoch has applied them, so a missing entry means that this is the
    /// head, but only as long as the own epoch is open.
    Coordination::ResponsePtr watched;
    auto responses = [&]
    {
        if (!watch)
            return current.keeper->tryGet(paths);
        Coordination::Requests requests;
        for (const auto & path : paths)
            requests.push_back(zkutil::makeGetRequest(path));
        requests.push_back(zkutil::makeExistsRequest(current.table->logPath(last + 2), watch));
        Coordination::Responses found;
        current.keeper->tryMulti(requests, found);
        watched = found.back();
        return zkutil::ZooKeeper::MultiTryGetResponse{std::move(found)};
    }();
    if (responses[0].error == Error::ZNONODE)
        return {};
    if (responses[0].error != Error::ZOK)
        throw Coordination::Exception::fromPath(responses[0].error, paths[0]);
    if (responses[1].error != Error::ZOK)
        throw Coordination::Exception::fromPath(responses[1].error, paths[1]);
    log_length = responses[1].stat.numChildren;
    if (current.table->hasRecovery())
    {
        if (responses[2].error != Error::ZOK)
            throw Coordination::Exception::fromPath(responses[2].error, paths[2]);
        std::lock_guard lock(seen_recovery_mutex);
        const auto version = responses[2].stat.version;
        const bool is_same = seen_recovery && seen_recovery->epoch == current.epoch.epoch && seen_recovery->version == version;
        const UInt64 since_ns = is_same ? seen_recovery->since_ns : clock_gettime_ns();
        seen_recovery = SeenRecovery{current.epoch.epoch, version, std::move(responses[2].data), since_ns};
    }
    /// Before the entry is parsed, because it can be one that this server cannot read.
    if (responses[first_entry].error == Error::ZOK)
        oldest_unapplied_time = responses[first_entry].stat.ctime;

    LogRead result;
    if (end < paths.size() && responses[first_entry].error == Error::ZOK && responses[end].error == Error::ZOK)
    {
        result.is_too_far_behind = true;
        return result;
    }

    for (size_t i = first_entry; i < end; ++i)
    {
        if (responses[i].error == Error::ZNONODE)
        {
            for (size_t j = i + 1; j < paths.size(); ++j)
                if (responses[j].error == Error::ZOK)
                {
                    /// The replica does not follow since then.
                    if (i == first_entry)
                        oldest_unapplied_time = responses[j].stat.ctime;
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} is missing, although {} exists", paths[i], paths[j]);
                }
            break;
        }
        if (responses[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(responses[i].error, paths[i]);
        const Int64 number = last + static_cast<Int64>(i - first_entry + 1);
        const auto & stat = responses[i].stat;
        auto entry = parseRecord<LogEntry>(responses[i].data);
        result.entries.push_back({number, std::move(entry), stat.czxid, stat.ctime});
        result.bytes += responses[i].data.size();
    }
    /// If the entry is there, the watch waits for its removal, which says nothing.
    result.is_second_watched = watched && watched->error == Error::ZNONODE;
    return result;
}

size_t SharedMergeTreePartsUpdater::getNextReadSize(size_t max_entries, const LogRead & last)
{
    const size_t next = std::min(2 * max_entries, max_entries_in_one_read);
    if (last.entries.empty())
        return next;
    const size_t bytes_in_entry = std::max<size_t>(1, last.bytes / last.entries.size());
    return std::clamp<size_t>(max_bytes_in_one_read / bytes_in_entry, 1, next);
}

std::optional<SharedMergeTreePartsUpdater::SeenRecovery> SharedMergeTreePartsUpdater::tryGetSeenRecovery(const String & epoch) const
{
    std::lock_guard lock(seen_recovery_mutex);
    if (!seen_recovery || seen_recovery->epoch != epoch)
        return {};
    return seen_recovery;
}

UInt64 SharedMergeTreePartsUpdater::readLogLength(const Joined & current)
{
    const auto path = current.table->logPath();
    Coordination::Stat stat;
    if (!current.keeper->exists(path, &stat))
        throw Coordination::Exception::fromPath(Error::ZNONODE, path);
    log_length = stat.numChildren;
    return stat.numChildren;
}

bool SharedMergeTreePartsUpdater::isLogTooLongForSmallFiles() const
{
    UInt64 max_length = max_log_length_for_small_files;
    fiu_do_on(FailPoints::smt_log_limit_for_small_files_is_three, { max_length = 3; });
    return log_length > max_length;
}

std::optional<UInt64> SharedMergeTreePartsUpdater::tryGetLogLength() const
{
    std::shared_ptr<std::atomic<Int64>> unread_since;
    {
        std::lock_guard lock(state_mutex);
        unread_since = has_unread_since;
    }
    const UInt64 length = log_length;
    if (!unread_since || *unread_since)
        return {};
    return length;
}

Int64 SharedMergeTreePartsUpdater::getOldestUnappliedTime() const
{
    if (const Int64 since = oldest_unapplied_time)
        return since;
    std::lock_guard lock(state_mutex);
    return has_unread_since ? has_unread_since->load() : 0;
}

Int64 SharedMergeTreePartsUpdater::load(const Joined & joined_)
{
    const auto & table = *joined_.table;
    fiu_do_on(FailPoints::smt_load_parts_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while the parts of the table are read");
    });
    fiu_do_on(FailPoints::smt_load_parts_out_of_memory,
    {
        throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected lack of memory while the parts of the table are read");
    });

    /// All of these are read under one lock of Keeper, so they show one state.
    const auto responses = joined_.keeper->multi({
        zkutil::makeListRequest(table.partsPath()),
        zkutil::makeListRequest(table.logPath()),
        zkutil::makeListRequest(table.detachedPath()),
        zkutil::makeListRequest(table.mutationsPath()),
        zkutil::makeGetRequest(table.metadataPath()),
        zkutil::makeGetRequest(table.columnsPath()),
        zkutil::makeGetRequest(table.mutationsPath())});
    auto get_names = [&](size_t i) -> const auto & { return dynamic_cast<const Coordination::ListResponse &>(*responses.at(i)).names; };
    auto get_node = [&](size_t i) -> const auto & { return dynamic_cast<const Coordination::GetResponse &>(*responses.at(i)); };
    if (get_names(1).empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The log of the table at {} is empty", table.tablePath());

    LoadedState state;
    state.schema = {get_node(4).data, get_node(5).data, get_node(4).stat.version};
    state.mutations.setAltered(parseRecord<SharedMergeTree::Mutations>(get_node(6).data).altered.value_or(0));
    for (const auto & name : get_names(1))
        state.position = std::max(state.position, SharedMergeTreeKeeper::parseLogName(name));
    const auto head = parseRecord<LogEntry>(joined_.keeper->get(table.logPath(state.position)));
    state.last_entry_id = head.id;

    /// Returns the nodes that do not exist any more.
    auto read_records = [&](const Strings & names, const String & parent, String PartRecord::* node_name, const auto & add)
    {
        NameSet missing;
        for (size_t begin = 0; begin < names.size(); begin += parts_in_one_read)
        {
            const size_t end = std::min(names.size(), begin + parts_in_one_read);
            Strings paths;
            for (size_t i = begin; i < end; ++i)
                paths.push_back(parent + "/" + names[i]);

            auto records = joined_.keeper->tryGet(paths);
            for (size_t i = begin; i < end; ++i)
            {
                const auto & response = records[i - begin];
                if (response.error == Error::ZNONODE)
                {
                    missing.insert(names[i]);
                    continue;
                }
                if (response.error != Error::ZOK)
                    throw Coordination::Exception::fromPath(response.error, paths[i - begin]);

                auto record = parseRecord<PartRecord>(response.data);
                if (record.*node_name != names[i])
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The node {} describes the part {} ({})", paths[i - begin], record.name, record.uid);
                add(std::move(record));
            }
        }
        return missing;
    };

    auto missing = read_records(get_names(0), table.partsPath(), &PartRecord::name, [&](PartRecord record)
    {
        auto part = track(record);
        const auto info = part->info;
        state.parts.emplace(info, std::move(part));
    });
    auto missing_detached = read_records(get_names(2), table.detachedPath(), &PartRecord::uid, [&](PartRecord record)
    {
        const auto uid = record.uid;
        state.detached.emplace(uid, std::make_shared<const PartRecord>(std::move(record)));
    });

    NameSet missing_mutations;
    auto mutation_ids = get_names(3);
    std::ranges::sort(mutation_ids);
    for (size_t begin = 0; begin < mutation_ids.size(); begin += parts_in_one_read)
    {
        const size_t end = std::min(mutation_ids.size(), begin + parts_in_one_read);
        Strings paths;
        for (size_t i = begin; i < end; ++i)
            paths.push_back(table.mutationsPath() + "/" + mutation_ids[i]);

        auto texts = joined_.keeper->tryGet(paths);
        for (size_t i = begin; i < end; ++i)
        {
            const auto & response = texts[i - begin];
            if (response.error == Error::ZNONODE)
                missing_mutations.insert(mutation_ids[i]);
            else if (response.error != Error::ZOK)
                throw Coordination::Exception::fromPath(response.error, paths[i - begin]);
            else
                state.mutations.add(parseMutation({mutation_ids[i], response.data}));
        }
    }

    /// Parts can have been added and removed since the lists were read. The entries after the position say which.
    for (size_t max_entries = min_entries_in_one_read;;)
    {
        const auto read = readLog(joined_, state.position, max_entries, /*max_lag=*/ {});
        if (!read)
            throw Coordination::Exception::fromPath(Error::ZNONODE, table.epochPath(joined_.epoch.epoch));
        for (const auto & [number, entry, czxid, ctime] : read->entries)
        {
            for (const auto & removed : entry.removed)
            {
                if (entry.isDetachedRemoval(removed))
                {
                    if (!missing_detached.erase(removed.uid) && !state.detached.erase(removed.uid))
                        throw Exception(ErrorCodes::CORRUPTED_DATA,
                            "The log entry {} removes the unknown detached part {} ({})", number, removed.name, removed.uid);
                    continue;
                }
                if (missing.erase(removed.name))
                    continue;
                const auto it = state.parts.find(MergeTreePartInfo::fromPartName(removed.name, storage.format_version));
                if (it == state.parts.end() || it->second->record->uid != removed.uid)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} removes the unknown part {} ({})", number, removed.name, removed.uid);
                state.parts.erase(it);
            }
            for (const auto & added : entry.added)
            {
                auto part = track(added.part);
                const auto info = part->info;
                if (!state.parts.emplace(info, std::move(part)).second)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} adds the part {} again", number, added.part.name);
            }
            if (entry.type == "alter")
                state.schema = {*entry.metadata, *entry.columns, *entry.metadata_version};
            if (entry.mutation)
                state.mutations.add(parseMutation(*entry.mutation));
            for (const auto & id : entry.forget_mutations)
                if (!missing_mutations.erase(id))
                    state.mutations.forget(id);
            for (const auto & record : entry.detached)
                if (!state.detached.emplace(record.uid, std::make_shared<const PartRecord>(record)).second)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} detaches the part {} ({}) again", number, record.name, record.uid);
            state.position = number;
            state.last_entry_id = entry.id;
        }
        if (read->entries.size() < max_entries)
            break;
        max_entries = getNextReadSize(max_entries, *read);
    }
    missing.merge(missing_detached);
    if (!missing.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "{} parts, for example {}, have disappeared from the table at {} without a log entry", missing.size(), *missing.begin(), table.tablePath());

    if (!missing_mutations.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "{} mutations, for example {}, have disappeared from the table at {} without a log entry",
            missing_mutations.size(), *missing_mutations.begin(), table.tablePath());

    /// If this server cannot read the structure, the table stays readonly with this reason.
    storage.checkSchema(state.schema);

    for (const auto & [_, part] : state.parts)
        repairMetadataVersion(part->record, /*is_detached=*/ false, state.schema.version, state.mutations);
    for (auto & [_, record] : state.detached)
        repairMetadataVersion(record, /*is_detached=*/ true, state.schema.version, state.mutations);

    std::lock_guard apply_lock(apply_mutex);
    loaded = std::move(state);
    return loaded.position;
}

void SharedMergeTreePartsUpdater::activate(const JoinedPtr & joined_)
{
    {
        std::lock_guard apply_lock(apply_mutex);

        /// A part that stays is not opened again.
        TrackedParts added;
        VectorWithMemoryTracking<TrackedPartPtr> removed;
        DetachedChange detached;
        {
            auto lock = storage.readLockParts();
            for (const auto & [uid, _] : detached_parts)
                if (!loaded.detached.erase(uid))
                    detached.removed.push_back(uid);
            detached.added = std::move(loaded.detached);
            for (auto & [info, part] : loaded.parts)
            {
                const auto it = parts.find(info);
                if (it == parts.end() || it->second->record->uid != part->record->uid)
                    added.emplace(info, part);
            }
            for (const auto & [info, part] : parts)
            {
                const auto it = loaded.parts.find(info);
                if (it == loaded.parts.end() || it->second->record->uid != part->record->uid)
                    removed.push_back(part);
            }
        }
        LOG_DEBUG(log, "Read {} parts at the log entry {}: {} are new, {} are gone",
            loaded.parts.size(), loaded.position, added.size(), removed.size());

        /// No part becomes visible before the structure that it was written with.
        storage.applySchema(loaded.schema, /*is_new=*/ false);
        change(
            EntryKind::Other, std::move(added), removed, std::move(detached), std::make_shared<const SharedMergeTreeMutations>(std::move(loaded.mutations)),
            {loaded.position, loaded.last_entry_id});
        {
            /// These belong to the earlier epoch, and that one does not protect anything any more.
            std::lock_guard lock(state_mutex);
            parts_of_closed_epochs.splice(parts_of_closed_epochs.end(), removed_parts_in_use);
            parts_of_closed_epochs.remove_if([](const auto & entry) { return !entry.isInUse(); });
            protector.emplace(joined_->table, joined_->epoch);
        }
        {
            /// All of them are in this state. In another epoch, the numbers can start from an earlier one.
            std::lock_guard opening_lock(opening_mutex);
            shown_entry = -1;
        }
        /// The entries before this position were not applied here, and their tokens are not known.
        storage.cleaner->onNewEpoch();
        /// The last watch belongs to the last session, and until the first run nobody knows whether there are newer entries.
        setNextEntryWatch(makeFiredWatch());
        second_entry_watch = {};
        entries_in_last_read = 0;
        oldest_unapplied_time = 0;
        has_reached_head = false;
        /// The session has written this at the end of the join.
        published = {};
        published.writes = 1;
        published.applied = loaded.position;
        is_published_known = true;
        loaded = {};
        startPositionPeriod(time(nullptr));
    }

    /// Commits of the earlier epoch cannot succeed any more. Those that did are in the set of parts by now. Their objects stay:
    /// this process does not know which of them are used.
    VectorWithMemoryTracking<Unresolved> old_unresolved;
    MergeTreeData::MutableDataPartsVector unused_parts;
    {
        std::lock_guard lock(state_mutex);
        if (stopped)
            return;
        joined = joined_;
        readable = true;
        old_unresolved.swap(unresolved);
        for (const auto & commit : old_unresolved)
        {
            for (const auto & attempt : commit.attempts)
            {
                if (auto it = local_parts.find(attempt->uid()); it != local_parts.end())
                {
                    unused_parts.push_back(std::move(it->second));
                    local_parts.erase(it);
                }
            }
        }
    }
    state_changed.notify_all();
    task->schedule();
    storage.onJoined(joined_);

    for (auto & part : unused_parts)
        storage.forgetPart(std::move(part));
}

std::optional<String> SharedMergeTreePartsUpdater::resume(const JoinedPtr & joined_)
{
    std::lock_guard apply_lock(apply_mutex);
    if (auto problem = findLostWrites(*joined_))
        return problem;

    {
        std::lock_guard lock(state_mutex);
        if (stopped)
            return {};
        joined = joined_;
        readable = true;
    }
    /// The last write can have lost its reply.
    is_published_known = false;
    /// As in `activate`. If the watch has fired already, the replica has been behind since then, and not only since this session.
    if (!next_entry_watch.fired_at || !*next_entry_watch.fired_at)
        setNextEntryWatch(makeFiredWatch());
    second_entry_watch = {};
    entries_in_last_read = 0;
    state_changed.notify_all();
    task->schedule();
    resolving_task->schedule();
    return {};
}

std::optional<String> SharedMergeTreePartsUpdater::findLostWrites(const Joined & current) const
{
    const auto position_path = current.table->positionPath(current.epoch.epoch);
    const auto found = parseRecord<Position>(current.keeper->get(position_path));
    if (found.writes < published.writes)
        return fmt::format("Keeper has confirmed the write {} of {}, but now it has only the write {}", published.writes, position_path, found.writes);
    return compareEntries(*current.keeper, *current.table, found.applied);
}

std::optional<String> SharedMergeTreePartsUpdater::findLostEntries(zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table) const
{
    std::lock_guard apply_lock(apply_mutex);
    /// Nobody keeps the entries for a closed epoch, so any of them can be trimmed.
    return compareEntries(keeper, table, std::numeric_limits<Int64>::max());
}

std::optional<String> SharedMergeTreePartsUpdater::compareEntries(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 last_trimmable) const
{
    std::array<EntryID, 2> entries{EntryID{position, last_applied_id}, {}};
    {
        std::lock_guard lock(state_mutex);
        entries[1] = last_acknowledged;
    }
    /// After the entries are known, because an insert can be confirmed in the old session until now.
    keeper.sync(table.logPath());

    VectorWithMemoryTracking<EntryID> missing;
    for (const auto & entry : entries)
    {
        if (entry.number < 0)
            continue;
        String data;
        if (!keeper.tryGet(table.logPath(entry.number), data))
            missing.push_back(entry);
        else if (const auto record = parseRecord<LogEntry>(data); record.id != entry.id)
            return fmt::format("The log entry {} was {} and is {} now", entry.number, entry.id, record.id);
    }
    if (missing.empty())
        return {};

    /// The log can be long, so it is listed only now. If an entry was trimmed before it was read above, then there is a later one.
    Int64 head = -1;
    for (const auto & name : keeper.getChildren(table.logPath()))
        head = std::max(head, SharedMergeTreeKeeper::parseLogName(name));

    if (const auto last = std::max(entries[0].number, entries[1].number); head < last)
        return fmt::format("The log ends with the entry {}, but the entries {} to {} were confirmed", head, head + 1, last);

    for (const auto & entry : missing)
        /// Entries are trimmed when the positions of all open epochs have passed them, except for the last one.
        if (entry.number >= head || entry.number > last_trimmable)
            return fmt::format("The log entry {} ({}) has disappeared from Keeper", entry.number, entry.id);
    return {};
}

void SharedMergeTreePartsUpdater::deactivate(bool can_read)
{
    {
        std::lock_guard lock(state_mutex);
        joined.reset();
        if (!can_read)
            readable = false;
    }
    state_changed.notify_all();
    try
    {
        /// The state can stay for long, so it is the newest one that this server knows.
        showAllInserts();
    }
    catch (...)
    {
        /// `showing_task` does it a moment later.
        tryLogCurrentException(log, "Cannot make new parts visible after the session was lost");
    }
}

std::optional<SharedMergeTreeSession::Protector> SharedMergeTreePartsUpdater::tryGetProtector(const IMergeTreeDataPart & part) const
{
    std::lock_guard lock(state_mutex);
    for (const auto & entry : parts_of_closed_epochs)
        if (std::ranges::any_of(entry.parts, [&](const auto & removed) { return removed.lock().get() == &part; }))
            return std::nullopt;
    return protector;
}

std::optional<SharedMergeTreeSession::Protector> SharedMergeTreePartsUpdater::getProtector() const
{
    std::lock_guard lock(state_mutex);
    return protector;
}

void SharedMergeTreePartsUpdater::handleClosedEpoch(const Joined & joined_)
{
    {
        std::lock_guard lock(state_mutex);
        if (!joined || joined->epoch.epoch != joined_.epoch.epoch)
            return;
        joined.reset();
        readable = false;
    }
    state_changed.notify_all();
    LOG_INFO(log, "The epoch {} was closed, so no query is answered until the replica has joined again", joined_.epoch.epoch);
    storage.session->schedule();
}

bool SharedMergeTreePartsUpdater::isWatchingNextEntry() const
{
    return next_entry_watch.fired_at && !*next_entry_watch.fired_at && next_entry_watch.entry == position + 1;
}

SharedMergeTreePartsUpdater::EntryWatch SharedMergeTreePartsUpdater::makeFiredWatch() const
{
    return {position + 1, std::make_shared<std::atomic<Int64>>(getLocalTime())};
}

Coordination::WatchCallbackPtr SharedMergeTreePartsUpdater::makeWatchCallback(EntryWatch & watch, Int64 entry)
{
    auto fired_at = std::make_shared<std::atomic<Int64>>(0);
    watch = {entry, fired_at};
    return std::make_shared<Coordination::WatchCallback>(
        [fired_at, schedule = task->getWatchCallback()](const Coordination::WatchResponse & response)
        {
            /// First of all, so that the run which this starts reads the log. This also happens if the task never gets a thread.
            *fired_at = getLocalTime();
            (*schedule)(response);
        });
}

bool SharedMergeTreePartsUpdater::watchNextEntry(const Joined & current)
{
    EntryWatch watch;
    const auto callback = makeWatchCallback(watch, position + 1);
    if (current.keeper->existsWatch(current.table->logPath(watch.entry), nullptr, callback))
    {
        /// Under steady inserts this is the usual case. All earlier entries are applied, so the time begins again.
        setNextEntryWatch(makeFiredWatch());
        return true;
    }
    setNextEntryWatch(std::move(watch));
    return false;
}

void SharedMergeTreePartsUpdater::setNextEntryWatch(EntryWatch watch)
{
    next_entry_watch = std::move(watch);
    std::lock_guard lock(state_mutex);
    has_unread_since = next_entry_watch.fired_at;
}

void SharedMergeTreePartsUpdater::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdater::run");
    FailPointInjection::pauseFailPoint(FailPoints::smt_updater_pause);
    std::lock_guard apply_lock(apply_mutex);
    applyLog();
}

void SharedMergeTreePartsUpdater::applyLog()
{
    JoinedPtr current;
    UInt64 request = 0;
    {
        std::lock_guard lock(state_mutex);
        if (stopped || !joined)
            return;
        current = joined;
        request = requested;
        if (request == std::max(completed, failed))
            request = 0;
    }

    try
    {
        /// Every read after the last `sync` shows this one, which this server has committed before.
        Int64 visible_entry = -1;
        /// Only a statement that asks for the head needs this. A watch comes from the server of this session anyway.
        if (request)
        {
            fiu_do_on(FailPoints::smt_updater_fail_at_request,
            {
                throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Injected failure before the log is read");
            });
            visible_entry = acknowledged;
            current->keeper->sync(current->table->logPath());
        }

        /// An own commit wakes the task up twice, through its watch and through `acknowledge`. The second time, nothing is new.
        const bool has_news = request || position < acknowledged || !isWatchingNextEntry();
        const UInt64 max_lag = storage.getMaxLogEntries();
        for (size_t max_entries = min_entries_in_one_read; has_news;)
        {
            const Int64 committed = acknowledged;
            /// One watch for each entry is enough, also if many statements ask for the head of a table without news. And not if several entries come
            /// at once: then the watch would be on one that exists, and stay until that is removed.
            EntryWatch second;
            Coordination::WatchCallbackPtr callback;
            const bool is_second_watched
                = second_entry_watch.fired_at && !*second_entry_watch.fired_at && second_entry_watch.entry == position + 2;
            if (!is_second_watched && entries_in_last_read <= 1 && current->keeper->isFeatureEnabled(KeeperFeatureFlag::MULTI_WATCHES))
                callback = makeWatchCallback(second, position + 2);
            /// If this throws, the next attempt goes without the watch. Otherwise each one would leave a callback for the same entry in the client.
            entries_in_last_read = max_entries;
            auto read = readLog(*current, position, max_entries, max_lag, callback);
            if (read)
            {
                entries_in_last_read = read->entries.size();
                if (read->is_second_watched)
                    second_entry_watch = std::move(second);
            }
            if (read && read->is_too_far_behind)
            {
                LOG_WARNING(log, "The replica has applied the log of the table only to the entry {} and is more than {} entries behind "
                    "(`shared_merge_tree_max_log_entries`). It would hold back the log for all replicas, so it closes its epoch and "
                    "joins the table again", position.load(), max_lag);
                if (storage.session->closeLateEpoch(*current, /*was_in_vain=*/ !has_reached_head))
                    read.reset();
                else
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The replica is too far behind the log of the table, and its epoch {} could not be closed", current->epoch.epoch);
            }
            if (!read)
            {
                handleClosedEpoch(*current);
                return;
            }
            for (auto & [number, entry, czxid, ctime] : read->entries)
            {
                oldest_unapplied_time = ctime;
                FailPointInjection::pauseFailPoint(FailPoints::smt_apply_log_pause_before_entry);
                applyEntry(number, entry);
                storage.cleaner->onEntry(number, entry, czxid, ctime);
            }

            if (read->entries.size() < max_entries && position < committed)
            {
                /// This is not the end of the log. This node of Keeper lags behind, or so many entries are lost that no later one was in the
                /// request. Without an error, a query after an own insert would wait for ever.
                if (position < visible_entry)
                {
                    /// The replica does not follow since then.
                    if (!oldest_unapplied_time)
                        if (const auto found = current->table->findEntryAfter(*current->keeper, position))
                            oldest_unapplied_time = found->time_ms;
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} is missing, although the entry {} was committed",
                        current->table->logPath(position + 1), visible_entry);
                }
                visible_entry = committed;
                current->keeper->sync(current->table->logPath());
                continue;
            }

            if (read->entries.size() < max_entries)
            {
                /// The end of the log, so everything that was there when this run began is applied.
                if (!std::exchange(has_reached_head, true))
                    storage.session->onLogApplied();
                /// Under steady inserts there is always a newer entry by now. The next run applies it. Otherwise a run would never end, and
                /// until then nobody else gets the lock, nobody who waits for the head gets an answer, and no position is written.
                if (!isWatchingNextEntry())
                {
                    /// The last read has not found this entry, and the watch is at least as old. If it has fired since, it has scheduled the task.
                    if (second_entry_watch.fired_at && second_entry_watch.entry == position + 1)
                        setNextEntryWatch(std::exchange(second_entry_watch, {}));
                    else if (watchNextEntry(*current))
                        task->schedule();
                }
                /// Only now, because until then the watch still has the time from before this run.
                oldest_unapplied_time = 0;
                break;
            }
            max_entries = getNextReadSize(max_entries, *read);
        }

        {
            std::lock_guard lock(state_mutex);
            completed = std::max(completed, request);
            failures_in_a_row = 0;
        }
        state_changed.notify_all();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot apply the log");
        size_t failures = 0;
        {
            std::lock_guard lock(state_mutex);
            failed = std::max(failed, request);
            failure = std::current_exception();
            ++failed_runs;
            failures = failures_in_a_row++;
        }
        state_changed.notify_all();
        /// If the session or the epoch is gone, `SharedMergeTreeSession` notices that itself and joins again.
        task->scheduleAfter(getRetryDelay(failures));
        return;
    }

    try
    {
        writePosition(*current);
    }
    catch (...)
    {
        /// Queries do not need the position in Keeper. Others only trim the log and delete objects later.
        tryLogCurrentException(log, "Cannot write the position");
        is_published_known = false;
        startPositionPeriod(time(nullptr));
        awaited_position = -1;
        task->scheduleAfter(1000 * position_period_seconds, /*overwrite=*/ false);
    }
}

void SharedMergeTreePartsUpdater::applyEntry(Int64 number, LogEntry & entry)
{
    TrackedParts added;
    /// All earlier entries are applied, so this is the structure from the time of the entry.
    const auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), /*bypass_metadata_cache=*/ true);
    const auto table_version = metadata_snapshot->getMetadataVersion();
    for (auto & record : entry.added)
    {
        auto part = track(record.part);
        repairMetadataVersion(part->record, /*is_detached=*/ false, table_version, *getMutations());
        part->small_files = std::move(record.small_files);
        part->small_files_entry = number;
        part->should_load = entry.type == "insert" && storage.new_parts_loader->shouldLoad(record.part);
        part->is_loading = part->should_load;
        const auto info = part->info;
        added.emplace(info, std::move(part));
    }

    VectorWithMemoryTracking<TrackedPartPtr> removed;
    DetachedChange detached;
    for (const auto & record : entry.detached)
        repairMetadataVersion(
            detached.added.emplace(record.uid, std::make_shared<const PartRecord>(record)).first->second, /*is_detached=*/ true, table_version,
            *getMutations());
    {
        auto lock = storage.readLockParts();
        for (const auto & record : entry.removed)
        {
            if (entry.isDetachedRemoval(record))
            {
                if (!detached_parts.contains(record.uid))
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "The log entry {} removes the unknown detached part {} ({})", number, record.name, record.uid);
                detached.removed.push_back(record.uid);
                continue;
            }
            const auto it = parts.find(MergeTreePartInfo::fromPartName(record.name, storage.format_version));
            if (it == parts.end() || it->second->record->uid != record.uid)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} removes the unknown part {} ({})", number, record.name, record.uid);
            removed.push_back(it->second);
        }
        for (const auto & [info, part] : added)
            if (parts.contains(info))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} adds the part {} again", number, part->record->name);
        for (const auto & [uid, record] : detached.added)
            if (detached_parts.contains(uid))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The log entry {} detaches the part {} ({}) again", number, record->name, uid);
    }

    if (entry.type == "merge")
    {
        std::lock_guard opening_lock(opening_mutex);
        for (const auto & part : removed)
        {
            /// The storage forgets only parts that it knows, so those that are open.
            if (!part->should_load || !(part->part || part->delayed_part))
                continue;
            const auto archive = std::ranges::find(part->record->blobs, DataPartStorageOnDiskPacked::DATA_FILE_NAME, &Blob::path);
            storage.new_parts_loader->onMerged(
                StorageSharedMergeTree::getPartDirectory(part->record->name, part->record->uid), storage.getObjectPath(archive->key));
        }
    }

    std::shared_ptr<SharedMergeTreeMutations> new_mutations;
    if (entry.mutation || !entry.forget_mutations.empty())
    {
        new_mutations = std::make_shared<SharedMergeTreeMutations>(*getMutations());
        /// The mutation of an `ALTER` is there already if the rest of the entry has failed before.
        if (entry.mutation && !new_mutations->getEntries().contains(entry.mutation->id))
            new_mutations->add(parseMutation(*entry.mutation));
        for (const auto & id : entry.forget_mutations)
            new_mutations->forget(id);
        /// As after an `ALTER`.
        awaited_position = number;
    }

    LOG_TRACE(log, "Applying the log entry {} of the type '{}' from the replica {}: {} parts are added, {} are removed",
        number, entry.type, entry.replica, added.size(), removed.size());
    auto kind = entry.type == "insert" ? EntryKind::Insert : EntryKind::Other;
    if (entry.type == "merge")
    {
        UInt64 rows_before = 0;
        UInt64 rows_after = 0;
        for (const auto & part : removed)
            rows_before += part->record->rows;
        for (const auto & [info, part] : added)
            rows_after += part->record->rows;
        /// A merge can remove rows: expired ones, duplicates, or those that the engine combines. With a TTL for columns or with `GROUP BY`, and
        /// in a table for Graphite, it can also change values and keep the number of rows.
        const bool can_change_values = metadata_snapshot->hasAnyColumnTTL() || metadata_snapshot->hasAnyGroupByTTL()
            || storage.merging_params.mode == MergeTreeData::MergingParams::Graphite;
        if (rows_before == rows_after && !can_change_values)
            kind = EntryKind::MergeWithSameRows;
    }
    /// Before anything of this entry is visible. `change` does the rest in one step, but not the new structure.
    if (kind == EntryKind::Other)
        showAllInserts();
    if (entry.type == "alter")
    {
        /// Before the structure. A query that knows a renamed column, but not the mutation, would read defaults from the old parts. The
        /// other way round, it ignores the mutation, because that is newer than its structure.
        if (new_mutations)
        {
            std::lock_guard lock(mutations_mutex);
            mutations = new_mutations;
        }
        storage.applySchema({*entry.metadata, *entry.columns, *entry.metadata_version}, /*is_new=*/ true);
        /// A statement can wait until all replicas have applied it.
        awaited_position = number;
    }
    change(kind, std::move(added), removed, std::move(detached), std::move(new_mutations), {number, entry.id});
    /// Nothing can fail between these two, so no running merge misses that its sources are gone.
    storage.onApplied(entry);
}

void SharedMergeTreePartsUpdater::change(
    EntryKind kind, TrackedParts added, const VectorWithMemoryTracking<TrackedPartPtr> & removed, DetachedChange detached,
    SharedMergeTreeMutationsPtr new_mutations, EntryID last_entry)
{
    const bool is_removal = new_mutations || !removed.empty();
    VectorWithMemoryTracking<TrackedPartPtr> unopened;
    /// The parts that this server has written, and the same ones for the storage.
    VectorWithMemoryTracking<TrackedPartPtr> local;
    MergeTreeData::MutableDataPartsVector added_parts;
    for (const auto & [info, part] : added)
    {
        if (auto local_part = findLocalPart(part->record->uid))
        {
            /// Otherwise the caches would confuse it with another part of the same name.
            chassert(local_part->getNameForCacheKey() == StorageSharedMergeTree::getPartDirectory(part->record->name, part->record->uid));
            added_parts.push_back(std::move(local_part));
            part->small_files.reset();
            local.push_back(part);
            continue;
        }
        unopened.push_back(part);
    }

    /// Never for an own insert, because whoever has sent it to this server sees it at once.
    const UInt64 max_delay_ms = (*storage.getSettings())[MergeTreeSetting::shared_merge_tree_max_loading_delay_ms];
    ListWithMemoryTracking<DelayedInsert> new_delayed_insert;
    if (kind == EntryKind::Insert && local.empty() && !unopened.empty() && max_delay_ms)
        new_delayed_insert.push_back({.entry = last_entry.number, .parts = unopened, .deadline = getTime() + max_delay_ms});
    bool is_delayed = false;

    /// Complete before the parts change, because nothing may throw after that.
    ListWithMemoryTracking<RemovedParts> new_removed_parts;
    for (const auto & part : removed)
    {
        if (new_removed_parts.empty())
            new_removed_parts.emplace_back().entry = last_entry.number;
        new_removed_parts.back().tracked_parts.push_back(part);
    }

    {
        auto lock = storage.lockParts();
        std::lock_guard opening_lock(opening_mutex);

        is_delayed = !new_delayed_insert.empty() && last_entry.number > shown_entry
            && (!delayed_inserts.empty() || new_delayed_insert.front().isLoading());

        /// First the inserts that have to be visible before this entry. Nobody sees the state in between. These are all of them if this entry
        /// becomes visible now, for whatever reason, except for a merge with the same rows: it only needs the inserts whose parts it removes.
        Int64 last_to_show = -1;
        if (kind != EntryKind::MergeWithSameRows && !is_delayed)
            last_to_show = std::numeric_limits<Int64>::max();
        for (const auto & part : removed)
            last_to_show = std::max(last_to_show, part->delayed_entry);
        showInserts(last_to_show, lock);

        MergeTreeData::DataPartsVector removed_parts;
        for (const auto & part : removed)
        {
            if (part->part)
            {
                removed_parts.push_back(part->part);
                new_removed_parts.back().parts.push_back(part->part);
            }
        }

        if (!added_parts.empty() || !removed_parts.empty())
            storage.applyPartChanges(added_parts, removed_parts, lock);

        /// Nothing from here on throws.
        for (const auto & part : removed)
        {
            part->is_removed = true;
            if (!part->part)
                --unopened_count;
            if (!part->is_held)
                part->part.reset();
            parts.erase(part->info);
            if (part->info.isPatch())
            {
                --patches_count;
                ++patches_generation;
            }
        }
        if (!removed_parts.empty())
            has_removed_parts = true;
        removed_parts_in_use.splice(removed_parts_in_use.end(), new_removed_parts);
        for (size_t i = 0; i < local.size(); ++i)
            local[i]->part = added_parts[i];
        for (const auto & [info, _] : added)
        {
            if (info.isPatch())
            {
                ++patches_count;
                ++patches_generation;
            }
        }
        parts.merge(added);
        for (const auto & uid : detached.removed)
            detached_parts.erase(uid);
        detached_parts.merge(detached.added);
        if (is_delayed)
        {
            for (const auto & part : unopened)
                part->delayed_entry = last_entry.number;
            delayed_parts_count += unopened.size();
            delayed_inserts.splice(delayed_inserts.end(), new_delayed_insert);
        }
        else if (!unopened.empty())
        {
            unopened_count += unopened.size();
            ++unopened_generation;
        }
        if (new_mutations)
        {
            std::lock_guard mutations_lock(mutations_mutex);
            mutations.swap(new_mutations);
        }
        position = last_entry.number;
        if (is_removal)
            last_removal = last_entry.number;
        last_applied_id = std::move(last_entry.id);
    }
    last_update_time = time(nullptr);

    {
        std::lock_guard lock(state_mutex);
        for (const auto & part : local)
            local_parts.erase(part->record->uid);
    }
    state_changed.notify_all();
    part_opened.notify_all();
    if (is_delayed)
        showing_task->scheduleAfter(max_delay_ms, /*overwrite=*/ false);

    try
    {
        std::lock_guard opening_lock(opening_mutex);
        for (const auto & part : unopened)
            scheduleOpening(part);
    }
    catch (...)
    {
        /// The change is complete. Only the threads are missing.
        tryLogCurrentException(log, "Cannot open the new parts now, will try again");
        opening_task->scheduleAfter(getRetryDelay(0), /*overwrite=*/ false);
    }
}

bool SharedMergeTreePartsUpdater::DelayedInsert::isLoading() const
{
    return std::ranges::any_of(parts, [](const auto & part) { return part->is_loading; });
}

void SharedMergeTreePartsUpdater::showInserts(Int64 last_entry, DataPartsLock & lock)
{
    const auto end = std::ranges::find_if(delayed_inserts, [&](const auto & insert) { return insert.entry > last_entry; });
    if (end == delayed_inserts.begin())
        return;

    MergeTreeData::MutableDataPartsVector opened;
    for (auto it = delayed_inserts.begin(); it != end; ++it)
        for (const auto & part : it->parts)
            if (part->delayed_part)
                opened.push_back(part->delayed_part);
    if (!opened.empty())
        storage.applyPartChanges(opened, {}, lock);

    /// Nothing from here on throws.
    for (auto it = delayed_inserts.begin(); it != end; ++it)
    {
        for (const auto & part : it->parts)
        {
            part->delayed_entry = -1;
            --delayed_parts_count;
            if (part->delayed_part)
            {
                part->part = std::move(part->delayed_part);
                continue;
            }
            /// From now on, queries wait for it.
            ++unopened_count;
            ++unopened_generation;
        }
    }
    delayed_inserts.erase(delayed_inserts.begin(), end);
    part_opened.notify_all();
}

void SharedMergeTreePartsUpdater::showAllInserts()
{
    auto lock = storage.lockParts();
    std::lock_guard opening_lock(opening_mutex);
    showInserts(std::numeric_limits<Int64>::max(), lock);
}

void SharedMergeTreePartsUpdater::show(Int64 entry)
{
    {
        std::lock_guard opening_lock(opening_mutex);
        shown_entry = std::max(shown_entry, entry);
        if (delayed_inserts.empty() || delayed_inserts.front().entry > entry)
            return;
    }
    auto lock = storage.lockParts();
    std::lock_guard opening_lock(opening_mutex);
    showInserts(entry, lock);
}

void SharedMergeTreePartsUpdater::showLoadedInserts() noexcept
{
    try
    {
        auto lock = storage.lockParts();
        std::lock_guard opening_lock(opening_mutex);
        const UInt64 now = getTime();
        Int64 last_to_show = -1;
        size_t not_loaded = 0;
        for (const auto & insert : delayed_inserts)
        {
            const bool is_loading = insert.isLoading();
            if (is_loading && now < insert.deadline)
                break;
            not_loaded += is_loading;
            last_to_show = insert.entry;
        }
        showInserts(last_to_show, lock);
        ProfileEvents::increment(ProfileEvents::SharedMergeTreeInsertsShownBeforeLoaded, not_loaded);
        if (!delayed_inserts.empty())
            showing_task->scheduleAfter(delayed_inserts.front().deadline - now);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot make new parts visible now, will try again");
        showing_task->scheduleAfter(getRetryDelay(0));
    }
}

void SharedMergeTreePartsUpdater::onLoaded(const TrackedPartPtr & part) noexcept
{
    {
        std::lock_guard opening_lock(opening_mutex);
        if (!std::exchange(part->is_loading, false) || delayed_inserts.empty() || delayed_inserts.front().isLoading())
            return;
    }
    showLoadedInserts();
}

void SharedMergeTreePartsUpdater::scheduleOpening(const TrackedPartPtr & part)
{
    if (part->part || part->delayed_part || part->is_opening || (part->is_removed && !part->is_held) || opening_stopped)
        return;
    part->is_opening = true;
    try
    {
        opening_pool.scheduleOrThrowOnError([this, part] { open(part); });
    }
    catch (...)
    {
        part->is_opening = false;
        throw;
    }
}

void SharedMergeTreePartsUpdater::scheduleAllOpenings()
{
    if (!unopened_count && !delayed_parts_count)
        return;

    try
    {
        auto lock = storage.readLockParts();
        std::lock_guard opening_lock(opening_mutex);
        for (const auto & [_, part] : parts)
            scheduleOpening(part);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot open the parts now, will try again");
        opening_task->scheduleAfter(max_retry_ms, /*overwrite=*/ false);
    }
}

void SharedMergeTreePartsUpdater::open(const TrackedPartPtr & part)
{
    ThreadGroupSwitcher switcher(opening_group, ThreadName::MERGETREE_LOAD_ACTIVE_PARTS);
    FailPointInjection::pauseFailPoint(FailPoints::smt_open_part_pause);

    /// `stop` waits for all jobs, also for those that were still in the queue. If the object storage hangs, each of them would take minutes.
    if (opening_stopped)
    {
        std::lock_guard opening_lock(opening_mutex);
        part->is_opening = false;
        return;
    }

    MergeTreeData::MutableDataPartPtr opened;
    std::exception_ptr error;
    bool is_added = false;
    bool should_schedule_loading = false;
    try
    {
        /// This is only a copy, so the part does not need it. But it can come from a defect of the writer.
        if (part->small_files && !part->record->isMetadata(*part->small_files))
        {
            LOG_WARNING(log, "The small files of the part {} ({}) in the log entry {} are damaged. They are read from the object storage",
                part->record->name, part->record->uid, part->small_files_entry);
            part->small_files.reset();
        }
        /// Without the small files, a request is needed now, so it can be the one for the whole archive.
        const bool load_archive = part->should_load && !part->small_files;
        opened = storage.openPart(*part->record, part->small_files, load_archive);
        should_schedule_loading = part->should_load && !load_archive;
        chassert(opened->getNameForCacheKey() == StorageSharedMergeTree::getPartDirectory(part->record->name, part->record->uid));
        part->small_files.reset();

        is_added = addOpenedPart(part, opened);
    }
    catch (...)
    {
        error = std::current_exception();
        try
        {
            tryLogCurrentException(log, fmt::format("Cannot open the part {}", part->record->name));
            if (isObjectStorageNotFoundException(error))
                error = storage.session->explainMissingObject(
                    fmt::format("{} of the table {}", part->record->name, storage.getStorageID().getNameForLogs()), getProtector());
        }
        catch (...)
        {
            /// For example without memory. The part has to be tried again in any case, and somebody can be waiting for it.
            error = std::current_exception();
        }
    }

    if (is_added && should_schedule_loading)
    {
        /// A pointer that keeps the part would look like a use of it.
        storage.new_parts_loader->schedule(opened, [this, listener = loading_listener, weak_part = std::weak_ptr(part)]
        {
            std::lock_guard lock(listener->mutex);
            if (listener->is_stopped)
                return;
            if (const auto loaded_part = weak_part.lock())
                onLoaded(loaded_part);
        });
    }
    else if (opened && !is_added)
        storage.forgetPart(std::move(opened));

    if (error)
    {
        size_t failures = 0;
        {
            std::lock_guard opening_lock(opening_mutex);
            part->is_opening = false;
            part->error = error;
            failures = part->failures++;
        }
        opening_task->scheduleAfter(getRetryDelay(failures), /*overwrite=*/ false);
    }
    part_opened.notify_all();
    /// It came with the archive, or there is nothing to wait for. An error never hides a part.
    if (!is_added || !should_schedule_loading)
        onLoaded(part);
}

bool SharedMergeTreePartsUpdater::addOpenedPart(const TrackedPartPtr & part, const MergeTreeData::MutableDataPartPtr & opened)
{
    {
        std::lock_guard opening_lock(opening_mutex);
        if (part->delayed_entry >= 0)
        {
            /// The storage gets it when it becomes visible.
            part->delayed_part = opened;
            part->error = nullptr;
            part->is_opening = false;
            return true;
        }
    }

    auto lock = storage.lockParts();
    std::lock_guard opening_lock(opening_mutex);
    bool is_added = false;
    /// The part can have been merged or dropped in the meantime.
    if (!part->is_removed)
    {
        MergeTreeData::MutableDataPartsVector added{opened};
        storage.applyPartChanges(added, {}, lock);
        is_added = true;
        part->part = opened;
        part->error = nullptr;
        --unopened_count;
        /// Its columns are known now.
        if (part->info.isPatch())
            ++patches_generation;
    }
    else if (part->is_held)
    {
        /// Only for the backup. The storage does not know it, so it goes with its last user.
        storage.forgetPart(opened);
        is_added = true;
        part->part = opened;
        part->error = nullptr;
    }
    part->is_opening = false;
    return is_added;
}

SharedMergeTreePartsUpdater::Snapshot SharedMergeTreePartsUpdater::getSnapshot() const
{
    Snapshot res;
    auto lock = storage.readLockParts();
    std::lock_guard opening_lock(opening_mutex);
    res.position = position;
    res.last_removal = last_removal;
    res.mutations = getMutations();
    res.parts.reserve(parts.size() - patches_count);
    res.patches.reserve(patches_count);
    for (const auto & [info, part] : parts)
        (info.isPatch() ? res.patches : res.parts).push_back({info, part->record, part->part, part->part ? nullptr : part->error});
    return res;
}

SharedMergeTreePartsUpdater::Snapshot SharedMergeTreePartsUpdater::getSnapshot(const NameSet & partition_ids) const
{
    auto res = getSnapshot();
    auto is_other = [&](const auto & part) { return !partition_ids.contains(part.info.getOriginalPartitionId()); };
    std::erase_if(res.parts, is_other);
    std::erase_if(res.patches, is_other);
    return res;
}

SharedMergeTreeMutationsPtr SharedMergeTreePartsUpdater::getMutations() const
{
    std::lock_guard lock(mutations_mutex);
    return mutations;
}

size_t SharedMergeTreePartsUpdater::getPartsCount() const
{
    auto lock = storage.readLockParts();
    return parts.size();
}

SharedMergeTreePartsUpdater::DetachedParts SharedMergeTreePartsUpdater::getDetachedParts() const
{
    auto lock = storage.readLockParts();
    return detached_parts;
}

std::shared_ptr<const SharedMergeTree::PartRecord> SharedMergeTreePartsUpdater::tryGetDetachedPart(const String & uid) const
{
    auto lock = storage.readLockParts();
    const auto it = detached_parts.find(uid);
    return it == detached_parts.end() ? nullptr : it->second;
}

SharedMergeTreePartsUpdater::HeldParts SharedMergeTreePartsUpdater::holdParts(const std::optional<NameSet> & partition_ids)
{
    /// A backup has everything that is applied, also what queries do not see yet.
    show(position);
    HeldParts res;
    res.removing_entries = removing_entries;
    auto lock = storage.readLockParts();
    std::lock_guard opening_lock(opening_mutex);
    res.position = position;
    res.mutations = getMutations();
    for (const auto & [info, part] : parts)
    {
        /// The partition of a patch part has another name than the one that it belongs to.
        if (partition_ids && !partition_ids->contains(info.getOriginalPartitionId()))
            continue;
        if (info.isPatch())
        {
            res.patches.push_back(info);
            continue;
        }
        res.parts.push_back(part);
        part->is_held = true;
    }
    return res;
}

MergeTreeData::DataPartPtr SharedMergeTreePartsUpdater::openHeldPart(const TrackedPartPtr & part, const CheckCancelled & check_cancelled)
{
    std::unique_lock lock(opening_mutex);
    chassert(part->is_held);
    const auto failures_before = part->failures;
    while (!part->part)
    {
        if (opening_stopped)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table is shut down");
        if (part->failures > failures_before)
            rethrowCopy(part->error, fmt::format("Cannot open the part {}, which the backup needs", part->record->name));
        /// Nobody else opens a part that was removed.
        scheduleOpening(part);

        part_opened.wait_for(lock, cancellation_period);
        lock.unlock();
        check_cancelled();
        lock.lock();
    }
    return part->part;
}

SharedMergeTreePartsUpdater::Totals SharedMergeTreePartsUpdater::getTotals() const
{
    /// From the records, so it does not matter which parts are open.
    Totals res;
    auto lock = storage.readLockParts();
    for (const auto & [_, part] : parts)
    {
        if (part->delayed_entry >= 0)
            continue;
        if (!part->info.isPatch())
            res.rows += part->record->rows;
        res.bytes += part->record->bytes;
        res.uncompressed_bytes += part->record->uncompressed_bytes;
    }
    return res;
}

bool SharedMergeTreePartsUpdater::wait(
    std::unique_lock<std::mutex> & lock, const CheckCancelled & check_cancelled, const std::function<bool()> & is_done,
    std::optional<UInt64> timeout_ms)
{
    Stopwatch watch;
    while (!is_done())
    {
        if (timeout_ms && watch.elapsedMilliseconds() >= *timeout_ms)
            return false;
        state_changed.wait_for(lock, cancellation_period);
        lock.unlock();
        check_cancelled();
        lock.lock();
    }
    return true;
}

void SharedMergeTreePartsUpdater::throwNotCurrent() const
{
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
        "The replica has lost its session in Keeper or its epoch, so it does not know the newest state of the table. Try again");
}

bool SharedMergeTreePartsUpdater::waitForHead(
    const JoinedPtr & joined_, const CheckCancelled & check_cancelled, std::optional<UInt64> timeout_ms)
{
    std::unique_lock lock(state_mutex);
    if (joined != joined_)
        throwNotCurrent();

    const UInt64 request = ++requested;
    task->schedule();
    if (!wait(lock, check_cancelled, [&] { return completed >= request || failed >= request || joined != joined_; }, timeout_ms))
        return false;
    if (joined != joined_)
        throwNotCurrent();
    if (completed < request)
        rethrowCopy(failure, "Cannot apply the log of the table");
    return true;
}

void SharedMergeTreePartsUpdater::checkCurrent(const JoinedPtr & joined_) const
{
    std::lock_guard lock(state_mutex);
    if (joined != joined_)
        throwNotCurrent();
}

SharedMergeTreePartsUpdater::Snapshot SharedMergeTreePartsUpdater::applyToHead(
    const JoinedPtr & joined_, const NameSet & partition_ids, const CheckCancelled & check_cancelled)
{
    waitForHead(joined_, check_cancelled);
    return getSnapshot(partition_ids);
}

SharedMergeTreePartsUpdater::Snapshot SharedMergeTreePartsUpdater::applyToHeadInBackground(const JoinedPtr & joined_, const NameSet & partition_ids)
{
    UInt64 request = 0;
    {
        std::lock_guard lock(state_mutex);
        if (joined != joined_)
            throwNotCurrent();
        request = ++requested;
    }

    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_updater_pause);
        /// Under steady inserts the task of the updater runs again and again, and could take the lock before this thread every time. But
        /// each run that begins after the request answers it.
        std::unique_lock apply_lock(apply_mutex, std::defer_lock);
        auto is_answered = [&] { return completed >= request || failed >= request || joined != joined_; };
        Stopwatch watch;
        while (!apply_lock.try_lock())
        {
            std::unique_lock lock(state_mutex);
            if (state_changed.wait_for(lock, cancellation_period, is_answered))
                break;
            if (watch.elapsedMilliseconds() >= max_background_wait_ms)
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
                    "Another thread has been applying the log of the table for more than {} ms", max_background_wait_ms);
        }
        if (apply_lock)
            applyLog();
    }

    {
        std::lock_guard lock(state_mutex);
        if (joined != joined_)
            throwNotCurrent();
        if (completed < request)
        {
            if (failed >= request)
                rethrowCopy(failure, "Cannot apply the log of the table");
            /// The epoch was closed.
            throwNotCurrent();
        }
    }
    return getSnapshot(partition_ids);
}

void SharedMergeTreePartsUpdater::schedule()
{
    task->schedule();
}

void SharedMergeTreePartsUpdater::acknowledge(Int64 entry, const String & id, Durability durability)
{
    {
        std::lock_guard lock(state_mutex);
        if (last_acknowledged.number < entry)
            last_acknowledged = {entry, id};
        acknowledged = last_acknowledged.number;
    }
    /// The watch does the same, but it needs a round trip.
    task->schedule();
    if (durability == Durability::ObjectStorage)
        storage.waitForRecovery(entry);
}

void SharedMergeTreePartsUpdater::waitForEntry(Int64 entry, const CheckCancelled & check_cancelled)
{
    if (position >= entry)
        return;

    std::unique_lock lock(state_mutex);
    const size_t failed_runs_before = failed_runs;
    wait(lock, check_cancelled, [&] { return position >= entry || !joined || failed_runs > failed_runs_before; });
    if (position >= entry)
        return;
    if (!joined)
        throwNotCurrent();
    rethrowCopy(failure, "Cannot apply the log of the table");
}

bool SharedMergeTreePartsUpdater::tryWaitForEntry(Int64 entry, UInt64 timeout_ms)
{
    std::unique_lock lock(state_mutex);
    state_changed.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&] { return position >= entry || !joined; });
    return position >= entry;
}

void SharedMergeTreePartsUpdater::waitForQuery(
    bool sequential_consistency, bool needs_all_inserts, const JoinedPtr & joined_, const CheckCancelled & check_cancelled)
{
    if (sequential_consistency)
        waitForHead(joined_, check_cancelled);
    else
        waitForEntry(acknowledged, check_cancelled);
    if (sequential_consistency || needs_all_inserts)
        show(position);

    checkReadable();
}

bool SharedMergeTreePartsUpdater::isReadable() const
{
    std::lock_guard lock(state_mutex);
    return readable;
}

void SharedMergeTreePartsUpdater::checkReadable() const
{
    if (!isReadable())
        throwNotCurrent();
}

bool SharedMergeTreePartsUpdater::isAnyPartInUse() const
{
    /// The list that queries share holds each part too. The end of this lock drops it.
    {
        auto lock = storage.lockParts();
    }

    /// The parts of a backup need not be open, and the storage does not know those that were opened after their removal.
    {
        std::lock_guard apply_lock(apply_mutex);
        for (const auto & entry : removed_parts_in_use)
            if (std::ranges::any_of(entry.tracked_parts, [](const auto & part) { return !part.expired(); }))
                return true;
    }

    auto lock = storage.readLockParts();
    std::lock_guard opening_lock(opening_mutex);
    if (std::ranges::any_of(parts, [](const auto & part) { return part.second->is_held && part.second.use_count() > 1; }))
        return true;
    return std::ranges::any_of(storage.data_parts_by_info, [&](const auto & part)
    {
        const auto it = parts.find(part->info);
        const bool is_tracked = it != parts.end() && it->second->part == part;
        return part.use_count() > (is_tracked ? 2 : 1);
    });
}

MergeTreeData::DataPartsVector SharedMergeTreePartsUpdater::getOpenedParts(
    const CheckCancelled & check_cancelled, const std::optional<String> & partition_id, SharedMergeTreeMutationsPtr * mutations_of_state)
{
    return waitForOpenedParts(check_cancelled, /*shows_delayed_inserts=*/ true, partition_id, mutations_of_state);
}

MergeTreeData::DataPartsVector SharedMergeTreePartsUpdater::getVisibleParts(const CheckCancelled & check_cancelled)
{
    return waitForOpenedParts(check_cancelled, /*shows_delayed_inserts=*/ false, /*partition_id=*/ {}, /*mutations_of_state=*/ nullptr);
}

MergeTreeData::DataPartsVector SharedMergeTreePartsUpdater::waitForOpenedParts(
    const CheckCancelled & check_cancelled, bool shows_delayed_inserts, const std::optional<String> & partition_id,
    SharedMergeTreeMutationsPtr * mutations_of_state)
{
    while (true)
    {
        /// An insert that is applied after this can be left out. It is newer than everything that the caller has waited for.
        if (shows_delayed_inserts)
            show(position);

        VectorWithMemoryTracking<TrackedPartPtr> snapshot;
        VectorWithMemoryTracking<size_t> failures_before;
        {
            auto lock = storage.readLockParts();
            std::lock_guard opening_lock(opening_mutex);
            if (mutations_of_state)
                *mutations_of_state = getMutations();
            for (const auto & [info, part] : parts)
            {
                if (part->delayed_entry >= 0 || (partition_id && info.getOriginalPartitionId() != *partition_id))
                    continue;
                snapshot.push_back(part);
                failures_before.push_back(part->failures);
                /// Does not wait for the next retry.
                scheduleOpening(part);
            }
        }

        std::unique_lock lock(opening_mutex);
        MergeTreeData::DataPartsVector res;
        res.reserve(snapshot.size());
        while (res.size() < snapshot.size())
        {
            const auto & part = *snapshot[res.size()];
            /// Before `part`, because a backup can have opened it since. Only the pointers of the backup keep the objects of such a part. It cannot
            /// be added to `RemovedParts::parts`: `open` would have to wait for `apply_mutex`, which is held during requests to Keeper.
            if (part.is_removed)
                break;
            if (part.part)
            {
                res.push_back(part.part);
                continue;
            }
            if (opening_stopped)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table is shut down");
            if (part.failures > failures_before[res.size()])
                rethrowCopy(part.error, fmt::format("Cannot open the part {}, which the query needs", part.record->name));

            part_opened.wait_for(lock, cancellation_period);
            lock.unlock();
            check_cancelled();
            lock.lock();
        }

        /// Otherwise a part was removed before it was opened. The next state does not need it.
        if (res.size() == snapshot.size())
            return res;
    }
}

void SharedMergeTreePartsUpdater::schedulePositionWrite()
{
    task->schedule();
}

void SharedMergeTreePartsUpdater::publishPosition(Int64 entry)
{
    Int64 current = awaited_position;
    while (current < entry && !awaited_position.compare_exchange_weak(current, entry))
        ;
    task->schedule();
}

SharedMergeTreePartsUpdater::Floor SharedMergeTreePartsUpdater::pinFloor()
{
    /// Every insert, merge and statement comes through here just before its commit is sent.
    storage.recovery->lookBeforeCommit();

    std::lock_guard lock(floors->mutex);
    Floor res{position, {}};
    const auto it = floors->positions.insert(res.position);
    /// Points to something, because a pin without an object looks like none.
    res.pin = std::shared_ptr<void>(floors.get(), [state = floors, it](void *)
    {
        std::lock_guard unpin_lock(state->mutex);
        state->positions.erase(it);
    });
    return res;
}

bool SharedMergeTreePartsUpdater::RemovedParts::isInUse() const
{
    return isHeld() || std::ranges::any_of(parts, [](const auto & part) { return !part.expired(); });
}

bool SharedMergeTreePartsUpdater::RemovedParts::isHeld() const
{
    return std::ranges::any_of(tracked_parts, [](const auto & part) { return !part.expired(); });
}

void SharedMergeTreePartsUpdater::forgetRemovedParts() noexcept
{
    try
    {
        FailPointInjection::pauseFailPoint(FailPoints::smt_remove_parts_pause);
        /// Before the parts are listed, because an entry can remove more of them at any time.
        has_removed_parts = false;
        if (storage.removeUnusedParts())
            has_removed_parts = true;
    }
    catch (...)
    {
        /// They count as used until the next attempt.
        has_removed_parts = true;
        tryLogCurrentException(log, "Cannot remove unused parts from memory");
    }
    forgetting = Forgetting::Done;
    task->schedule();
}

void SharedMergeTreePartsUpdater::startForgetting(time_t now)
{
    forgetting = Forgetting::Running;
    forgetting_since = now;
    forgetting_task->schedule();
}

bool SharedMergeTreePartsUpdater::tryForgetRemovedParts(time_t now)
{
    if (forgetting == Forgetting::No && has_removed_parts)
        startForgetting(now);

    if (forgetting == Forgetting::Running)
    {
        const time_t end = forgetting_since + position_period_seconds;
        if (now < end)
        {
            task->scheduleAfter(1000 * (end - now), /*overwrite=*/ false);
            return false;
        }
        /// It takes too long. The parts that are left count as used.
        return true;
    }

    forgetting = Forgetting::No;
    return true;
}

void SharedMergeTreePartsUpdater::startPositionPeriod(time_t now)
{
    position_write_time = now;
    /// The replicas of a table must not write all at the same time.
    position_jitter = thread_local_rng();
}

time_t SharedMergeTreePartsUpdater::getNextPositionWrite(time_t now) const
{
    auto get_end = [&](time_t period) { return position_write_time + period + static_cast<time_t>(position_jitter % period); };
    const auto earliest = get_end(position_period_seconds);
    if (now < earliest)
        return earliest;

    Int64 max_entries = max_unpublished_entries;
    fiu_do_on(FailPoints::smt_unpublished_entries_limit_is_three, { max_entries = 3; });
    if (!is_published_known || position - published.applied > max_entries || storage.canStatementsWaitForPosition())
        return earliest;
    const time_t lifetime = (*storage.getSettings())[MergeTreeSetting::old_parts_lifetime].totalSeconds();
    return get_end(std::clamp(lifetime / position_periods_in_lifetime, position_period_seconds, max_position_period_seconds));
}

void SharedMergeTreePartsUpdater::writePosition(const Joined & current)
{
    /// Only in the session that has `active`: `joined` is empty as long as the epoch is only kept by signs of life. Whoever observes
    /// the epoch relies on this, because a write of the position is not a sign of life.

    /// Before anything else: after each entry, the rest would look at all removed parts that are still in use, which can be thousands.
    const time_t now = time(nullptr);
    if (auto next_run = getNextPositionWrite(now); now < next_run && published.applied >= awaited_position)
    {
        /// The removed parts leave the memory more often than that.
        if (forgetting == Forgetting::Done)
            forgetting = Forgetting::No;
        if (has_removed_parts)
        {
            const time_t next_forgetting = forgetting_since + position_period_seconds;
            if (forgetting == Forgetting::No && now >= next_forgetting)
                startForgetting(now);
            next_run = std::min(next_run, now < next_forgetting ? next_forgetting : now + position_period_seconds);
        }
        task->scheduleAfter(1000 * (next_run - now), /*overwrite=*/ false);
        return;
    }

    if (!tryForgetRemovedParts(now))
        return;
    {
        std::lock_guard lock(state_mutex);
        parts_of_closed_epochs.remove_if([](const auto & entry) { return !entry.isInUse(); });
    }

    /// The marks come first: with older marks than the position, only less is final.
    Position record;
    record.resolved = current.attempts->getResolved();
    /// No entry is applied during this function, so each removed part that is still in use belongs to an entry in the list.
    removed_parts_in_use.remove_if([](const auto & entry) { return !entry.isInUse(); });
    for (const auto & entry : removed_parts_in_use)
        record.in_use.push_back(entry.entry);
    *removing_entries = std::ranges::count_if(removed_parts_in_use, &RemovedParts::isHeld);
    {
        std::lock_guard lock(floors->mutex);
        record.applied = position;
        if (!floors->positions.empty())
            record.applied = std::min(record.applied, *floors->positions.begin());
    }
    /// Nobody wakes this task when the last query ends that reads a removed part.
    if (has_removed_parts || !removed_parts_in_use.empty())
        task->scheduleAfter(1000 * position_period_seconds, /*overwrite=*/ false);
    /// A commit of this server can still hold the floor, although its entry was applied already.
    if (record.applied < awaited_position)
        task->scheduleAfter(pinned_position_period_ms);
    if (is_published_known && record.applied == published.applied && record.in_use == published.in_use
        && !current.attempts->isWorthPublishing(published.resolved))
        return;

    const auto path = current.table->positionPath(current.epoch.epoch);
    if (!is_published_known)
    {
        /// Whether the last write has arrived is unknown.
        published = parseRecord<Position>(current.keeper->get(path));
        is_published_known = true;
    }

    /// Only this process writes the node, so the number of writes is also its version.
    record.writes = published.writes + 1;
    current.keeper->multi({
        current.table->checkEpoch(current.epoch),
        zkutil::makeSetRequest(path, serializeRecord(record), static_cast<Int32>(published.writes))});
    fiu_do_on(FailPoints::smt_position_write_lose_reply,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected loss of the reply after the position was written");
    });
    published = std::move(record);
    startPositionPeriod(now);
}

MergeTreeData::MutableDataPartPtr SharedMergeTreePartsUpdater::findLocalPart(const String & uid) const
{
    std::lock_guard lock(state_mutex);
    const auto it = local_parts.find(uid);
    return it == local_parts.end() ? nullptr : it->second;
}

void SharedMergeTreePartsUpdater::addLocalPart(const String & uid, MergeTreeData::MutableDataPartPtr part)
{
    std::lock_guard lock(state_mutex);
    local_parts.emplace(uid, std::move(part));
}

void SharedMergeTreePartsUpdater::removeLocalPart(const String & uid)
{
    std::lock_guard lock(state_mutex);
    local_parts.erase(uid);
}

String SharedMergeTreePartsUpdater::getLastFailure() const
{
    std::lock_guard lock(state_mutex);
    return failures_in_a_row ? getExceptionMessage(failure, /*with_stacktrace=*/ false) : "";
}

size_t SharedMergeTreePartsUpdater::getUnresolvedCount() const
{
    std::lock_guard lock(state_mutex);
    return unresolved.size() + resolving_commits;
}

SharedMergeTreePartsUpdater::Unresolved::Unresolved(Commit commit_, Attempts attempts_)
    : commit(std::move(commit_)), attempts(std::move(attempts_))
{
    chassert(!attempts.empty());
}

SharedMergeTreePartsUpdater::Unresolved::Unresolved(Commit commit_, SharedMergeTreePartAttemptPtr attempt)
    : commit(std::move(commit_))
{
    attempts.push_back(std::move(attempt));
}

String SharedMergeTreePartsUpdater::Unresolved::describe() const
{
    const auto uid = attempts.front()->uid();
    return attempts.size() == 1 ? fmt::format("the part {}", uid) : fmt::format("{} parts, the first one is {},", attempts.size(), uid);
}

void SharedMergeTreePartsUpdater::addUnresolved(Unresolved commit)
{
    if (keepUnresolved(commit))
    {
        resolving_task->schedule();
        return;
    }
    /// Its epoch is over. Without its floor, the position of the next one can go on.
    commit = {};
    task->schedule();
}

bool SharedMergeTreePartsUpdater::keepUnresolved(Unresolved & commit)
{
    {
        std::lock_guard lock(state_mutex);
        /// Without a session the epoch usually goes on in the next one. If it does not, `activate` cleans up.
        if (!joined || joined->epoch.epoch == commit.epoch())
        {
            unresolved.push_back(std::move(commit));
            return true;
        }
    }
    forgetLocalParts(commit);
    return false;
}

MergeTreeData::MutableDataPartPtr SharedMergeTreePartsUpdater::takeLocalPart(const String & uid)
{
    std::lock_guard lock(state_mutex);
    const auto it = local_parts.find(uid);
    if (it == local_parts.end())
        return {};
    auto part = std::move(it->second);
    local_parts.erase(it);
    return part;
}

void SharedMergeTreePartsUpdater::forgetLocalParts(const Unresolved & commit)
{
    for (const auto & attempt : commit.attempts)
        if (auto part = takeLocalPart(attempt->uid()))
            storage.forgetPart(std::move(part));
}

void SharedMergeTreePartsUpdater::resolveCommits(std::optional<UInt64> max_ms)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreePartsUpdater::resolveCommits");
    if (max_ms)
        is_shutdown_resolving = true;
    std::lock_guard resolving_lock(resolving_mutex);
    /// Whatever is not handed back below is never asked about again, so its objects would stay.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    JoinedPtr current;
    VectorWithMemoryTracking<Unresolved> commits;
    {
        std::lock_guard lock(state_mutex);
        /// Without a session `resume` or `activate` goes on with them.
        if (!joined || unresolved.empty())
            return;
        current = joined;
        commits.swap(unresolved);
        resolving_commits = commits.size();
    }

    const Stopwatch watch;
    auto may_go_on = [&] { return max_ms ? watch.elapsedMilliseconds() < *max_ms : !is_shutdown_resolving; };
    bool has_failed = false;
    for (auto & commit : commits)
    {
        SCOPE_EXIT({
            std::lock_guard lock(state_mutex);
            --resolving_commits;
        });
        if (!current->keeper->expired() && may_go_on()
            && current->epoch.epoch == commit.epoch())
        {
            const auto what = commit.describe();
            try
            {
                fiu_do_on(FailPoints::smt_keep_unknown_outcome,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure to ask Keeper about a commit");
                });
                if (!std::visit([&](auto & sent) { return sent->wasSentIn(*current->keeper); }, commit.commit))
                    for (const auto & attempt : commit.attempts)
                        attempt->setReplyLost();
                if (const auto sequence = std::visit([&](auto & sent) { return sent->resolve(*current->keeper); }, commit.commit))
                {
                    LOG_INFO(log, "The commit of {} had succeeded with the log entry {}, although its reply was lost", what, *sequence);
                    for (const auto & attempt : commit.attempts)
                        attempt->setCommitted();
                }
                else
                {
                    LOG_INFO(log, "The commit of {} has failed, and this is final", what);
                    for (const auto & attempt : commit.attempts)
                    {
                        auto part = takeLocalPart(attempt->uid());
                        attempt->discard();
                        if (part)
                            storage.forgetPart(std::move(part));
                    }
                }
                continue;
            }
            catch (...)
            {
                const auto code = getCurrentExceptionCode();
                if (code == ErrorCodes::UNKNOWN_STATUS_OF_INSERT || code == ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION)
                {
                    /// The evidence is gone, for example an entry of the log. So the position does not wait for it any more. If the log
                    /// has the entry after all, the part is read from its objects.
                    tryLogCurrentException(log, fmt::format("Nobody can tell any more whether {} was committed, so the objects stay", what));
                    forgetLocalParts(commit);
                    continue;
                }
                tryLogCurrentException(log, fmt::format("Cannot find out yet whether {} was committed", what));
                has_failed = true;
            }
        }
        keepUnresolved(commit);
    }

    resolving_failures = has_failed ? resolving_failures + 1 : 0;
    if (has_failed)
        resolving_task->scheduleAfter(getRetryDelay(resolving_failures));
    /// Without its floor, the position can go on. A commit whose outcome nobody can tell keeps its floor until it is destroyed. So
    /// this comes first: the task would still see the floor, and nothing would wake it up again.
    commits.clear();
    task->schedule();
}

}
