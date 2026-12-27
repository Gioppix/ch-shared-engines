#include <Storages/StorageSharedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/ReadColumns.h>
#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/thread_local_rng.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>


/// `ALTER ... UPDATE`, `DELETE` and similar for `SharedMergeTree`.

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int KEEPER_EXCEPTION;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char smt_forget_done_mutations_early[];
    extern const char smt_mutation_pause_before_commit[];
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool count_affected_rows_in_mutations;
    extern const MergeTreeSettingsUInt64 finished_mutations_to_keep;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 replicated_max_mutations_in_one_entry;
}

namespace Setting
{
    extern const SettingsUInt64 mutations_sync;
}

using SharedMergeTree::LogEntry;
using Refused = SharedMergeTreeKeeper::Refused;

namespace
{

constexpr UInt64 check_open_blocks_ms = 500;
constexpr UInt64 max_wait_ms = 1000;
constexpr UInt64 forget_mutations_period_ms = 60'000;
constexpr size_t max_forgotten_mutations_in_entry = 100;
/// A query takes the parts first and the mutations a moment later. If a mutation is forgotten in between, a part that is still old would be
/// read as if there was nothing to change in it. And a client can still wait for the mutation.
constexpr time_t min_age_of_forgotten_mutation = 300;

using FirstVersions = UnorderedMapWithMemoryTracking<String, Int64>;

/// The lowest data version of the parts of each partition. A patch part changes no other part by itself, so it is left out.
FirstVersions getFirstVersions(const SharedMergeTreePartsUpdater::Snapshot & snapshot)
{
    FirstVersions result;
    for (const auto & part : snapshot.parts)
    {
        if (part.info.isPatch())
            continue;
        auto [it, inserted] = result.emplace(part.info.getPartitionId(), part.info.getDataVersion());
        if (!inserted)
            it->second = std::min(it->second, part.info.getDataVersion());
    }
    return result;
}

/// Whether `versions` has a number below the one of the mutation in one of its partitions.
bool hasLower(const auto & versions, const ReplicatedMergeTreeMutationEntry & mutation)
{
    return std::ranges::any_of(mutation.block_numbers, [&](const auto & number)
    {
        const auto it = versions.find(number.first);
        return it != versions.end() && it->second < number.second;
    });
}

/// `MutateTask` compares names to find out what depends on a column that it writes, so it misses an index or a TTL that reads only a subcolumn,
/// such as `a.x` of a `Tuple` or `a.size0` of an `Array`. The index is left out of the new part, and a merge or `MATERIALIZE INDEX` builds it
/// again. The times of all TTLs are calculated from the new values.
void addCommandsForSubcolumns(const StorageInMemoryMetadata & metadata, MutationCommands & commands)
{
    const auto & columns = metadata.getColumns();
    NameSet changed;
    for (const auto & command : commands)
    {
        if (command.type == MutationCommand::READ_COLUMN || command.type == MutationCommand::DROP_COLUMN
            || command.type == MutationCommand::MATERIALIZE_COLUMN)
            changed.insert(command.column_name);
        if (const auto alter = command.ast(); alter && alter->update_assignments)
            for (const auto & assignment : alter->update_assignments->children)
                changed.insert(assignment->as<const ASTAssignment &>().column_name);
    }

    /// Also if the column of the subcolumn is calculated from a changed one.
    auto reads_changed_subcolumn = [&](const auto & names)
    {
        return std::ranges::any_of(names, [&](const String & name)
        {
            const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
            if (!column || !column->isSubcolumn())
                return false;
            SharedMergeTree::ReadColumns read(columns);
            read.add(column->getNameInStorage());
            return std::ranges::any_of(read.get(), [&](const auto & entry) { return changed.contains(entry.first); });
        });
    };

    bool executes_ttl = std::ranges::contains(commands, MutationCommand::MATERIALIZE_TTL, &MutationCommand::type);
    IdentifierNameSet ttl_names;
    if (const auto & ttl = metadata.getTableTTLs().definition_ast)
        ttl->collectIdentifierNames(ttl_names);
    for (const auto & column : columns)
        if (column.ttl)
            column.ttl->collectIdentifierNames(ttl_names);
    if (!executes_ttl && reads_changed_subcolumn(ttl_names))
    {
        commands.push_back({.type = MutationCommand::MATERIALIZE_TTL});
        executes_ttl = true;
    }
    /// The TTL of a column clears its values.
    if (executes_ttl || std::ranges::any_of(ttl_names, [&](const auto & name) { return changed.contains(name); }))
        for (const auto & column : columns)
            if (column.ttl)
                changed.insert(column.name);

    for (const auto & index : metadata.getSecondaryIndices())
        if (reads_changed_subcolumn(index.expression->getRequiredColumns()))
            commands.push_back({.type = MutationCommand::DROP_INDEX, .index_name = index.name, .column_name = index.name});
}

}

Strings StorageSharedMergeTree::getPartitionsToMutate(
    const SharedMergeTreeKeeper::MutationsView & view, const MutationCommands & commands, const ContextPtr & query_context) const
{
    std::unordered_set<String> analyzed;
    const auto affected = getPartitionIdsAffectedByCommands(commands, query_context, /*commands_run_in_background=*/ true, &analyzed);
    if (!affected)
        return view.partitions;

    const bool has_predicate = std::ranges::any_of(commands, [](const auto & command)
    {
        auto alter = command.ast();
        return alter && !alter->partition && !alter->partitions && alter->predicate;
    });
    Strings result;
    for (const auto & partition : view.partitions)
        /// A predicate says nothing about a partition whose parts this server has not seen yet.
        if (affected->contains(partition) || (has_predicate && !analyzed.contains(partition)))
            result.push_back(partition);
    return result;
}

Int64 StorageSharedMergeTree::commitMutation(
    ReplicatedMergeTreeMutationEntry & mutation, const ContextPtr & query_context, const CheckCancelled & check_cancelled)
{
    /// The interpreter has checked the commands against this one.
    const auto checked_metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ false);
    Int32 checked_version = checked_metadata->getMetadataVersion();
    while (true)
    {
        check_cancelled();
        const auto joined = session->getJoined();
        const auto & table = *joined->table;

        const auto metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
        if (metadata->getMetadataVersion() != checked_version)
        {
            /// Otherwise a mutation could name a column that was dropped in the meantime, and would never end.
            auto validation_context = Context::createCopy(query_context);
            validation_context->setAnalyzingBackgroundExpressions(true);
            MutationsInterpreter(
                std::static_pointer_cast<MergeTreeData>(shared_from_this()), metadata, mutation.commands, validation_context,
                MutationsInterpreter::Settings(false)).validate();
            checked_version = metadata->getMetadataVersion();
        }

        const auto view = table.readMutations(*joined->keeper);
        const auto partitions = getPartitionsToMutate(view, mutation.commands, query_context);
        const auto fence = session->makeFence(*joined);
        const auto commit = table.allocateMutation(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, view, partitions, fence);
        if (!commit)
        {
            LOG_DEBUG(log, "Another mutation or a new partition was faster than the mutation {}, trying again", view.mutations.next);
            continue;
        }

        mutation.znode_name = commit->mutationID();
        mutation.block_numbers = commit->blockNumbers();
        mutation.create_time = time(nullptr);
        LogEntry entry;
        entry.type = "mutation";
        entry.epoch = joined->epoch.epoch;
        entry.id = fence.toString();
        entry.replica = session->getIdentity().replica;
        entry.created = mutation.create_time;
        entry.mutation = SharedMergeTree::Mutation{mutation.znode_name, mutation.toString()};
        entry.resolved = joined->attempts->getResolved();

        FailPointInjection::pauseFailPoint(FailPoints::smt_mutation_pause_before_commit);
        const auto result = commit->send(entry, updater->pinFloor(), checked_version);

        std::optional<Int64> sequence;
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            sequence = committed->sequence;
        else if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
            sequence = waitForOutcome(*joined, entry.type, unknown->error, [&](auto & keeper) { return commit->resolve(keeper); }, check_cancelled);
        else
        {
            const auto & refused = std::get<Refused>(result);
            switch (refused.reason)
            {
                case Refused::Reason::Mutations:
                case Refused::Reason::Fence:
                    break;
                case Refused::Reason::Metadata:
                    /// The new structure has to be known here before the commands can be checked again. An `ALTER` changes the node
                    /// together with the log. If the log has nothing new, every further try would be refused too.
                    updater->waitForHead(joined, check_cancelled);
                    if (const auto metadata = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
                        metadata->getMetadataVersion() == checked_version)
                        throw Exception(ErrorCodes::KEEPER_EXCEPTION,
                            "The mutation was not created, because Keeper has refused it at the path {}, but the log has no newer structure than "
                            "the version {}", refused.path, checked_version);
                    break;
                case Refused::Reason::Epoch:
                    updater->handleClosedEpoch(*joined);
                    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The mutation was not created, because the replica has lost its epoch {}", joined->epoch.epoch);
                default:
                    throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The mutation was not created, because Keeper has refused it at the path {}: {}",
                        refused.path, Coordination::errorMessage(refused.code));
            }
        }
        if (sequence)
        {
            updater->acknowledge(*sequence, entry.id);
            LOG_INFO(log, "Created the mutation {} with the log entry {}, block numbers: {}",
                mutation.znode_name, *sequence, mutation.getBlockNumbersForLogs());
            return *sequence;
        }
        LOG_DEBUG(log, "The mutation {} was not committed, trying again with new block numbers", mutation.znode_name);
    }
}

void StorageSharedMergeTree::mutate(const MutationCommands & commands, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::mutate");
    if (query_context->getZooKeeperMetadataTransaction())
        throwNotImplemented("mutations in a Replicated database");

    const auto query_status = query_context->getProcessListElementSafe();
    auto check_cancelled = [&]
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    delayMutationOrThrowIfNeeded(nullptr, query_context);

    ReplicatedMergeTreeMutationEntry mutation;
    mutation.source_replica = session->getIdentity().replica;
    mutation.commands = commands;
    /// So every replica, and every retry here, understands the same partitions.
    resolvePartitionIdsOfScopedCommands(mutation.commands, query_context);

    const auto entry = commitMutation(mutation, query_context, check_cancelled);
    updater->waitForEntry(entry, check_cancelled);
    waitForDoneMutation(mutation.znode_name, query_context->getSettingsRef()[Setting::mutations_sync], check_cancelled);
}

void StorageSharedMergeTree::waitForDoneMutation(const String & id, UInt64 mutations_sync, const CheckCancelled & check_cancelled)
{
    if (!mutations_sync)
        return;

    LOG_INFO(log, "Waiting for the mutation {}", id);
    Int64 done_position = -1;
    {
        std::unique_lock lock(mutation_statuses_mutex);
        while (true)
        {
            check_cancelled();
            std::optional<MergeTreeMutationStatus> status;
            const auto it = mutation_statuses.find(id);
            if (updater->getMutations()->getEntries().contains(id) || (it != mutation_statuses.end() && it->second.is_done))
            {
                status.emplace();
                if (it != mutation_statuses.end())
                {
                    status->is_done = it->second.is_done;
                    status->latest_failed_part = it->second.latest_failed_part;
                    status->latest_fail_reason = it->second.latest_fail_reason;
                    done_position = it->second.done_position;
                }
            }
            checkMutationStatus(status, {id});
            if (status->is_done)
                break;
            mutation_statuses_changed.wait_for(lock, std::chrono::milliseconds(max_wait_ms));
        }
    }
    if (mutations_sync >= 2)
        waitForActiveReplicas(done_position, check_cancelled);
}

void StorageSharedMergeTree::runMutationsTask()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::runMutationsTask");
    bool try_again = true;
    bool has_too_many = false;
    try
    {
        /// Without a session there is nothing to do. The next join schedules this again.
        const auto joined = session->tryGetJoined();
        try_again = joined && findDoneMutations(joined);
        has_too_many = joined && forgetDoneMutations();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot find out which mutations are done, will try again", LogsLevel::information);
    }
    if (try_again)
        mutations_task->scheduleAfter(check_open_blocks_ms);
    else if (has_too_many)
        /// Not all replicas at the same time.
        mutations_task->scheduleAfter(forget_mutations_period_ms / 2 + thread_local_rng() % forget_mutations_period_ms);
}

bool StorageSharedMergeTree::findDoneMutations(const SharedMergeTreeSession::JoinedPtr & joined)
{
    auto snapshot = updater->getSnapshot();
    const auto & entries = snapshot.mutations->getEntries();

    VectorWithMemoryTracking<SharedMergeTreeMutations::EntryPtr> unfinished;
    {
        std::lock_guard lock(mutation_statuses_mutex);
        std::erase_if(mutation_statuses, [&](const auto & status) { return !entries.contains(status.first); });
        for (const auto & [id, entry] : entries)
            if (auto it = mutation_statuses.find(id); it == mutation_statuses.end() || !it->second.is_done)
                unfinished.push_back(entry);
    }

    /// Without a request, as long as this server knows a part that is not mutated.
    const auto known_versions = getFirstVersions(snapshot);
    std::erase_if(unfinished, [&](const auto & entry) { return hasLower(known_versions, *entry); });
    if (unfinished.empty())
        return false;

    NameSet partitions;
    for (const auto & entry : unfinished)
        for (const auto & [partition, _] : entry->block_numbers)
            partitions.insert(partition);

    /// The order is important. A block that is not open any more was either committed, and then its part is in the log, or it will
    /// never exist. And every later block has a higher number than the mutation.
    const auto open_blocks = joined->table->readFirstOpenBlocks(*joined->keeper, Strings(partitions.begin(), partitions.end()));
    snapshot = updater->applyToHeadInBackground(joined, partitions);
    const auto versions = getFirstVersions(snapshot);

    bool waits_for_block = false;
    bool has_done = false;
    const auto now = time(nullptr);
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & entry : unfinished)
    {
        /// The next entry that changes these parts schedules the task again.
        if (hasLower(versions, *entry))
            continue;
        if (hasLower(open_blocks, *entry))
        {
            waits_for_block = true;
            continue;
        }
        auto & status = mutation_statuses[entry->znode_name];
        status.is_done = true;
        status.finish_time = now;
        status.done_position = snapshot.last_removal;
        has_done = true;
        LOG_INFO(log, "The mutation {} is done", entry->znode_name);
    }
    mutation_statuses_changed.notify_all();
    /// For the statements on other replicas that wait for all of them.
    if (has_done)
        updater->publishPosition(snapshot.last_removal);
    return waits_for_block;
}

Strings StorageSharedMergeTree::getPartitionsWithMutations(UInt64 max_bytes)
{
    /// Usually all that this function does.
    if (updater->getMutations()->empty() || !max_bytes)
        return {};

    const auto now = SharedMergeTreeMergeHints::getTime();
    const auto snapshot = updater->getSnapshot();
    NameSet partitions;
    for (const auto & part : snapshot.parts)
    {
        const auto partition_id = part.info.getPartitionId();
        if (part.part && !partitions.contains(partition_id) && part.record->bytes <= max_bytes
            && snapshot.mutations->getNextMutationVersion(partition_id, part.info.getDataVersion())
            && !merge_hints.isPostponed(part.record->name, now) && !merge_hints.isPartitionPostponed(partition_id, now, /*for_mutations=*/ true))
            partitions.insert(partition_id);
    }
    Strings result(partitions.begin(), partitions.end());
    /// As for merges.
    std::ranges::shuffle(result, thread_local_rng);
    return result;
}

std::optional<SharedMergeTreeMergeTask::Selected> StorageSharedMergeTree::selectMutation(
    const SharedMergeTreeSession::JoinedPtr & joined, const String & partition_id, UInt64 max_bytes, const CheckCancelled & check_cancelled)
{
    const auto settings = getSettings();
    SharedMergeTreeMergeTask::Selected res;
    res.table_lock = lockForShare(RWLockImpl::NO_QUERY, (*settings)[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    const auto candidates = readMergeCandidates(joined, partition_id, check_cancelled, /*in_schedule_pool=*/ true, /*for_mutations=*/ true);
    res.metadata_snapshot = candidates.metadata_snapshot;
    const auto now = SharedMergeTreeMergeHints::getTime();
    for (const auto & listed : candidates.predicate->getPartition(partition_id).jobs)
        merge_hints.onListedJob(listed.job, now);

    /// Not older than the candidates. A patch that is too new only makes the job smaller.
    SetWithMemoryTracking<Int64> patches;
    for (const auto & part : updater->getSnapshot().parts)
        if (part.info.isPatch() && part.info.getOriginalPartitionId() == partition_id)
            patches.insert(part.info.getDataVersion());

    /// All replicas see the same parts, so each of them begins with another one.
    VectorWithMemoryTracking<const SharedMergeTreePartsUpdater::PartState *> parts;
    for (const auto & part : candidates.snapshot->parts)
        if (part.part && part.record->bytes <= max_bytes && !merge_hints.isPostponed(part.record->name, now))
            parts.push_back(&part);
    std::ranges::shuffle(parts, thread_local_rng);

    const SharedMergeTreePartsUpdater::PartState * source = nullptr;
    std::optional<Int64> version;
    for (const auto * part : parts)
    {
        version = candidates.predicate->chooseMutationVersion(
            part->record->name, part->info, patches, (*settings)[MergeTreeSetting::replicated_max_mutations_in_one_entry]);
        if (version)
        {
            source = part;
            break;
        }
    }
    if (!source)
        return {};

    const bool count_affected_rows = (*settings)[MergeTreeSetting::count_affected_rows_in_mutations];
    auto commands = std::make_shared<MutationCommands>();
    res.mutation.emplace();
    for (const auto & entry : candidates.predicate->getMutations().getEntriesFor(source->info, *version))
    {
        res.mutation->ids.push_back(entry->znode_name);
        for (size_t i = 0; i < entry->commands.size(); ++i)
        {
            auto & command = commands->emplace_back(entry->commands[i]);
            if (count_affected_rows)
                command.command_identifier = MutationCommandIdentifier{parse<UInt64>(entry->znode_name), i};
        }
        if (entry->isAlterMutation())
            res.mutation->alter_version = entry->alter_version;
    }
    addCommandsForSubcolumns(*res.metadata_snapshot, *commands);
    res.mutation->commands = std::move(commands);
    res.mutation->source = source->record;

    const auto & record = *source->record;
    res.job.inputs.push_back(record.name);
    res.removed.push_back({record.uid, record.name, record.own_blobs, record.own_bytes, record.deps});

    res.future_part = std::make_shared<FutureMergedMutatedPart>();
    res.future_part->part_info = source->info;
    res.future_part->part_info.mutation = *version;
    res.future_part->parts.push_back(source->part);
    res.future_part->name = source->part->getNewName(res.future_part->part_info);
    res.future_part->part_format = source->part->getFormat();
    res.reserved_space = reserveSpace(record.bytes);
    res.future_part->updatePath(*this, res.reserved_space.get());

    res.attempt = tryStartPart(joined, 'm', {
        MutateTask::TEMP_DIRECTORY_PREFIX + res.future_part->name,
        /// If no row is left, and if nothing changes.
        EMPTY_PART_TMP_PREFIX + res.future_part->name,
        MutateTask::CLONE_DIRECTORY_PREFIX + res.future_part->name});
    /// An earlier job that has lost its session needs a moment to stop.
    if (!res.attempt)
        return {};

    res.job.type = "mutate";
    res.job.uid = res.attempt->uid();
    res.job.target = res.future_part->name;
    res.job.created = time(nullptr);
    try
    {
        res.assignment = tryAssign(candidates, partition_id, res.job);
    }
    catch (Exception & e)
    {
        merge_hints.onFailed(res.job, SharedMergeTreeMergeHints::getTime());
        e.addMessage("while the mutation of {} into {} ({}) was assigned", record.name, res.job.target, res.job.uid);
        throw;
    }
    if (res.assignment)
        LOG_TRACE(log, "Selected the part {} for the mutations {}, the new version is {}", record.name, fmt::join(res.mutation->ids, ", "), *version);
    return res;
}

void StorageSharedMergeTree::onPartMutationFailed(const Strings & ids, const String & part_name) noexcept
{
    try
    {
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        const auto reason = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
        const auto code = getCurrentExceptionCode();
        const auto mutations = updater->getMutations();
        std::lock_guard lock(mutation_statuses_mutex);
        for (const auto & id : ids)
        {
            /// It was killed in the meantime.
            if (!mutations->getEntries().contains(id))
                continue;
            auto & status = mutation_statuses[id];
            status.latest_failed_part = part_name;
            status.latest_fail_time = time(nullptr);
            status.latest_fail_reason = reason;
            status.latest_fail_error_code_name = ErrorCodes::getName(code);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot remember why a mutation has failed");
    }
    mutation_statuses_changed.notify_all();
}

void StorageSharedMergeTree::onPartMutated(const Strings & ids, const String & part_name) noexcept
{
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & id : ids)
    {
        auto it = mutation_statuses.find(id);
        if (it == mutation_statuses.end() || it->second.latest_failed_part != part_name)
            continue;
        it->second.latest_failed_part.clear();
        it->second.latest_fail_time = 0;
        it->second.latest_fail_reason.clear();
        it->second.latest_fail_error_code_name.clear();
    }
}

scope_guard StorageSharedMergeTree::countAffectedRows(const AffectedRowsByMutationCommandsMap & affected_rows)
{
    if (affected_rows.empty())
        return {};

    const auto mutations = updater->getMutations();
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : mutations->getEntries())
    {
        const auto number = parse<UInt64>(id);
        for (auto it = affected_rows.lower_bound({number, 0}); it != affected_rows.end() && it->first.mutation_number == number; ++it)
        {
            auto & counts = mutation_statuses[id].affected_rows_by_command;
            counts.resize(entry->commands.size());
            counts.at(it->first.command_index) += it->second;
        }
    }

    return [this, affected_rows]
    {
        std::lock_guard uncount_lock(mutation_statuses_mutex);
        for (auto & [id, status] : mutation_statuses)
            for (size_t i = 0; i < status.affected_rows_by_command.size(); ++i)
                if (const auto it = affected_rows.find({parse<UInt64>(id), i}); it != affected_rows.end())
                    status.affected_rows_by_command[i] -= std::min(status.affected_rows_by_command[i], it->second);
    };
}

bool StorageSharedMergeTree::forgetMutations(const Strings & ids, const CheckCancelled & check_cancelled)
{
    while (true)
    {
        const auto joined = session->getJoined();
        updater->waitForHead(joined, check_cancelled);
        const auto mutations = updater->getMutations();
        if (!std::ranges::all_of(ids, [&](const auto & id) { return mutations->getEntries().contains(id); }))
            return false;

        const auto fence = session->makeFence(*joined);
        LogEntry entry;
        entry.type = "forget mutation";
        entry.epoch = joined->epoch.epoch;
        entry.id = fence.toString();
        entry.replica = session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.forget_mutations.assign(ids.begin(), ids.end());
        entry.resolved = joined->attempts->getResolved();

        const auto & table = *joined->table;
        const auto commit = table.createAttempt(std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, fence, entry.type);
        Coordination::Requests removals;
        for (const auto & id : ids)
            removals.push_back(zkutil::makeRemoveRequest(table.mutationsPath() + "/" + id, -1));
        const auto result = commit->send(entry, updater->pinFloor(), removals);

        std::optional<Int64> sequence;
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            sequence = committed->sequence;
        else if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
            sequence = waitForOutcome(*joined, entry.type, unknown->error, [&](auto & keeper) { return commit->resolve(keeper); }, check_cancelled);
        else
        {
            const auto & refused = std::get<Refused>(result);
            /// Another replica was faster.
            if (refused.extra_index && refused.code == Coordination::Error::ZNONODE)
                return false;
            if (refused.reason == Refused::Reason::Epoch)
                updater->handleClosedEpoch(*joined);
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The mutations {} were not removed, because Keeper has refused it at the path {}: {}",
                fmt::join(ids, ", "), refused.path, Coordination::errorMessage(refused.code));
        }
        if (!sequence)
            continue;

        /// When it is applied, every replica stops its running jobs of these mutations.
        updater->acknowledge(*sequence, entry.id);
        updater->waitForEntry(*sequence, check_cancelled);
        LOG_INFO(log, "Removed the mutations {} with the log entry {}", fmt::join(ids, ", "), *sequence);
        return true;
    }
}

CancellationCode StorageSharedMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::killMutation");
    auto check_cancelled = [&]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };
    return forgetMutations({mutation_id}, check_cancelled) ? CancellationCode::CancelSent : CancellationCode::NotFound;
}

bool StorageSharedMergeTree::forgetDoneMutations()
{
    const size_t to_keep = (*getSettings())[MergeTreeSetting::finished_mutations_to_keep];
    auto min_age = min_age_of_forgotten_mutation;
    fiu_do_on(FailPoints::smt_forget_done_mutations_early, { min_age = 0; });

    Strings ids;
    {
        const auto mutations = updater->getMutations();
        const auto now = time(nullptr);
        std::lock_guard lock(mutation_statuses_mutex);
        VectorWithMemoryTracking<std::pair<String, time_t>> done;
        for (const auto & [id, _] : mutations->getEntries())
            if (const auto it = mutation_statuses.find(id); it != mutation_statuses.end() && it->second.is_done)
                done.emplace_back(id, it->second.finish_time);
        if (done.size() <= to_keep)
            return false;

        for (const auto & [id, finish_time] : done | std::views::take(std::min(done.size() - to_keep, max_forgotten_mutations_in_entry)))
            if (finish_time + min_age <= now)
                ids.push_back(id);
    }
    if (!ids.empty())
        forgetMutations(ids, [&]
        {
            if (shutdown_called)
                throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
        });
    return true;
}

std::vector<MergeTreeMutationStatus> StorageSharedMergeTree::getMutationsStatus() const
{
    const auto snapshot = updater->getSnapshot();
    MapWithMemoryTracking<String, Names> parts_in_progress;
    {
        std::lock_guard lock(merges_mutex);
        for (const auto * merge : running_merges)
            for (const auto & id : merge->getMutationIDs())
                parts_in_progress[id].push_back(merge->getJob().inputs.front());
    }

    std::vector<MergeTreeMutationStatus> result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : snapshot.mutations->getEntries())
    {
        MergeTreeMutationStatus status;
        VectorWithMemoryTracking<UInt64> affected_rows(entry->commands.size());
        status.id = id;
        status.create_time = entry->create_time;
        status.block_numbers = entry->block_numbers;
        if (const auto it = mutation_statuses.find(id); it != mutation_statuses.end())
        {
            status.is_done = it->second.is_done;
            status.finish_time = it->second.finish_time;
            status.latest_failed_part = it->second.latest_failed_part;
            status.latest_fail_time = it->second.latest_fail_time;
            status.latest_fail_reason = it->second.latest_fail_reason;
            status.latest_fail_error_code_name = it->second.latest_fail_error_code_name;
            std::ranges::copy(it->second.affected_rows_by_command, affected_rows.begin());
        }
        /// Only the ones of this server. A part that was mutated already can still be in the list for a moment.
        if (!status.is_done && parts_in_progress.contains(id))
            status.parts_in_progress_names = parts_in_progress.at(id);
        if (!status.is_done)
            for (const auto & part : snapshot.parts)
                if (const auto it = entry->block_numbers.find(part.info.getPartitionId());
                    it != entry->block_numbers.end() && part.info.getDataVersion() < it->second)
                    status.parts_to_do_names.push_back(part.record->name);

        for (size_t i = 0; i < entry->commands.size(); ++i)
        {
            status.command = entry->commands[i].ast_text;
            status.affected_rows = affected_rows[i];
            result.push_back(status);
        }
    }
    return result;
}

std::map<std::string, MutationCommands> StorageSharedMergeTree::getUnfinishedMutationCommands() const
{
    const auto mutations = updater->getMutations();
    std::map<std::string, MutationCommands> result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : mutations->getEntries())
        if (const auto it = mutation_statuses.find(id); it == mutation_statuses.end() || !it->second.is_done)
            result.emplace(id, entry->commands);
    return result;
}

MutationCounters StorageSharedMergeTree::getMutationCounters() const
{
    const auto mutations = updater->getMutations();
    MutationCounters result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : mutations->getEntries())
        if (const auto it = mutation_statuses.find(id); it == mutation_statuses.end() || !it->second.is_done)
            incrementMutationsCounters(result, entry->commands);
    return result;
}

}
