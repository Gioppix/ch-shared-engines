#include <Storages/StorageSharedMergeTree.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTAlterQuery.h>
#include <Storages/MergeTree/MergeTreeMutationStatus.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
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
    extern const char smt_mutation_pause_before_commit[];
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
                    /// The new structure has to be known here before the commands can be checked again.
                    updater->waitForHead(joined, check_cancelled);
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
    try
    {
        /// Without a session there is nothing to do. The next join schedules this again.
        const auto joined = session->tryGetJoined();
        try_again = joined && findDoneMutations(joined);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot find out which mutations are done, will try again", LogsLevel::information);
    }
    if (try_again)
        mutations_task->scheduleAfter(check_open_blocks_ms);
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
    snapshot = updater->applyToHead(joined, partitions, [&]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    });
    const auto versions = getFirstVersions(snapshot);

    bool waits_for_block = false;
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
        status.done_position = snapshot.position;
        LOG_INFO(log, "The mutation {} is done", entry->znode_name);
    }
    mutation_statuses_changed.notify_all();
    return waits_for_block;
}

CancellationCode StorageSharedMergeTree::killMutation(const String & mutation_id)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::killMutation");
    auto check_cancelled = [&]
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    };

    while (true)
    {
        const auto joined = session->getJoined();
        updater->waitForHead(joined, check_cancelled);
        if (!updater->getMutations()->getEntries().contains(mutation_id))
            return CancellationCode::NotFound;

        const auto fence = session->makeFence(*joined);
        LogEntry entry;
        entry.type = "forget mutation";
        entry.epoch = joined->epoch.epoch;
        entry.id = fence.toString();
        entry.replica = session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.forget_mutations = {mutation_id};
        entry.resolved = joined->attempts->getResolved();

        const auto & table = *joined->table;
        const auto commit = table.createAttempt(std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, fence, entry.type);
        const auto result = commit->send(entry, updater->pinFloor(), {zkutil::makeRemoveRequest(table.mutationsPath() + "/" + mutation_id, -1)});

        std::optional<Int64> sequence;
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
            sequence = committed->sequence;
        else if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
            sequence = waitForOutcome(*joined, entry.type, unknown->error, [&](auto & keeper) { return commit->resolve(keeper); }, check_cancelled);
        else
        {
            const auto & refused = std::get<Refused>(result);
            /// Another `KILL MUTATION` was faster.
            if (refused.extra_index && refused.code == Coordination::Error::ZNONODE)
                return CancellationCode::NotFound;
            if (refused.reason == Refused::Reason::Epoch)
                updater->handleClosedEpoch(*joined);
            throw Exception(ErrorCodes::KEEPER_EXCEPTION, "The mutation {} was not killed, because Keeper has refused it at the path {}: {}",
                mutation_id, refused.path, Coordination::errorMessage(refused.code));
        }
        if (!sequence)
            continue;

        /// When it is applied, every replica stops its running jobs of this mutation.
        updater->acknowledge(*sequence, entry.id);
        updater->waitForEntry(*sequence, check_cancelled);
        LOG_INFO(log, "Killed the mutation {} with the log entry {}", mutation_id, *sequence);
        return CancellationCode::CancelSent;
    }
}

std::vector<MergeTreeMutationStatus> StorageSharedMergeTree::getMutationsStatus() const
{
    const auto snapshot = updater->getSnapshot();
    std::vector<MergeTreeMutationStatus> result;
    std::lock_guard lock(mutation_statuses_mutex);
    for (const auto & [id, entry] : snapshot.mutations->getEntries())
    {
        MergeTreeMutationStatus status;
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
        }
        if (!status.is_done)
            for (const auto & part : snapshot.parts)
                if (const auto it = entry->block_numbers.find(part.info.getPartitionId());
                    it != entry->block_numbers.end() && part.info.getDataVersion() < it->second)
                    status.parts_to_do_names.push_back(part.record->name);

        for (const auto & command : entry->commands)
        {
            status.command = command.ast_text;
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
