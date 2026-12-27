#include <Storages/StorageSharedMergeTree.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTPartition.h>
#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int NO_SUCH_DATA_PART;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_drop_partition_pause_before_commit[];
    extern const char smt_drop_partition_in_small_chunks[];
}

namespace Setting
{
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
}

using SharedMergeTree::LogEntry;
using JoinedPtr = SharedMergeTreeSession::JoinedPtr;
using Refused = SharedMergeTreeKeeper::Refused;

namespace
{

/// A large transaction holds up all other clients of Keeper: 10,000 removes took about 0.1 seconds.
constexpr size_t max_parts_of_drop = 10000;

}

/// One statement that takes parts out of the table. Repeating any step of it does no harm.
class StorageSharedMergeTree::PartsRemoval
{
public:
    PartsRemoval(StorageSharedMergeTree & storage_, const ContextPtr & context)
        : storage(storage_), settings(context->getSettingsRef()), query_status(context->getProcessListElementSafe())
    {
    }

    void checkCancelled() const
    {
        if (query_status)
            query_status->checkTimeLimit(OverflowMode::THROW);
        if (storage.shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "The table is shutting down");
    }

    /// `repeat` for a statement, which returns when the object storage has its entry, if the table can be recovered from it.
    void run(const String & what, const std::function<bool(const JoinedPtr &)> & step)
    {
        has_committed = false;
        repeat(what, step);
        /// A statement that is repeated can find nothing to do, because the first one was committed. But that one was not confirmed, so the
        /// object storage may not have its entry yet. Whoever has committed something has waited for that already.
        if (!has_committed)
            storage.waitForRecovery(storage.updater->getPosition());
    }

    /// Calls `step` until it returns true, also in a new session.
    void repeat(const String & what, const std::function<bool(const JoinedPtr &)> & step)
    {
        ZooKeeperRetriesControl retries("StorageSharedMergeTree::PartsRemoval", storage.log.load(), {
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            query_status});
        try
        {
            retries.retryLoop([&]
            {
                const auto joined = storage.session->tryGetJoinedForInsert();
                if (!joined)
                {
                    retries.setUserError(Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                        "The replica is in readonly mode at the moment: {}", storage.session->getReadonlyReason()));
                    return;
                }
                if (sent)
                {
                    /// Its session is over, or it did not answer.
                    const auto sequence = sent->resolve(*joined->keeper);
                    sent.reset();
                    if (sequence)
                    {
                        has_committed = true;
                        storage.updater->acknowledge(*sequence, sent_id);
                        if (is_last)
                            return;
                    }
                }
                try
                {
                    while (!step(joined))
                        checkCancelled();
                }
                catch (const Exception & e)
                {
                    /// The session has changed while the step waited for the log. Nothing is sent without a reply at that point, so
                    /// the step begins again in the next session.
                    if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY || storage.session->tryGetJoined() == joined)
                        throw;
                    retries.setUserError(e);
                }
            });
        }
        catch (const Exception & e)
        {
            if (!sent)
                throw;
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Unknown whether {} was finished, because the reply of Keeper was lost: {}. The statement can be repeated", what, e.message());
        }
    }

    LogEntry makeEntry(const SharedMergeTreeSession::Joined & joined) const
    {
        LogEntry entry;
        entry.type = "drop";
        entry.epoch = joined.epoch.epoch;
        entry.id = storage.session->makeFence(joined).toString();
        entry.replica = storage.session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.resolved = joined.attempts->getResolved();
        return entry;
    }

    /// Returns nothing if it was committed. Keeps the commit if nobody knows, and then throws.
    std::optional<Refused> send(
        const SharedMergeTreeSession::Joined & joined, std::unique_ptr<SharedMergeTreeKeeper::Commit> & commit, const LogEntry & entry,
        const SharedMergeTreeKeeper::PartitionViews & views, bool is_last_)
    {
        const auto result = commit->send(entry, storage.updater->pinFloor(), /*extra=*/ {}, /*tokens=*/ nullptr, &views);
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
        {
            has_committed = true;
            storage.updater->acknowledge(committed->sequence, entry.id);
            LOG_INFO(storage.log, "Removed {} parts with the log entry {}", entry.removed.size(), committed->sequence);
            return {};
        }
        if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
        {
            sent = std::move(commit);
            sent_id = entry.id;
            is_last = is_last_;
            std::rethrow_exception(unknown->error);
        }

        const auto & refused = std::get<Refused>(result);
        switch (refused.reason)
        {
            case Refused::Reason::MissingInput:
            case Refused::Reason::Partition:
            case Refused::Reason::Fence:
                /// In a session that is over, the next step would end in the same way.
                if (refused.code == Coordination::Error::ZSESSIONEXPIRED)
                    break;
                return refused;
            case Refused::Reason::Epoch:
                storage.updater->handleClosedEpoch(joined);
                break;
            case Refused::Reason::Replaced:
                storage.recovery->throwReplaced();
            default:
                break;
        }
        throw Coordination::Exception(refused.code, "Keeper has refused it at the path {}", refused.path);
    }

private:
    StorageSharedMergeTree & storage;
    const Settings & settings;
    const QueryStatusPtr query_status;

    /// The last request, if its outcome is not known.
    std::unique_ptr<SharedMergeTreeKeeper::Commit> sent;
    String sent_id;
    bool is_last = false;
    bool has_committed = false;
};

/// The proof is in `ARCHITECTURE.md`, section 7, "`DROP PARTITION`". The model is `Partition.tla`.
bool StorageSharedMergeTree::tryDropPartition(const JoinedPtr & joined, const String & partition_id, PartsRemoval & removal)
{
    const auto client = std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper);
    const auto & table = *joined->table;

    /// Before the block number, so that another drop which is committed in between is noticed.
    auto views = table.readPartitions(*joined->keeper, joined->epoch, {partition_id});
    if (views.empty())
        return true;
    auto drop = table.allocateDrop(client, joined->epoch, partition_id, views.at(partition_id));
    if (!drop)
        return true;
    table.removeEarlierFences(*drop, views.at(partition_id), [&] { removal.checkCancelled(); });

    size_t max_parts = max_parts_of_drop;
    fiu_do_on(FailPoints::smt_drop_partition_in_small_chunks, { max_parts = 2; });

    while (true)
    {
        removal.checkCancelled();
        /// From now on only merges change the parts below the block number, so this list is complete.
        auto parts = updater->applyToHead(joined, {partition_id}, [&] { removal.checkCancelled(); }).parts;
        std::erase_if(parts, [&](const auto & part) { return part.info.max_block >= drop->blockNumber(); });
        std::ranges::sort(parts, {}, [](const auto & part) { return part.info.min_block; });

        const bool is_last = parts.size() <= max_parts;
        if (!is_last)
            parts.resize(max_parts);

        auto entry = removal.makeEntry(*joined);
        for (const auto & part : parts)
            entry.removed.push_back(*part.record);
        entry.void_ranges.push_back({{0, is_last ? drop->blockNumber() - 1 : parts.back().info.max_block}, partition_id});

        FailPointInjection::pauseFailPoint(FailPoints::smt_drop_partition_pause_before_commit);

        std::optional<Refused> refused;
        if (is_last)
        {
            refused = removal.send(*joined, drop, entry, views, is_last);
            if (!refused)
                return true;
        }
        else
        {
            auto attempt = table.createAttempt(client, joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
            refused = removal.send(*joined, attempt, entry, views, is_last);
            if (!refused)
            {
                /// The block number is still there, so no part can have appeared below it since.
                views = table.readPartitions(*joined->keeper, joined->epoch, {partition_id});
                continue;
            }
        }

        /// After a merge, the list has to be read again. Everything else needs a new block number.
        if (refused->reason != Refused::Reason::MissingInput)
            return false;
    }
}

void StorageSharedMergeTree::dropPartitions(const std::optional<String> & partition_id, const ContextPtr & query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPartitions");
    Strings partition_ids;
    if (partition_id)
        partition_ids.push_back(*partition_id);
    else
        PartsRemoval(*this, query_context).repeat("the drop of all partitions", [&](const JoinedPtr & joined)
        {
            partition_ids.clear();
            for (const auto & [id, view] : joined->table->readAllPartitions(*joined->keeper, joined->epoch))
                partition_ids.push_back(id);
            return true;
        });

    for (const auto & id : partition_ids)
    {
        PartsRemoval removal(*this, query_context);
        removal.run(fmt::format("the drop of the partition {}", id), [&](const JoinedPtr & joined) { return tryDropPartition(joined, id, removal); });
    }
}

void StorageSharedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    if (detach)
        throwNotImplemented("DETACH PARTITION");
    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
        dropPartitions({}, query_context);
    else
        dropPartitions(getPartitionIDFromQuery(partition, query_context), query_context);
}

void StorageSharedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder & table_lock)
{
    /// The other replicas do not have it anyway.
    table_lock.release();
    dropPartitions({}, query_context);
}

void StorageSharedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    if (detach)
        throwNotImplemented("DETACH PART");

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPart");
    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    const auto partition_id = info.getPartitionId();
    PartsRemoval removal(*this, query_context);
    removal.run(fmt::format("the drop of the part {}", part_name), [&](const JoinedPtr & joined)
    {
        /// Before the parts, so that another statement which is committed in between is noticed.
        const auto views = joined->table->readPartitions(*joined->keeper, joined->epoch, {partition_id});
        const auto parts = updater->applyToHead(joined, {partition_id}, [&] { removal.checkCancelled(); }).parts;
        const auto part = std::ranges::find(parts, part_name, [](const auto & state) -> const String & { return state.record->name; });
        if (part == parts.end())
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "There is no part {} in {}. It can have been merged", part_name, getStorageID().getNameForLogs());

        auto entry = removal.makeEntry(*joined);
        entry.removed.push_back(*part->record);
        /// Also for a merged part: the rows of all these blocks are in it, or were removed before.
        entry.void_ranges.push_back({{info.min_block, info.max_block}, partition_id});
        auto attempt = joined->table->createAttempt(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
        return !removal.send(*joined, attempt, entry, views, /*is_last_=*/ true);
    });
}

}
