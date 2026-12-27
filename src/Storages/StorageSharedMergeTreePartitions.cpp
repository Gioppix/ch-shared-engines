#include <Storages/StorageSharedMergeTree.h>

#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTPartition.h>
#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/FailPoint.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/likePatternToRegexp.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_DATA_PART_NAME;
    extern const int METADATA_MISMATCH;
    extern const int NO_SUCH_DATA_PART;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_attach_pause_before_commit[];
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
using SharedMergeTree::Manifest;
using SharedMergeTree::PartRecord;
using JoinedPtr = SharedMergeTreeSession::JoinedPtr;
using Refused = SharedMergeTreeKeeper::Refused;

namespace
{

/// A large transaction holds up all other clients of Keeper: 10,000 removes took about 0.1 seconds.
constexpr size_t max_parts_of_drop = 10000;
/// Each of them also creates a node with its whole record and at least one reference, and the entry contains all records.
constexpr size_t max_parts_of_detach = 1000;

}

/// One statement that takes parts out of the table, or puts detached ones back. Repeating any step of it does no harm.
class StorageSharedMergeTree::PartitionStatement
{
public:
    struct NewPart
    {
        /// Declared first, because it has to outlive the part.
        SharedMergeTreePartAttemptPtr attempt;
        /// Not for a detached part, which nobody reads.
        MutableDataPartPtr part;
    };
    using NewParts = VectorWithMemoryTracking<NewPart>;

    PartitionStatement(StorageSharedMergeTree & storage_, const ContextPtr & context)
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
        ZooKeeperRetriesControl retries("StorageSharedMergeTree::PartitionStatement", storage.log.load(), {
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
                    const auto sequence = sent->commit->resolve(*joined->keeper);
                    auto resolved = std::move(*sent);
                    sent.reset();
                    if (sequence)
                    {
                        has_committed = resolved.is_last;
                        setCommitted(*sequence, resolved.id, resolved.new_parts);
                        if (resolved.is_last)
                            return;
                    }
                    else
                        discard(resolved.new_parts);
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
            /// One new part is resolved in the background, like the one of an insert. If a `DETACH` adds several records, it only stays
            /// open which of their numbers were used, because they have no objects.
            if (sent->new_parts.size() == 1)
                storage.updater->addUnresolved({std::move(sent->commit), std::move(sent->new_parts.front().attempt)});
            throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
                "Unknown whether {} was finished, because the reply of Keeper was lost: {}. The statement can be repeated", what, e.message());
        }
    }

    /// Without `id` it gets the one of a new fence.
    LogEntry makeEntry(const SharedMergeTreeSession::Joined & joined, const String & type, const String & id = {}) const
    {
        LogEntry entry;
        entry.type = type;
        entry.epoch = joined.epoch.epoch;
        entry.id = id.empty() ? storage.session->makeFence(joined).toString() : id;
        entry.replica = storage.session->getIdentity().replica;
        entry.created = time(nullptr);
        entry.resolved = joined.attempts->getResolved();
        return entry;
    }

    /// The uid of a part that is made of the objects of another one.
    SharedMergeTreePartAttemptPtr startClone(const JoinedPtr & joined) const
    {
        /// Nothing is written there. Two statements can use the same part, so its name would not be unique.
        return storage.startPart(joined, 'c', "clone_" + getRandomASCIIString(32));
    }

    /// Returns nothing if it was committed. Keeps the commit if nobody knows, and then throws.
    /// See `SharedMergeTreeKeeper::Commit::send` for `metadata_version`.
    std::optional<Refused> send(
        const SharedMergeTreeSession::Joined & joined, std::unique_ptr<SharedMergeTreeKeeper::Commit> & commit, const LogEntry & entry,
        const SharedMergeTreeKeeper::PartitionViews & views, NewParts new_parts, bool is_last, std::optional<Int32> metadata_version = {})
    {
        const auto result = [&]
        {
            try
            {
                /// The entry can be applied before the reply arrives.
                for (const auto & [attempt, part] : new_parts)
                {
                    if (part)
                        storage.updater->addLocalPart(attempt->uid(), part);
                    attempt->setSent();
                }
                return commit->send(entry, storage.updater->pinFloor(), /*extra=*/ {}, /*tokens=*/ nullptr, &views, metadata_version);
            }
            catch (...)
            {
                /// Nothing was sent.
                discard(new_parts);
                throw;
            }
        }();
        if (const auto * committed = std::get_if<SharedMergeTreeKeeper::Committed>(&result))
        {
            has_committed = is_last;
            setCommitted(committed->sequence, entry.id, new_parts);
            LOG_INFO(storage.log, "The log entry {} of the type '{}' removes {} parts, detaches {} and adds {}",
                committed->sequence, entry.type, entry.removed.size(), entry.detached.size(), entry.added.size());
            return {};
        }
        if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
        {
            sent.emplace(std::move(commit), std::move(new_parts), entry.id, is_last);
            std::rethrow_exception(unknown->error);
        }
        discard(new_parts);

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
            case Refused::Reason::Metadata:
                /// An `ALTER` changes the node together with the log, so the next step sees a higher version. Otherwise somebody else has changed
                /// the node, and every further step would be refused too.
                if (!metadata_version || refused_metadata_version == metadata_version)
                    break;
                refused_metadata_version = metadata_version;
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
    struct Sent
    {
        std::unique_ptr<SharedMergeTreeKeeper::Commit> commit;
        NewParts new_parts;
        String id;
        bool is_last = false;
    };

    void setCommitted(Int64 sequence, const String & id, const NewParts & new_parts)
    {
        /// First, because it can throw while it waits for the object storage. The parts belong to the table already.
        for (const auto & new_part : new_parts)
            new_part.attempt->setCommitted();
        storage.updater->acknowledge(sequence, id);
    }

    void discard(NewParts & new_parts)
    {
        for (auto & [attempt, part] : new_parts)
        {
            if (part)
            {
                storage.updater->removeLocalPart(attempt->uid());
                storage.forgetPart(std::move(part));
            }
            attempt->discard();
        }
    }

    StorageSharedMergeTree & storage;
    const Settings & settings;
    const QueryStatusPtr query_status;

    /// The last request, if its outcome is not known.
    std::optional<Sent> sent;
    /// The last commit of the statement, which has an entry above everything that the statement has read. After an earlier one, another
    /// statement can have done the rest.
    bool has_committed = false;

    std::optional<Int32> refused_metadata_version;
};

/// The proof is in `ARCHITECTURE.md`, section 7, "`DROP PARTITION`". The model is `Partition.tla`.
bool StorageSharedMergeTree::tryDropPartition(
    const JoinedPtr & joined, const String & partition_id, bool detach, PartitionStatement & statement)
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
    table.removeEarlierFences(*drop, views.at(partition_id), [&] { statement.checkCancelled(); });

    size_t max_parts = detach ? max_parts_of_detach : max_parts_of_drop;
    fiu_do_on(FailPoints::smt_drop_partition_in_small_chunks, { max_parts = 2; });

    while (true)
    {
        statement.checkCancelled();
        /// From now on only merges change the parts below the block number, so this list is complete.
        auto parts = updater->applyToHead(joined, {partition_id}, [&] { statement.checkCancelled(); }).parts;
        std::erase_if(parts, [&](const auto & part) { return part.info.max_block >= drop->blockNumber(); });
        if (detach && parts.empty())
            return true;
        std::ranges::sort(parts, {}, [](const auto & part) { return part.info.min_block; });

        const bool is_last = parts.size() <= max_parts;
        if (!is_last)
            parts.resize(max_parts);

        auto entry = statement.makeEntry(*joined, detach ? "detach" : "drop");
        PartitionStatement::NewParts clones;
        for (const auto & part : parts)
        {
            entry.removed.push_back(*part.record);
            if (detach)
            {
                clones.push_back({statement.startClone(joined), nullptr});
                entry.detached.push_back(clones.back().attempt->makeClone(*part.record));
            }
        }
        entry.void_ranges.push_back({{0, is_last ? drop->blockNumber() - 1 : parts.back().info.max_block}, partition_id});

        FailPointInjection::pauseFailPoint(FailPoints::smt_drop_partition_pause_before_commit);

        std::optional<Refused> refused;
        if (is_last)
        {
            refused = statement.send(*joined, drop, entry, views, std::move(clones), is_last);
            if (!refused)
                return true;
        }
        else
        {
            auto attempt = table.createAttempt(client, joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
            refused = statement.send(*joined, attempt, entry, views, std::move(clones), is_last);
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

void StorageSharedMergeTree::dropPartitions(const std::optional<String> & partition_id, bool detach, const ContextPtr & query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPartitions");
    Strings partition_ids;
    if (partition_id)
        partition_ids.push_back(*partition_id);
    else
        PartitionStatement(*this, query_context).repeat("the search for all partitions", [&](const JoinedPtr & joined)
        {
            partition_ids.clear();
            for (const auto & [id, view] : joined->table->readAllPartitions(*joined->keeper, joined->epoch))
                partition_ids.push_back(id);
            return true;
        });

    for (const auto & id : partition_ids)
    {
        PartitionStatement statement(*this, query_context);
        statement.run(fmt::format("the {} of the partition {}", detach ? "detach" : "drop", id),
            [&](const JoinedPtr & joined) { return tryDropPartition(joined, id, detach, statement); });
    }
}

void StorageSharedMergeTree::dropPartition(const ASTPtr & partition, bool detach, ContextPtr query_context)
{
    const auto * partition_ast = partition->as<ASTPartition>();
    if (partition_ast && partition_ast->all)
        dropPartitions({}, detach, query_context);
    else
        dropPartitions(getPartitionIDFromQuery(partition, query_context), detach, query_context);
}

void StorageSharedMergeTree::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr query_context, TableExclusiveLockHolder & table_lock)
{
    /// The other replicas do not have it anyway.
    table_lock.release();
    dropPartitions({}, /*detach=*/ false, query_context);
}

void StorageSharedMergeTree::dropPart(const String & part_name, bool detach, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropPart");
    const auto info = MergeTreePartInfo::fromPartName(part_name, format_version);
    /// It refers to rows by the block numbers of their parts, so nobody could attach it again.
    if (detach && info.isPatch())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot detach the patch part {}", part_name);
    const auto partition_id = info.getPartitionId();
    PartitionStatement statement(*this, query_context);
    statement.run(fmt::format("the {} of the part {}", detach ? "detach" : "drop", part_name), [&](const JoinedPtr & joined)
    {
        /// Before the parts, so that another statement which is committed in between is noticed.
        const auto views = joined->table->readPartitions(*joined->keeper, joined->epoch, {partition_id});
        const auto parts = updater->applyToHead(joined, {partition_id}, [&] { statement.checkCancelled(); }).parts;
        const auto part = std::ranges::find(parts, part_name, [](const auto & state) -> const String & { return state.record->name; });
        if (part == parts.end())
            throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "There is no part {} in {}. It can have been merged", part_name, getStorageID().getNameForLogs());

        auto entry = statement.makeEntry(*joined, detach ? "detach" : "drop");
        entry.removed.push_back(*part->record);
        PartitionStatement::NewParts clones;
        if (detach)
        {
            clones.push_back({statement.startClone(joined), nullptr});
            entry.detached.push_back(clones.back().attempt->makeClone(*part->record));
        }
        /// Also for a merged part: the rows of all these blocks are in it, or were removed before.
        entry.void_ranges.push_back({{info.min_block, info.max_block}, partition_id});
        auto attempt = joined->table->createAttempt(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
        return !statement.send(*joined, attempt, entry, views, std::move(clones), /*is_last=*/ true);
    });
}

DetachedPartsInfo StorageSharedMergeTree::getDetachedParts() const
{
    DetachedPartsInfo res;
    for (const auto & [_, record] : updater->getDetachedParts())
    {
        auto & part = res.emplace_back(DetachedPartInfo::parseDetachedPartName(overlay_disk, record->name, format_version));
        part.record.emplace(record->bytes, record->created);
    }
    return res;
}

StorageSharedMergeTree::DetachedRecords StorageSharedMergeTree::selectDetachedParts(
    const ASTPtr & partition, bool part, bool part_like, const ContextPtr & query_context) const
{
    std::function<bool(const PartRecord &)> is_selected;
    if (part_like)
    {
        auto regexp = std::make_shared<OptimizedRegularExpression>(
            likePatternToRegexp(getPartNameFromAST(partition)), OptimizedRegularExpression::RE_NO_CAPTURE | OptimizedRegularExpression::RE_DOT_NL);
        is_selected = [regexp](const auto & record) { return regexp->match(record.name); };
    }
    else if (part)
        is_selected = [name = getPartNameFromAST(partition)](const auto & record) { return record.name == name; };
    else if (partition->as<ASTPartition &>().all)
        is_selected = [](const auto &) { return true; };
    else
        is_selected = [this, id = getPartitionIDFromQuery(partition, query_context)](const auto & record)
        {
            return MergeTreePartInfo::fromPartName(record.name, format_version).getPartitionId() == id;
        };

    DetachedRecords res;
    for (const auto & [_, record] : updater->getDetachedParts())
        if (is_selected(*record))
            res.push_back(record);
    if (part && !part_like && res.empty())
        throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Detached part \"{}\" not found", getPartNameFromAST(partition));

    std::ranges::sort(res, {}, [this](const auto & record) { return MergeTreePartInfo::fromPartName(record->name, format_version); });
    return res;
}

void StorageSharedMergeTree::dropDetached(const ASTPtr & partition, bool part, bool part_like, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::dropDetached");
    PartitionStatement statement(*this, query_context);
    statement.run("the drop of detached parts", [&](const JoinedPtr & joined)
    {
        updater->waitForHead(joined, [&] { statement.checkCancelled(); });
        auto records = selectDetachedParts(partition, part, part_like, query_context);
        if (records.empty())
            return true;
        const bool is_last = records.size() <= max_parts_of_drop;
        if (!is_last)
            records.resize(max_parts_of_drop);

        /// Without a void range, because the rows were taken out of the table by the `DETACH`.
        auto entry = statement.makeEntry(*joined, "drop");
        for (const auto & record : records)
            entry.removed.push_back(*record);
        auto attempt = joined->table->createAttempt(
            std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, SharedMergeTree::AttemptID::parse(entry.id), entry.type);
        /// If one of them was attached or dropped in the meantime, the others are looked up again.
        return !statement.send(*joined, attempt, entry, /*views=*/ {}, /*new_parts=*/ {}, is_last) && is_last;
    });
}

/// An `ALTER` without a mutation is no harm: the record keeps the version that the part was written with, as if it had been in the table all the
/// time. But a mutation never reaches a part with a later block number, and it can be forgotten already.
void StorageSharedMergeTree::checkHasMutationsOfAlters(const PartRecord & detached) const
{
    if (const auto altered = updater->getMutations()->getAltered(); detached.metadata_version < altered)
        throw Exception(ErrorCodes::METADATA_MISMATCH,
            "The detached part {} has the structure of the metadata version {}, but the ALTER with the version {} has changed all existing parts. "
            "It was not there, so it can only be attached to a table with the structure that it had. "
            "Other parts can get the present structure by OPTIMIZE TABLE ... PARTITION ... FINAL before they are detached",
            detached.name, detached.metadata_version, altered);
}

bool StorageSharedMergeTree::tryAttachPart(
    const JoinedPtr & joined, const String & detached_uid, String & new_name, PartitionStatement & statement)
{
    new_name.clear();
    updater->waitForHead(joined, [&] { statement.checkCancelled(); });
    const auto detached_record = updater->tryGetDetachedPart(detached_uid);
    if (!detached_record)
        return true;
    const auto & detached = *detached_record;
    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ true);
    const auto metadata_version = metadata_snapshot->getMetadataVersion();
    checkHasMutationsOfAlters(detached);

    PartitionStatement::NewParts new_parts;
    auto & [attempt, part] = new_parts.emplace_back(statement.startClone(joined), nullptr);
    /// Before the block number, because merges have to wait for that one.
    auto manifest = detached.manifest ? readManifest(detached) : Manifest{};

    auto info = MergeTreePartInfo::fromPartName(detached.name, format_version);
    auto attach = joined->table->allocateAttach(
        std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper), joined->epoch, info.getPartitionId());
    /// The level stays, because the part was merged by the rules of this table.
    info.min_block = info.max_block = attach->blockNumber();
    info.mutation = 0;
    new_name = info.getPartNameAndCheckFormat(format_version);

    auto entry = statement.makeEntry(*joined, "attach", attempt->uid());
    entry.removed.push_back(detached);
    entry.added.push_back({attempt->makeAttached(detached, new_name, std::move(manifest)), {}});
    /// A damaged part is refused here. In the table it would make queries fail.
    part = openPart(entry.added.front().part, /*small_files=*/ {});
    FailPointInjection::pauseFailPoint(FailPoints::smt_attach_pause_before_commit);
    /// Refused if another statement has taken the detached part, if a drop of the partition has taken the block number away, or after an `ALTER`.
    return !statement.send(*joined, attach, entry, /*views=*/ {}, std::move(new_parts), /*is_last=*/ true, metadata_version);
}

PartitionCommandsResultInfo StorageSharedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr &, ContextPtr query_context)
{
    if (!command.from_path.empty())
        throwNotImplemented("ATTACH PART ... FROM a directory");

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::attachPartition");
    DetachedRecords records;
    PartitionStatement search(*this, query_context);
    search.repeat("the search for detached parts", [&](const JoinedPtr & joined)
    {
        updater->waitForHead(joined, [&] { search.checkCancelled(); });
        records = selectDetachedParts(command.partition, command.part, /*part_like=*/ false, query_context);
        /// Before the first one is attached.
        for (const auto & record : records)
            checkHasMutationsOfAlters(*record);
        return true;
    });
    /// An earlier statement can have attached them without being confirmed, as in `run`.
    if (records.empty())
        waitForRecovery(updater->getPosition());

    /// One commit for each part, as in the other engines of the family.
    PartitionCommandsResultInfo results;
    for (const auto & record : records)
    {
        String new_name;
        PartitionStatement statement(*this, query_context);
        try
        {
            statement.run(fmt::format("the attach of the part {}", record->name),
                [&](const JoinedPtr & joined) { return tryAttachPart(joined, record->uid, new_name, statement); });
        }
        catch (Exception & e)
        {
            if (!results.empty())
                e.addMessage("{} of {} parts were attached before", results.size(), records.size());
            throw;
        }
        if (!new_name.empty())
            results.push_back({
                .command_type = "ATTACH_PART",
                .partition_id = MergeTreePartInfo::fromPartName(new_name, format_version).getPartitionId(),
                .part_name = new_name,
                .old_part_name = record->name});
        else if (command.part)
            throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Another statement has attached or dropped the detached part {}", record->name);
    }
    return results;
}

}
