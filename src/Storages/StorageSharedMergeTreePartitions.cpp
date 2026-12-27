#include <Storages/StorageSharedMergeTree.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/IBackup.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/Settings.h>
#include <DataTypes/IDataType.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/TemporaryFileOnDisk.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/copyData.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTPartition.h>
#include <Storages/MergeTree/DataPartStorageOnDiskBase.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MutationCommands.h>
#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Storages/SharedMergeTree/copyPartWithoutCalculatedFiles.h>
#include <Storages/StorageProxy.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/likePatternToRegexp.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <base/scope_guard.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int BAD_DATA_PART_NAME;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int LIMIT_EXCEEDED;
    extern const int NO_SUCH_DATA_PART;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
}

namespace FailPoints
{
    extern const char smt_drop_partition_pause_before_commit[];
    extern const char smt_drop_partition_in_small_chunks[];
    extern const char smt_replace_partition_pause_before_commit[];
}

namespace Setting
{
    extern const SettingsBool allow_replace_partition_from_empty_source;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_bytes_to_buffer_for_packed_part;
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
constexpr size_t max_parts_of_replace = 1000;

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

    /// Calls `step` until it returns true, also in a new session.
    void run(const String & what, const std::function<bool(const JoinedPtr &)> & step)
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
            /// Resolved in the background, like an insert. Until then nobody knows whether the objects of the new parts are used.
            if (!sent->new_parts.empty())
            {
                LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
                SharedMergeTreePartsUpdater::Unresolved::Attempts attempts;
                attempts.reserve(sent->new_parts.size());
                for (auto & new_part : sent->new_parts)
                    attempts.push_back(std::move(new_part.attempt));
                storage.updater->addUnresolved({std::move(sent->commit), std::move(attempts)});
            }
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
    std::optional<Refused> send(
        const SharedMergeTreeSession::Joined & joined, std::unique_ptr<SharedMergeTreeKeeper::Commit> & commit, const LogEntry & entry,
        const SharedMergeTreeKeeper::PartitionViews & views, NewParts && new_parts, bool is_last, bool keep_refused_parts = false)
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
                return commit->send(entry, storage.updater->pinFloor(), /*extra=*/ {}, /*tokens=*/ nullptr, &views);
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
            setCommitted(committed->sequence, entry.id, new_parts);
            /// So that no caller can discard them.
            new_parts.clear();
            LOG_INFO(storage.log, "The log entry {} of the type '{}' removes {} parts, detaches {} and adds {}",
                committed->sequence, entry.type, entry.removed.size(), entry.detached.size(), entry.added.size());
            return {};
        }
        if (const auto * unknown = std::get_if<SharedMergeTreeKeeper::Unknown>(&result))
        {
            sent.emplace(std::move(commit), std::exchange(new_parts, {}), entry.id, is_last);
            std::rethrow_exception(unknown->error);
        }
        if (keep_refused_parts)
            for (const auto & new_part : new_parts)
                storage.updater->removeLocalPart(new_part.attempt->uid());
        else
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
            case Refused::Reason::Epoch:
                storage.updater->handleClosedEpoch(joined);
                break;
            default:
                break;
        }
        throw Coordination::Exception(refused.code, "Keeper has refused it at the path {}", refused.path);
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
        new_parts.clear();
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
        storage.updater->acknowledge(sequence, id);
        for (const auto & new_part : new_parts)
            new_part.attempt->setCommitted();
    }

    StorageSharedMergeTree & storage;
    const Settings & settings;
    const QueryStatusPtr query_status;

    /// The last request, if its outcome is not known.
    std::optional<Sent> sent;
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
        PartitionStatement(*this, query_context).run("the search for all partitions", [&](const JoinedPtr & joined)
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

bool StorageSharedMergeTree::tryAttachPart(
    const JoinedPtr & joined, const String & detached_uid, String & new_name, PartitionStatement & statement)
{
    new_name.clear();
    updater->waitForHead(joined, [&] { statement.checkCancelled(); });
    const auto detached_record = updater->tryGetDetachedPart(detached_uid);
    if (!detached_record)
        return true;
    const auto & detached = *detached_record;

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
    /// Refused if another statement has taken the detached part, or if a drop of the partition has taken the block number away.
    return !statement.send(*joined, attach, entry, /*views=*/ {}, std::move(new_parts), /*is_last=*/ true);
}

PartitionCommandsResultInfo StorageSharedMergeTree::attachPartition(
    const PartitionCommand & command, const StorageMetadataPtr &, ContextPtr query_context)
{
    if (!command.from_path.empty())
        throwNotImplemented("ATTACH PART ... FROM a directory");

    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::attachPartition");
    DetachedRecords records;
    PartitionStatement search(*this, query_context);
    search.run("the search for detached parts", [&](const JoinedPtr & joined)
    {
        updater->waitForHead(joined, [&] { search.checkCancelled(); });
        records = selectDetachedParts(command.partition, command.part, /*part_like=*/ false, query_context);
        return true;
    });

    /// One commit for each part, as in the other engines of the family.
    PartitionCommandsResultInfo results;
    for (const auto & record : records)
    {
        String new_name;
        PartitionStatement statement(*this, query_context);
        statement.run(fmt::format("the attach of the part {}", record->name),
            [&](const JoinedPtr & joined) { return tryAttachPart(joined, record->uid, new_name, statement); });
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

struct StorageSharedMergeTree::CopiedPart
{
    PartitionStatement::NewPart new_part;
    PartRecord record;
};

StorageSharedMergeTree::CopiedPart StorageSharedMergeTree::copyPart(
    const JoinedPtr & joined, const DataPartPtr & source, const MergeTreePartInfo & info, Int32 metadata_version,
    bool keep_calculated_files, const PartitionStatement & statement, const ContextPtr & query_context)
{
    const auto directory = "tmp_replace_from_" + getRandomASCIIString(32);
    CopiedPart result;
    auto & [attempt, part] = result.new_part;
    attempt = startPart(joined, 'c', directory);

    auto invalidated_columns = IMergeTreeDataPart::getSystemColumnsToInvalidate(source->info);
    invalidated_columns.insert(source->invalidated_system_columns.begin(), source->invalidated_system_columns.end());
    MutableDataPartStoragePtr storage;
    if (keep_calculated_files)
    {
        IDataPartStorage::ClonePartParams params;
        /// Otherwise the archive of a packed part would be written again, and all of its data would go through this server. The version in
        /// the record is the one that counts. For the same reason `copy_instead_of_hardlink` is not set. Nothing is ever linked here.
        params.keep_metadata_version = true;
        params.invalidated_columns_to_write = std::move(invalidated_columns);
        storage = source->getDataPartStorage().freezeRemote(
            relative_data_path, directory, overlay_disk, query_context->getReadSettings(), query_context->getWriteSettings(),
            /*save_metadata_callback=*/ {}, params);
    }
    else
    {
        const SharedMergeTree::CopyPartSettings copy_settings
        {
            .read_settings = query_context->getReadSettings(),
            .write_settings = query_context->getWriteSettings(),
            .temporary_data = query_context->getTempDataOnDisk(),
            .max_bytes_to_buffer_for_packed_part = (*getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part],
            .check_cancelled = [&] { statement.checkCancelled(); },
        };
        storage = SharedMergeTree::copyPartWithoutCalculatedFiles(
            dynamic_cast<const DataPartStorageOnDiskBase &>(source->getDataPartStorage()), source->checksums, overlay_disk, relative_data_path,
            directory, invalidated_columns, copy_settings);
    }

    part = MergeTreeDataPartBuilder(*this, info.getPartNameAndCheckFormat(format_version), storage, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);
    part->setMetadataVersion(metadata_version);
    part->modification_time = time(nullptr);
    part->version->loadAndUpdateMetadata();
    result.record = attempt->makeRecord(*part, /*is_copy=*/ true);
    return result;
}

bool StorageSharedMergeTree::tryReplacePartition(
    const JoinedPtr & joined, const String & partition_id, bool replace, CopiedParts & copies, PartitionStatement & statement)
{
    const auto client = std::make_shared<ZooKeeperWithFaultInjection>(joined->keeper);
    const auto & table = *joined->table;

    /// As for `DROP PARTITION`: before the block numbers, so that another statement which is committed in between is noticed.
    SharedMergeTreeKeeper::PartitionViews views;
    if (replace)
        views = table.readPartitions(*joined->keeper, joined->epoch, {partition_id});
    const auto view = views.find(partition_id);
    auto entry = statement.makeEntry(*joined, "replace");
    const auto fence = SharedMergeTree::AttemptID::parse(entry.id);
    Strings partitions;
    partitions.reserve(copies.size());
    for (const auto & copy : copies)
        partitions.push_back(copy.new_part.part->info.getPartitionId());
    auto commit = replace
        ? table.allocateReplace(client, joined->epoch, fence, partition_id, view == views.end() ? nullptr : &view->second, copies.size())
        : table.allocateAdditions(client, joined->epoch, fence, partitions);
    if (commit->blockNumber())
    {
        table.removeEarlierFences(*commit, view->second, [&] { statement.checkCancelled(); });
        entry.void_ranges.push_back({{0, commit->blockNumber() - 1}, partition_id});
    }

    for (size_t i = 0; i < copies.size(); ++i)
    {
        auto & [new_part, record] = copies[i];
        auto & part = *new_part.part;
        setBlockNumber(part, commit->blockNumbers()[i]);
        moveToFinalDirectory(part, new_part.attempt->uid());
        record.name = part.name;
        /// Without its small files. The entry can have a thousand parts, and every replica reads all of it.
        entry.added.push_back({record, {}});
    }

    while (true)
    {
        statement.checkCancelled();
        entry.removed.clear();
        if (commit->blockNumber())
        {
            /// From now on only merges change the parts below the block number, so this list is complete.
            for (const auto & part : updater->applyToHead(joined, {partition_id}, [&] { statement.checkCancelled(); }).parts)
                if (part.info.max_block < commit->blockNumber())
                    entry.removed.push_back(*part.record);
            if (entry.removed.size() > max_parts_of_drop)
                throw Exception(ErrorCodes::LIMIT_EXCEEDED,
                    "Cannot replace the {} parts of the partition {} in one transaction, the limit is {}. Wait until they are merged",
                    entry.removed.size(), partition_id, max_parts_of_drop);
        }
        FailPointInjection::pauseFailPoint(FailPoints::smt_replace_partition_pause_before_commit);

        PartitionStatement::NewParts new_parts;
        /// If this throws, each copy still has its attempt.
        new_parts.reserve(copies.size());
        for (auto & copy : copies)
            new_parts.push_back(std::move(copy.new_part));
        SCOPE_EXIT({
            /// Empty if they were sent, and nobody knows yet what has become of them.
            for (size_t i = 0; i < new_parts.size(); ++i)
                copies[i].new_part = std::move(new_parts[i]);
            if (new_parts.empty())
                copies.clear();
        });
        const auto refused = statement.send(*joined, commit, entry, views, std::move(new_parts), /*is_last=*/ true, /*keep_refused_parts=*/ true);
        if (!refused)
            return true;
        /// After a merge, the list has to be read again. Everything else needs new block numbers.
        if (refused->reason != Refused::Reason::MissingInput)
            return false;
    }
}

void StorageSharedMergeTree::replacePartitionFrom(const StoragePtr & source_table, const ASTPtr & partition, bool replace, ContextPtr query_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::replacePartitionFrom");
    const auto & query_settings = query_context->getSettingsRef();
    const auto lock = lockForShare(query_context->getCurrentQueryId(), query_settings[Setting::lock_acquire_timeout]);
    const auto source_lock = source_table->lockForShare(query_context->getCurrentQueryId(), query_settings[Setting::lock_acquire_timeout]);
    if (partition->as<ASTPartition &>().all)
        throwNotImplemented("ATTACH PARTITION ALL FROM");

    const auto metadata_snapshot = getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    const auto source_metadata_snapshot = source_table->getInMemoryMetadataPtr(query_context, /*bypass_metadata_cache=*/ true);
    auto & source = checkStructureAndGetMergeTreeData(
        source_table, source_metadata_snapshot, metadata_snapshot, /*allow_different_partition_key=*/ false);
    const auto partition_id = getPartitionIDFromQuery(partition, query_context);
    const String command = fmt::format("{} PARTITION {} FROM", replace ? "REPLACE" : "ATTACH", partition_id);

    PartitionStatement statement(*this, query_context);
    DataPartsVector source_parts;
    DataPartsVector source_patches;
    const auto shared_source = castStorage<StorageSharedMergeTree>(source_table, DeferredTable::Load);
    const bool is_same_engine = shared_source != nullptr;
    if (shared_source)
    {
        /// All parts that were acknowledged on any replica. As long as they are held here, nobody deletes their objects.
        const auto check_cancelled = [&] { statement.checkCancelled(); };
        const auto source_joined = shared_source->session->tryGetJoined();
        if (!source_joined)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} is in readonly mode at the moment", source.getStorageID().getNameForLogs());
        shared_source->updater->waitForHead(source_joined, check_cancelled);
        source_parts = shared_source->updater->getOpenedParts(check_cancelled, partition_id);
        shared_source->updater->checkReadable();
    }
    else
    {
        const auto parts_lock = source.lockParts();
        source_parts = source.getVisibleDataPartsVectorInPartition(query_context, partition_id, parts_lock);
        source_patches = source.getPatchPartsVectorForPartition(partition_id, parts_lock);
    }
    source.assertNoPatchesForParts(source_parts, source_patches, command);
    source.assertNoUnappliedMetadataMutationsForParts(source_parts, source_metadata_snapshot, command);
    for (const auto & part : source_parts)
        if (!canReplacePartition(part))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot execute {}, because the part {} has another granularity than the table", command, part->name);
    if (source_parts.empty())
    {
        if (!replace)
            return;
        if (!query_settings[Setting::allow_replace_partition_from_empty_source])
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The table {} has no parts in the partition {}, so {} would only drop the partition. Use `DROP PARTITION` for that, "
                "or the setting `allow_replace_partition_from_empty_source`", source.getStorageID().getNameForLogs(), partition_id, command);
    }
    if (source_parts.size() > max_parts_of_replace)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "Cannot add {} parts in one transaction, the limit is {}. Merge the parts of {} first",
            source_parts.size(), max_parts_of_replace, source.getStorageID().getNameForLogs());

    CopiedParts copies;
    auto discard_copies = [&]
    {
        PartitionStatement::NewParts new_parts;
        new_parts.reserve(copies.size());
        for (auto & copy : copies)
            new_parts.push_back(std::move(copy.new_part));
        copies.clear();
        statement.discard(new_parts);
    };
    SCOPE_EXIT_MEMORY_SAFE({ discard_copies(); });
    statement.run(command, [&](const JoinedPtr & joined)
    {
        /// A part can only be committed under the epoch that has written it.
        if (!copies.empty() && copies.front().new_part.attempt->getJoined().epoch.epoch != joined->epoch.epoch)
            discard_copies();
        while (copies.size() < source_parts.size())
        {
            statement.checkCancelled();
            const auto & part = source_parts[copies.size()];
            /// The block number is only a placeholder. If both tables merge in different ways, the part counts as not merged yet.
            const MergeTreePartInfo info(partition_id, 0, 0, getLevelForAdoptedPart(source, part->info.level));
            copies.push_back(copyPart(joined, part, info, metadata_snapshot->getMetadataVersion(), is_same_engine, statement, query_context));
        }
        return tryReplacePartition(joined, partition_id, replace, copies, statement);
    });

    if (!is_same_engine && !source_parts.empty() && metadata_snapshot->hasProjections())
        LOG_WARNING(log, "The parts of the partition {} were copied from another engine without their projections, so they are not merged "
            "with new parts until the projections are built. For that, set `materialize_projections_on_merge` = 1 and run "
            "OPTIMIZE TABLE {} PARTITION ID '{}' FINAL before the next insert", partition_id, getStorageID().getFullTableName(), partition_id);
}

StorageSharedMergeTree::CopiedPart StorageSharedMergeTree::uploadPartFromBackup(
    const JoinedPtr & joined, const IBackup & backup, const String & path_in_backup, const MergeTreePartInfo & info,
    const StorageMetadataPtr & metadata_snapshot, bool keep_calculated_files, const PartitionStatement & statement, const ContextPtr & query_context)
{
    const auto directory = "tmp_restore_" + getRandomASCIIString(32);
    const auto path = std::filesystem::path(relative_data_path) / directory;
    CopiedPart result;
    auto & [attempt, part] = result.new_part;
    attempt = startPart(joined, 'c', directory);

    const auto invalidated_columns = IMergeTreeDataPart::getSystemColumnsToInvalidate(info);
    auto names = backup.listFiles(path_in_backup, /*recursive=*/ true);
    const bool is_packed = std::ranges::contains(names, DataPartStorageOnDiskPacked::DATA_FILE_NAME);
    MergeTreeDataPartChecksums new_checksums;
    if (!keep_calculated_files && is_packed)
    {
        /// The calculated files are inside the archive, so it is written again. Such a part is small.
        const auto temporary_disk = query_context->getGlobalTemporaryVolume()->getDisk();
        const TemporaryFileOnDisk temporary(temporary_disk, "tmp_restore_");
        const std::filesystem::path temporary_path = temporary.getRelativePath();
        temporary_disk->createDirectories(temporary_path);
        backup.copyFileToDisk(joinBackupPath(path_in_backup, DataPartStorageOnDiskPacked::DATA_FILE_NAME), temporary_disk,
            temporary_path / DataPartStorageOnDiskPacked::DATA_FILE_NAME, WriteMode::Rewrite, /*sync=*/ false);

        const DataPartStorageOnDiskPacked source(
            std::make_shared<SingleDiskVolume>("volume_" + directory, temporary_disk, 0), temporary_path.parent_path(), temporary_path.filename(),
            query_context->getReadSettings(), /*initialize_=*/ true);
        MergeTreeDataPartChecksums checksums;
        checksums.read(*source.readFile("checksums.txt", query_context->getReadSettings(), /*read_hint=*/ {}));
        const SharedMergeTree::CopyPartSettings copy_settings
        {
            .read_settings = query_context->getReadSettings(),
            .write_settings = query_context->getWriteSettings(),
            .temporary_data = query_context->getTempDataOnDisk(),
            .max_bytes_to_buffer_for_packed_part = (*getSettings())[MergeTreeSetting::max_bytes_to_buffer_for_packed_part],
            .check_cancelled = [&] { statement.checkCancelled(); },
        };
        SharedMergeTree::copyPartWithoutCalculatedFiles(
            source, checksums, overlay_disk, relative_data_path, directory, invalidated_columns, copy_settings);
        names.clear();
    }
    else
        overlay_disk->createDirectories(path);

    if (!keep_calculated_files && !is_packed)
    {
        new_checksums.read(*backup.readFile(joinBackupPath(path_in_backup, "checksums.txt")));
        NameSet all_names(names.begin(), names.end());
        for (const auto & [name, _] : new_checksums.files)
            all_names.insert(name);
        const auto calculated = SharedMergeTree::getCalculatedFiles(all_names);
        for (const auto & name : calculated)
            new_checksums.remove(name);
        /// The files in subdirectories belong to projections.
        std::erase_if(names, [&](const auto & name) { return calculated.contains(name) || name.contains('/') || name == "checksums.txt"; });
        const auto out = overlay_disk->writeFile(path / "checksums.txt", 4096, WriteMode::Rewrite, query_context->getWriteSettings());
        new_checksums.write(*out);
        out->finalize();
    }

    NameSet projections;
    for (const auto & name : names)
    {
        statement.checkCancelled();
        /// The version in the record is the one that counts, and transactions are not supported.
        if (name.ends_with(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME) || name.ends_with(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME)
            || name.ends_with(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME))
            continue;
        if (const auto end = name.rfind('/'); end != String::npos && projections.insert(name.substr(0, end)).second)
            overlay_disk->createDirectories(path / name.substr(0, end));

        const auto file_in_backup = joinBackupPath(path_in_backup, name);
        if (SharedMergeTreePartDirectories::getMaxInlineBytes(name) > 1)
        {
            /// It belongs into the manifest. A copy inside the object storage would be one more object to read whenever the part is opened.
            const auto in = backup.readFile(file_in_backup);
            const auto out = overlay_disk->writeFile(path / name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, query_context->getWriteSettings());
            copyData(*in, *out);
            out->finalize();
        }
        else
            backup.copyFileToDisk(file_in_backup, overlay_disk, path / name, WriteMode::Rewrite, /*sync=*/ false);
    }
    /// The part gets a new block number, so the stored ones do not count any more.
    if (!names.empty())
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*overlay_disk, path, invalidated_columns, query_context->getWriteSettings());

    const auto volume = std::make_shared<SingleDiskVolume>("volume_" + directory, overlay_disk, 0);
    part = getDataPartBuilder(info.getPartNameAndCheckFormat(format_version), volume, directory, getReadSettings(), PartDirIntent::OpenExisting)
        .withPartInfo(info)
        .withPartFormatFromDisk()
        .build();
    part->loadColumnsChecksumsIndexes(require_part_metadata, /*check_consistency=*/ true);

    /// The definition in a backup need not fit its parts: other engines read it first and collect the parts later. A column that the
    /// table does not have was dropped or renamed, and the next merge would remove its values for good. With another type, each query
    /// would convert the values, which can fail or change them.
    for (const auto & column : part->getColumns())
    {
        if (metadata_snapshot->virtuals.tryGet(column.name, VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader))
            continue;
        const auto expected = metadata_snapshot->getColumns().tryGetPhysical(column.name);
        if (!expected)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The part {} of the backup has the column {}, which the table {} does not have",
                path_in_backup, backQuoteIfNeed(column.name), getStorageID().getNameForLogs());
        if (!expected->type->equals(*column.type))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The column {} has the type {} in the part {} of the backup, and the type {} in the table {}",
                backQuoteIfNeed(column.name), column.type->getName(), path_in_backup, expected->type->getName(), getStorageID().getNameForLogs());
    }

    part->setMetadataVersion(metadata_snapshot->getMetadataVersion());
    part->modification_time = time(nullptr);
    part->version->loadAndUpdateMetadata();
    result.record = attempt->makeRecord(*part, /*is_copy=*/ true);
    return result;
}

/// Shared by the tasks that upload the parts. The last one commits all of them. If one fails, nothing is committed, and the objects of
/// the others are deleted together with this object.
class StorageSharedMergeTree::PartsOfRestore : private boost::noncopyable
{
public:
    PartsOfRestore(
        std::shared_ptr<StorageSharedMergeTree> storage_, BackupPtr backup_, ContextPtr context_, JoinedPtr joined_,
        StorageMetadataPtr metadata_snapshot_, DefinitionInBackup definition_, size_t parts_left_)
        : storage(std::move(storage_)), backup(std::move(backup_)), context(std::move(context_)), joined(std::move(joined_))
        , metadata_snapshot(std::move(metadata_snapshot_)), definition(definition_), statement(*storage, context), parts_left(parts_left_)
    {
    }

    ~PartsOfRestore()
    {
        for (auto & [_, copy] : uploaded)
            discard(copy);
    }

    void upload(const MergeTreePartInfo & info_in_backup, const String & path_in_backup)
    {
        const MergeTreePartInfo info(info_in_backup.getPartitionId(), 0, 0, definition.keep_level ? info_in_backup.level : 0);
        auto copy = storage->uploadPartFromBackup(joined, *backup, path_in_backup, info, metadata_snapshot, definition.keep_calculated_files, statement, context);
        {
            std::lock_guard lock(mutex);
            /// So that the rows keep their order.
            uploaded.emplace_back(info_in_backup, std::move(copy));
            if (--parts_left)
                return;
        }
        attach();
    }

private:
    void discard(CopiedPart & copy)
    {
        PartitionStatement::NewParts new_parts;
        new_parts.push_back(std::move(copy.new_part));
        if (new_parts.front().attempt)
            statement.discard(new_parts);
    }

    /// All tasks have ended their uploads, so nobody else uses this object.
    void attach()
    {
        std::ranges::sort(uploaded, {}, [](const auto & part) { return std::tie(part.first.min_block, part.first.getPartitionId()); });
        const size_t total = uploaded.size();
        /// One commit adds up to a thousand parts, so most tables are restored as a whole or not at all.
        for (size_t start = 0; start < total; start += max_parts_of_replace)
        {
            CopiedParts copies;
            for (size_t i = start; i < std::min(start + max_parts_of_replace, total); ++i)
                copies.push_back(std::move(uploaded[i].second));
            SCOPE_EXIT_MEMORY_SAFE({
                for (auto & copy : copies)
                    discard(copy);
            });
            try
            {
                /// Of its own, because it can end with a commit whose outcome is unknown.
                PartitionStatement commit(*storage, context);
                commit.run("the RESTORE", [&](const JoinedPtr & current)
                {
                    if (!copies.empty() && copies.front().new_part.attempt->getJoined().epoch.epoch != current->epoch.epoch)
                        throw Exception(ErrorCodes::ABORTED, "This replica had to join the table again, so the uploaded parts cannot be used any more");
                    return storage->tryReplacePartition(current, /*partition_id=*/ {}, /*replace=*/ false, copies, commit);
                });
            }
            catch (Exception & e)
            {
                const bool is_unknown = e.code() == ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION;
                if (start || is_unknown)
                    e.addMessage("While attaching {} parts of a backup to the table {}: {} of them are there{}. "
                        "Run TRUNCATE TABLE before the RESTORE is repeated", total, storage->getStorageID().getNameForLogs(), start,
                        is_unknown ? fmt::format(", and nobody knows yet whether the next {} are, too", std::min(max_parts_of_replace, total - start)) : "");
                throw;
            }
        }
        LOG_INFO(storage->log, "Restored {} parts from the backup", total);
        if (!definition.keep_calculated_files && metadata_snapshot->hasProjections())
            LOG_WARNING(storage->log, "The definition in the backup is not the one of the table, so its parts were restored without their projections. "
                "They are not merged with new parts until the projections are built with ALTER TABLE {} MATERIALIZE PROJECTION",
                storage->getStorageID().getFullTableName());
    }

    const std::shared_ptr<StorageSharedMergeTree> storage;
    const BackupPtr backup;
    const ContextPtr context;
    const JoinedPtr joined;
    const StorageMetadataPtr metadata_snapshot;
    const DefinitionInBackup definition;
    PartitionStatement statement;

    std::mutex mutex;
    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, CopiedPart>> uploaded;
    size_t parts_left;
};

namespace
{

/// The other engines store the mutations that some part of the backup has not applied yet, and ignore them in RESTORE. Then an accepted
/// `UPDATE` or `DELETE` is lost, and the values of a renamed column too.
void checkMutationsInBackup(const IBackup & backup, const String & path, const StorageID & table_id)
{
    /// The names are numbers with leading zeros.
    auto names = backup.listFiles(path, /*recursive=*/ false);
    std::ranges::sort(names);
    Strings missing;
    for (const auto & name : names)
    {
        String text;
        readStringUntilEOF(text, *backup.readFile(joinBackupPath(path, name)));
        constexpr std::string_view prefix = "commands: ";
        const auto begin = text.starts_with(prefix) ? 0 : text.find(fmt::format("\n{}", prefix));
        if (begin == String::npos)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Cannot read the mutation {} in the backup of the table {}", name, table_id.getNameForLogs());
        ReadBufferFromString in(std::string_view(text).substr(text.find(prefix, begin) + prefix.size()));
        MutationCommands commands;
        commands.readText(in, /*with_pure_metadata_commands=*/ false);
        for (const auto & command : commands)
        {
            switch (command.type)
            {
                /// These change only files that are built again anyway, or the place of the rows.
                case MutationCommand::MATERIALIZE_INDEX:
                case MutationCommand::MATERIALIZE_PROJECTION:
                case MutationCommand::MATERIALIZE_STATISTICS:
                case MutationCommand::MATERIALIZE_TTL:
                case MutationCommand::DROP_INDEX:
                case MutationCommand::DROP_PROJECTION:
                case MutationCommand::DROP_STATISTICS:
                case MutationCommand::REWRITE_PARTS:
                    break;
                default:
                    missing.push_back(command.ast_text);
            }
        }
    }
    if (!missing.empty())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
            "The backup was made before these mutations had reached all parts of the table, so the restored table {} would miss them: {}. "
            "Restore the backup into a MergeTree table, run ALTER TABLE with them there again in this order, wait until they are done, "
            "and then use ATTACH PARTITION ... FROM", table_id.getNameForLogs(), fmt::join(missing, "; "));
}

}

StorageSharedMergeTree::DefinitionInBackup StorageSharedMergeTree::checkDefinitionFromBackup(const RestorerFromBackup & restorer, const StorageMetadataPtr & metadata_snapshot) const
{
    const auto query = restorer.getCreateQueryFromBackup(*this);
    const auto * definition = query->as<ASTCreateQuery>() ? query->as<ASTCreateQuery>()->storage : nullptr;
    if (!definition || !definition->engine)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The backup has no engine in the definition of {}", getStorageID().getNameForLogs());
    if (!definition->engine->name.ends_with("MergeTree"))
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The table {} cannot be restored from a backup of the engine {}",
            getStorageID().getNameForLogs(), definition->engine->name);
    if (restorer.isTableDefinitionSameAsInBackup(*this))
        /// The rules of `Graphite` are in the config of the server.
        return {.keep_level = merging_params.mode != MergingParams::Graphite, .keep_calculated_files = true};

    /// The parts are named by the partition key and sorted by the sorting key.
    const auto check_key = [&](const char * what, const ASTPtr & in_backup, const KeyDescription & expected)
    {
        const auto key = KeyDescription::getKeyFromAST(in_backup, metadata_snapshot->getColumns(), metadata_snapshot->virtuals, restorer.getContext());
        const auto format = [](const KeyDescription & description)
        {
            return description.expression_list_ast ? description.expression_list_ast->formatWithSecretsOneLine() : String{};
        };
        if (format(key) != format(expected) || key.reverse_flags != expected.reverse_flags)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The {} key of the table {} is ({}), but in the backup it is ({})",
                what, getStorageID().getNameForLogs(), format(expected), format(key));
    };
    const auto get = [](const IAST * ast) { return ast ? ast->clone() : nullptr; };
    check_key("partition", get(definition->partition_by), metadata_snapshot->getPartitionKey());
    check_key("sorting", get(definition->order_by ? definition->order_by : definition->primary_key), metadata_snapshot->getSortingKey());

    /// A part has the bounds of its times, calculated by the TTL in the backup. With another one, a merge would delete rows too early.
    const auto collect_ttls = [](const ASTPtr & table_ttl, const auto & column_ttls)
    {
        Strings res;
        if (table_ttl)
            res.push_back("TTL " + table_ttl->formatWithSecretsOneLine());
        for (const auto & [name, ttl] : column_ttls)
            res.push_back(fmt::format("{} TTL {}", backQuoteIfNeed(name), ttl->formatWithSecretsOneLine()));
        return fmt::format("{}", fmt::join(res, ", "));
    };
    MapWithMemoryTracking<String, ASTPtr> ttls_in_backup;
    if (const auto * columns = query->as<ASTCreateQuery>()->columns_list; columns && columns->columns)
        for (const auto & child : columns->columns->children)
            if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getTTL())
                ttls_in_backup.emplace(column->name, column->getTTL());
    MapWithMemoryTracking<String, ASTPtr> ttls;
    for (const auto & column : metadata_snapshot->getColumns())
        if (column.ttl)
            ttls.emplace(column.name, column.ttl);
    const auto in_backup = collect_ttls(get(definition->ttl_table), ttls_in_backup);
    const auto expected = collect_ttls(metadata_snapshot->getTableTTLs().definition_ast, ttls);
    if (in_backup != expected)
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "The TTL of the table {} is ({}), but in the backup it is ({}). Restore the table with "
            "the TTL of the backup, and change it afterwards with ALTER TABLE", getStorageID().getNameForLogs(), expected, in_backup);

    /// `FINAL` takes a part with a level as merged by the rules of this table. An index, a projection or a statistic of the same name can
    /// have another expression, and nothing in the part shows that. Queries would leave out rows.
    return {.keep_level = merging_params.mode == MergingParams::Ordinary, .keep_calculated_files = false};
}

void StorageSharedMergeTree::restoreDataFromBackup(
    RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSharedMergeTree::restoreDataFromBackup");
    const auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;
    if (restorer.getRestoreSettings().restore_broken_parts_as_detached)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{} does not support RESTORE with the setting `restore_broken_parts_as_detached`", getName());
    /// The other replicas get the parts from the log.
    if (!restorer.getRestoreCoordination()->acquireInsertingDataIntoReplicatedTable(zookeeper_info.full_path))
        return;

    const auto context = restorer.getContext();
    PartitionStatement statement(*this, context);
    const auto joined = session->getJoined();
    updater->waitForHead(joined, [&] { statement.checkCancelled(); });
    if (!updater->getSnapshot().parts.empty())
    {
        /// The path was written by hand and belongs to a living table. The rows can be the ones of the backup.
        if (!restorer.existedBefore(*this))
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "The RESTORE has created the table {}, but there is data at its path {} in Keeper already, so this is a replica of another table. "
                "Restore under another path", getStorageID().getNameForLogs(), zookeeper_info.path);
        if (!restorer.isNonEmptyTableAllowed())
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                "Cannot restore the table {} because it already contains some data. If an earlier RESTORE has ended with an error, it can have "
                "succeeded nevertheless, completely or in part. Run TRUNCATE TABLE to repeat it. With the settings `structure_only` = 1 or "
                "`restore_table_data` = 0 no data is restored, and with `allow_non_empty_tables` = 1 the rows are added", getStorageID().getNameForLogs());
    }

    const auto metadata_snapshot = getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
    const auto definition = checkDefinitionFromBackup(restorer, metadata_snapshot);

    std::optional<std::unordered_set<String>> partition_ids;
    if (partitions)
        partition_ids = getPartitionIDsFromQuery(*partitions, context);
    VectorWithMemoryTracking<std::pair<MergeTreePartInfo, String>> selected;
    for (const auto & name : backup->listFiles(data_path_in_backup, /*recursive=*/ false))
    {
        const auto path = joinBackupPath(data_path_in_backup, name);
        if (name == "mutations")
        {
            checkMutationsInBackup(*backup, path, getStorageID());
            continue;
        }
        const auto info = MergeTreePartInfo::tryParsePartName(name, format_version);
        if (!info || info->isPatch())
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "{} in the backup is not a part that can be restored", path);
        if (!partition_ids || partition_ids->contains(info->getPartitionId()))
            selected.emplace_back(*info, path);
    }
    if (selected.empty())
        return;

    const auto parts = std::make_shared<PartsOfRestore>(
        std::static_pointer_cast<StorageSharedMergeTree>(shared_from_this()), backup, context, joined, metadata_snapshot, definition, selected.size());
    for (const auto & [info, path] : selected)
        restorer.addDataRestoreTask([parts, info, path, current_component = Coordination::getCurrentComponent()]
        {
            const auto task_component_guard = Coordination::setCurrentComponent(current_component);
            parts->upload(info, path);
        });
}

}
