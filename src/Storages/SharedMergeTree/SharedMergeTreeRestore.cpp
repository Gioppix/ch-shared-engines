#include <Storages/SharedMergeTree/SharedMergeTreeRestore.h>

#include <Storages/SharedMergeTree/RecoveredTree.h>
#include <Storages/SharedMergeTree/RecoveryIndex.h>
#include <Core/UUID.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int TABLE_IS_READ_ONLY;
}

using namespace SharedMergeTree;
using BuildResult = SharedMergeTreeKeeper::BuildResult;
using OpenState = SharedMergeTreeKeeper::OpenState;

namespace
{

/// The generation with which every new table begins.
constexpr UInt64 first_generation = 1;
/// A server writes something for each root at least every 30 seconds, see "Is the old side alive?" in `RECOVERY.md`.
constexpr time_t seconds_until_not_in_use = 300;

bool isFree(OpenState state)
{
    return state == OpenState::Missing || state == OpenState::Empty;
}

String describeEnd(const IncarnationEnd & end, const String & source)
{
    if (end.successor)
        return fmt::format("The table {} was recovered as {} in another place (root id {})", source, *end.successor, end.root_id);
    return fmt::format("The table {} was dropped (root id {})", source, end.root_id);
}

}

SharedMergeTreeRestore::SharedMergeTreeRestore(Target target_, Callbacks callbacks_, LoggerPtr log_)
    : target(std::move(target_)), callbacks(std::move(callbacks_)), log(std::move(log_))
{
}

void SharedMergeTreeRestore::run(const ZooKeeperRetriesInfo & retries_info)
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeRestore::run");
    try
    {
        bool is_finished = false;
        while (!is_finished)
            ZooKeeperRetriesControl("SharedMergeTreeRestore::run", log, retries_info).retryLoop([&]
            {
                callbacks.check_cancelled();
                is_finished = goOn(*callbacks.get_keeper());
            });
    }
    catch (...)
    {
        try
        {
            if (unfinished)
                SharedMergeTreeKeeper::disarmReservation(*callbacks.get_keeper(), *unfinished);
        }
        catch (...)
        {
            /// The fence is ephemeral, so the end of the session prevents it, too.
            tryLogCurrentException(log, "Cannot withdraw the reservation of the path");
        }
        throw;
    }
}

bool SharedMergeTreeRestore::goOn(zkutil::ZooKeeper & keeper)
{
    if (unfinished)
    {
        SharedMergeTreeKeeper::disarmReservation(keeper, *unfinished);
        unfinished.reset();
    }

    const auto reservation = SharedMergeTreeKeeper::readReservation(keeper, target.table_path, target.root);
    if (!reservation)
    {
        const auto state = look(keeper);
        if (!isFree(state))
            return state != OpenState::Recovery;
        reserve(keeper);
        return false;
    }
    if (reservation->is_abandoned)
    {
        LOG_INFO(log, "Removing the attempt {} to recover the table at {}, which was given up", reservation->record.incarnation, target.table_path);
        SharedMergeTreeKeeper::finishAbandoning(keeper, target.table_path, *reservation, callbacks.check_cancelled);
        return false;
    }

    const auto & record = reservation->record;
    auto registry = target.location;
    registry.table_path = target.table_path;
    registry.incarnation = record.incarnation;
    registry.root_id = record.root_id;
    registry.shards = record.shards;
    const SharedMergeTreeKeeper table(
        TableMarker{record.incarnation, record.root, record.root_id, record.shards, {}, {}}, std::move(registry), /*has_recovery_=*/ true);

    const auto source_objects = callbacks.get_recovery_objects(record.source);
    const IncarnationEnd own_end{.decision = "successor", .root_id = record.root_id, .successor = record.incarnation, .extensions = {}};
    auto check_end = [&](const std::optional<IncarnationEnd> & end)
    {
        /// Without the keys that this version does not know. A worker of a later version can have written them, and the attempt is still the same.
        if (end && (end->decision != own_end.decision || end->root_id != own_end.root_id || end->successor != own_end.successor))
            giveUp(keeper, *reservation, ErrorCodes::TABLE_IS_READ_ONLY, describeEnd(*end, record.source) + ", so it cannot be recovered here");
        return end.has_value();
    };

    std::optional<FirstState> first;
    const bool is_decided = check_end(source_objects.tryRead<IncarnationEnd>(incarnation_end_name));
    if (is_decided)
    {
        /// Usually only the answer or the last step got lost. But Keeper can also have gone back to the middle of the attempt.
        const TableObject own{record.incarnation, target.table_path, record.root, record.root_id, record.shards, 0, {}};
        first = readFirstState(callbacks.get_recovery_objects(record.incarnation), own, first_generation, callbacks.check_cancelled);
        if (!first)
        {
            /// Another worker has published the table since this one has looked, and a base has replaced the first state.
            const auto present = SharedMergeTreeKeeper::readReservation(keeper, target.table_path, target.root);
            if (!present || present->czxid != reservation->czxid)
                return false;
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The table {} was already recovered as {} and has changed since, but Keeper has gone back to the middle of that recovery. "
                "Remove all nodes at {} from Keeper and repeat the statement, then it recovers {}",
                record.source, record.incarnation, target.table_path, record.incarnation);
        }
    }
    else
    {
        LOG_INFO(log, "Recovering the table {} at {} as {}", record.source, target.table_path, record.incarnation);
        const auto source = source_objects.tryRead<TableObject>("table", /*is_expected=*/ true);
        if (!source || source->incarnation != record.source || source->table_path != target.table_path || source->shards != record.shards)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The object storage has no matching description of the table {}", record.source);

        /// Somebody else can have reserved the path.
        checkCanRead(*source);
        callbacks.check_cancelled();
        const auto generation = closeGeneration(keeper, *source);
        if (!generation)
            giveUp(keeper, *reservation, ErrorCodes::TABLE_IS_READ_ONLY,
                fmt::format("The table {} has turned its recovery off, so the object storage does not have its state", record.source));
        callbacks.check_cancelled();

        announce(*reservation, *source);
        check_end(source_objects.tryRead<IncarnationEnd>(incarnation_end_name));
        callbacks.check_cancelled();

        first = fixState(keeper, table, *reservation, *source, *generation);
        if (!first)
            return false;
    }
    callbacks.check_cancelled();

    const auto tree = makeRecoveredTree(record, target.table_path, first->name, first->folded);
    switch (table.buildRecoveredTree(keeper, *reservation, tree, callbacks.check_cancelled))
    {
        case BuildResult::Complete:
            break;
        case BuildResult::NoReservation:
            return false;
        case BuildResult::OwnerDropped:
            /// The lost table has this successor for good, so nobody may give it up.
            if (is_decided)
                throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                    "The table {} was recovered as {}, but its nodes are incomplete, and it uses objects of a table that was dropped since",
                    record.source, record.incarnation);
            giveUp(keeper, *reservation, ErrorCodes::TABLE_IS_READ_ONLY, fmt::format(
                "The table {} uses objects of a table that was dropped meanwhile. Repeat the statement", record.source));
    }
    callbacks.check_cancelled();

    if (!is_decided)
    {
        /// This is the only step that decides.
        check_end(source_objects.writeOnce(incarnation_end_name, own_end));
        LOG_INFO(log, "The table {} is the successor of {}, with {} parts and {} detached parts. {} of the detached ones are from inserts that "
            "nobody knows to be confirmed, see the reason in `system.detached_parts`",
            record.incarnation, record.source, first->folded.state.parts.size(), first->folded.state.detached.size(),
            std::ranges::count_if(first->folded.records, [](const auto & part) { return part.unconfirmed.has_value(); }));
        callbacks.check_cancelled();
    }
    table.publishRecoveredTable(keeper, *reservation, tree);
    return false;
}

OpenState SharedMergeTreeRestore::look(zkutil::ZooKeeper & keeper) const
{
    return SharedMergeTreeKeeper::tryOpen(keeper, target.table_path, target.root, {}, callbacks.check_cancelled).state;
}

void SharedMergeTreeRestore::reserve(zkutil::ZooKeeper & keeper)
{
    TableObject source;
    try
    {
        source = findSource();
        if (!target.is_forced)
            checkNotInUse(keeper, source);
        checkCanRead(source);
    }
    catch (...)
    {
        /// Another server can have recovered the table in this Keeper since the look at the path. Then this is about the new one.
        if (isFree(look(keeper)))
            throw;
        return;
    }
    callbacks.get_recovery_objects(source.incarnation).checkConditionalWrites();
    callbacks.check_cancelled();

    const auto root_id = SharedMergeTreeKeeper::initializeRoot(keeper, target.root, getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType())).root_id;
    unfinished.emplace(SharedMergeTreeKeeper::reserveIncarnation(keeper, target.root, root_id));
    auto registry = target.location;
    registry.table_path = target.table_path;
    registry.incarnation = unfinished->incarnation();
    registry.root_id = root_id;
    registry.shards = source.shards;
    const SharedMergeTreeKeeper table(
        TableMarker{unfinished->incarnation(), target.root, root_id, source.shards, {}, {}}, std::move(registry), /*has_recovery_=*/ true);
    try
    {
        table.reserveRecovery(keeper, source.incarnation, *unfinished);
    }
    catch (const Coordination::Exception & e)
    {
        if (!Coordination::isUserError(e.code))
            throw;
        LOG_DEBUG(log, "The path {} has changed while it was reserved, will look again: {}", target.table_path, e.displayText());
    }
}

TableObject SharedMergeTreeRestore::findSource() const
{
    const auto index = readRecoveryIndex(
        target.table_path, callbacks.get_recovery_index(target.table_path), callbacks.get_recovery_objects, callbacks.check_cancelled);
    VectorWithMemoryTracking<TableObject> found;
    String names;
    for (const auto & [incarnation, table] : index.current)
    {
        if (!findRecoverableGeneration(callbacks.get_recovery_objects(incarnation)))
            continue;
        found.push_back(table);
        names += (names.empty() ? "" : ", ") + incarnation;
    }
    if (found.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Neither Keeper nor the object storage has a table with the path {} that can be restored. "
            "See `system.shared_merge_tree_recoverable` for all that can be", target.table_path);
    if (found.size() > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The object storage has several tables with the path {}: {}. Nobody knows which one is meant", target.table_path, names);
    return std::move(found.front());
}

void SharedMergeTreeRestore::checkNotInUse(zkutil::ZooKeeper & keeper, const TableObject & source) const
{
    const auto objects = callbacks.get_recovery_objects(source.incarnation);
    const auto now = objects.getStorageTime();
    String root_id;
    const bool is_same_root = keeper.tryGet(target.root + "/id", root_id) && parseRecord<RootID>(root_id).root_id == source.root_id;
    const auto advice = is_same_root
        ? fmt::format("This Keeper has the root {} of the table, so only the nodes of the table are gone, and any server with another table of this "
            "root writes such signs. If nobody uses the table any more, and this Keeper is no copy of another one, use "
            "`SYSTEM RESTORE REPLICA ... FORCE`", source.root_id)
        : fmt::format("It seems to be there under another Keeper. Then this server has the wrong Keeper configuration, and a recovery would stop "
            "the table there. If Keeper was really lost, repeat the statement {} seconds after the last server has stopped, or use "
            "`SYSTEM RESTORE REPLICA ... FORCE`. A server that still runs with the other Keeper can confirm inserts for {} seconds after that, "
            "and their rows are not in the recovered table", seconds_until_not_in_use, seconds_until_not_in_use);
    auto check = [&](const SharedMergeTreeRecoveryObjects::ListedObject & object, const String & what)
    {
        if (now - object.last_modified < seconds_until_not_in_use)
            throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
                "The table {} seems to be in use: {} was written {} seconds ago. {}", source.incarnation, what, now - object.last_modified, advice);
    };
    for (const auto & object : callbacks.get_root_objects(source.root_id).listWithTimes())
        if (object.name == "alive")
            check(object, fmt::format("the sign of life of its root {}", source.root_id));
    /// All that the table writes itself, also at its beginning: a table that was recovered a moment ago has no delta yet. The other objects
    /// are from attempts to recover it.
    for (const auto & object : objects.listWithTimes())
        for (const auto * prefix : {"first-", "start-", "base-", "delta-"})
            if (object.name.starts_with(prefix))
                check(object, object.name);
}

void SharedMergeTreeRestore::checkCanRead(const TableObject & source)
{
    if (readable_source == source.incarnation)
        return;
    const auto objects = callbacks.get_recovery_objects(source.incarnation);
    const auto generation = findRecoverableGeneration(objects);
    /// The table has just turned its recovery off, and `closeGeneration` finds that, too.
    if (!generation)
        return;
    /// Also the segments with the records of all parts. If one of them is damaged and the table was closed already, it could not go on under
    /// its old Keeper either, if that came back. They are read again later, because the table can still change until it is closed.
    readRecoveryState(objects, source, *generation, ReadChain::Listed, callbacks.check_cancelled);
    readable_source = source.incarnation;
}

std::optional<UInt64> SharedMergeTreeRestore::closeGeneration(zkutil::ZooKeeper & keeper, const TableObject & source) const
{
    const auto source_objects = callbacks.get_recovery_objects(source.incarnation);
    while (const auto generation = findRecoverableGeneration(source_objects))
    {
        const auto name = getGenerationEndName(*generation);
        /// The attempt can be old, and somebody can have started the servers of the table again since.
        if (!target.is_forced && !source_objects.tryRead<GenerationEnd>(name))
            checkNotInUse(keeper, source);
        const auto end = source_objects.writeOnce(name, GenerationEnd{.decision = "closed", .extensions = {}});
        if (end.decision == "closed")
            return generation;
        /// The table was faster and has turned its recovery off. There can be a newer generation.
        callbacks.check_cancelled();
    }
    return {};
}

void SharedMergeTreeRestore::announce(const Reservation & reservation, const TableObject & source) const
{
    const auto & record = reservation.record;
    const auto source_objects = callbacks.get_recovery_objects(record.source);
    const auto objects = callbacks.get_recovery_objects(record.incarnation);

    /// First of all, so whoever cleans the source finds everything that the attempt writes.
    source_objects.write(getRecoveryAttemptName(record.incarnation), RecoveryAttempt{record.root_id, {}});

    auto predecessors = source_objects.tryRead<Predecessors>("predecessors").value_or(Predecessors{});
    predecessors.extensions.clear();
    predecessors.predecessors.push_back({.incarnation = record.source, .root_id = source.root_id, .shards = source.shards});
    objects.write("predecessors", predecessors);

    const TableObject own{record.incarnation, target.table_path, record.root, record.root_id, record.shards, time(nullptr), {}};
    const auto table = objects.writeOnce("table", own);
    if (table.incarnation != own.incarnation || table.table_path != own.table_path || table.root != own.root || table.root_id != own.root_id
        || table.shards != own.shards)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object `table` of the attempt {} describes another table", record.incarnation);
}

std::optional<FirstState> SharedMergeTreeRestore::fixState(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, const Reservation & reservation, const TableObject & source,
    UInt64 generation) const
{
    const auto & record = reservation.record;
    const auto objects = callbacks.get_recovery_objects(record.incarnation);
    const TableObject own{record.incarnation, target.table_path, record.root, record.root_id, record.shards, 0, {}};

    auto first = readFirstState(objects, own, first_generation, callbacks.check_cancelled);
    if (!first)
    {
        /// Everything that this worker writes belongs to its own epoch, so nobody can take the parts of two workers for the same.
        const auto created = time(nullptr);
        const auto epoch = table.registerRecoveryEpoch(keeper, reservation, created);
        if (!epoch)
            return {};

        auto lost = readRecoveryState(
            callbacks.get_recovery_objects(record.source), source, generation, ReadChain::UntilEnd, callbacks.check_cancelled);

        /// The state proves that the objects exist, but a cleaner that still works for this root can delete those of a dropped table to which
        /// the lost one has no reference any more. The requests that build the tree check this again, this only saves the work before.
        SetWithMemoryTracking<String> owners;
        for (const auto & part : lost.records)
            for (const auto & dep : part.deps)
                if (dep.incarnation != record.source)
                    owners.insert(dep.incarnation);
        const auto dropped = table.findDroppedTables(keeper, Strings(owners.begin(), owners.end()));
        SetWithMemoryTracking<String> uids;
        for (const auto & part : lost.records)
            for (const auto & dep : part.deps)
                if (std::ranges::contains(dropped, dep.incarnation))
                    uids.insert(dep.uid);
        const auto held = table.findReferences(keeper, Strings(uids.begin(), uids.end()), record.source);
        if (const auto missing = std::ranges::find_if(uids, [&](const auto & uid) { return !held.contains(uid); }); missing != uids.end())
            giveUp(keeper, reservation, ErrorCodes::TABLE_IS_READ_ONLY, fmt::format(
                "The table {} uses the objects {} of a table that was dropped under the root {}, but Keeper has no reference to them any more, "
                "so they can be gone", record.source, *missing, record.root));

        auto unconfirmed = callbacks.copy_uncertain_inserts(lost, record, *epoch);
        callbacks.check_cancelled();

        const RecoveryWriter writer{
            .epoch = *epoch, .author = table.newEpoch(keeper), .created = created, .replica = target.replica};
        const auto name = writeFirstState(objects, makeRecoveredState(std::move(lost), record, writer, std::move(unconfirmed)));
        callbacks.check_cancelled();
        objects.writeOnce(getGenerationStartName(first_generation), GenerationStart{.first = name.toString(), .extensions = {}});

        /// It can be the state of another worker.
        first = readFirstState(objects, own, first_generation, callbacks.check_cancelled);
        if (!first)
            return {};
    }

    /// Before the decision, so whoever follows the path finds the new table as soon as the old one has ended.
    callbacks.get_recovery_index(target.table_path).write(record.incarnation, RecoveryIndexEntry{target.table_path, {}});
    return first;
}

void SharedMergeTreeRestore::giveUp(zkutil::ZooKeeper & keeper, const Reservation & reservation, int code, const String & reason) const
{
    LOG_WARNING(log, "Giving up the attempt {} to recover the table at {}: {}", reservation.record.incarnation, target.table_path, reason);
    SharedMergeTreeKeeper::abandonRecovery(keeper, target.table_path, reservation);
    const auto left = SharedMergeTreeKeeper::readReservation(keeper, target.table_path, target.root);
    if (left && left->is_abandoned)
        SharedMergeTreeKeeper::finishAbandoning(keeper, target.table_path, *left, callbacks.check_cancelled);
    throw Exception(code, "{}", reason);
}

}
