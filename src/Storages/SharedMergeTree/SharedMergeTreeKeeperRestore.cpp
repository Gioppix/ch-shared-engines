#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int METADATA_MISMATCH;
}

using namespace SharedMergeTree;
using zkutil::joinZooKeeperPath;
using zkutil::makeCheckRequest;
using zkutil::makeCreateRequest;
using zkutil::makeRemoveRequest;
using zkutil::makeSetRequest;
using Coordination::Error;
using Coordination::Requests;
using Coordination::Responses;

namespace
{

constexpr size_t max_bytes_in_multi = 512 * 1024;

/// The first request of every multi here checks the reservation.
bool hasNoReservation(Error code, const Responses & responses)
{
    return (code == Error::ZNONODE || code == Error::ZBADVERSION) && zkutil::getFailedOpIndex(code, responses) == 0;
}

/// Nobody else can create a node here, so another content means that this attempt has two different states.
void checkContent(const String & path, const String & found, const String & expected)
{
    if (found != expected)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The node {} is not from the state in the object storage with which this recovery goes on", path);
}

void checkRead(const auto & read, const String & path)
{
    if (read.error != Error::ZOK && read.error != Error::ZNONODE)
        throw Coordination::Exception::fromPath(read.error, path);
}

}

std::optional<SharedMergeTreeKeeper::Reservation>
SharedMergeTreeKeeper::readReservation(zkutil::ZooKeeper & keeper, const String & table_path, const String & root)
{
    checkFeatures(keeper);
    checkPathComponents(table_path);
    checkPathComponents(root);
    keeper.sync(table_path);
    while (true)
    {
        Strings children;
        const auto code = keeper.tryGetChildren(table_path, children);
        if (code == Error::ZNONODE)
            return {};
        if (code != Error::ZOK)
            throw Coordination::Exception::fromPath(code, table_path);

        String name;
        for (const auto & child : children)
        {
            if (!child.starts_with("recovering-") && !child.starts_with("abandoning-"))
                continue;
            if (!name.empty())
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Several SharedMergeTree reservations at {}", table_path);
            name = child;
        }
        if (name.empty())
            return {};

        const Strings paths{joinZooKeeperPath(table_path, name), table_path + "/format", root + "/id"};
        auto reads = keeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
            checkRead(reads[i], paths[i]);
        /// The attempt has ended since the listing.
        if (reads[0].error == Error::ZNONODE)
            continue;
        for (size_t i = 1; i < paths.size(); ++i)
            if (reads[i].error == Error::ZNONODE)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", paths[i]);

        Reservation result;
        result.record = parseRecord<Recovering>(reads[0].data);
        if (result.record.incarnation != name.substr(name.find('-') + 1) || result.record.root != root
            || result.record.root_id != parseRecord<RootID>(reads[2].data).root_id)
            throw Exception(ErrorCodes::METADATA_MISMATCH, "The node {} was not made by a recovery in the root {}", paths[0], root);
        result.data = std::move(reads[0].data);
        result.czxid = reads[0].stat.czxid;
        result.format_version = reads[1].stat.version;
        result.is_abandoned = name.starts_with("abandoning-");
        return result;
    }
}

void SharedMergeTreeKeeper::reserveRecovery(zkutil::ZooKeeper & keeper, const String & source, Creation & creation) const
{
    if (!has_recovery)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The recovered table {} has to have the feature recovery", tablePath());
    const auto data = serializeRecord(Recovering{source, marker.incarnation, marker.root, marker.root_id, marker.shards, {}});
    Format format;
    format.features.emplace_back(Format::recovery);

    auto ops = preparePath(keeper, creation);
    persistent(ops, recoveringPath(), data);
    persistent(ops, tablePath() + "/format", serializeRecord(format));
    /// The workers register their epochs before there is a state to build the tree from.
    persistent(ops, tablePath() + "/closed_epochs", serializeRecord(ClosedEpochs{}));
    creation.state = Creation::State::Sent;
    sendCreation(keeper, ops, creation);
}

void SharedMergeTreeKeeper::disarmReservation(zkutil::ZooKeeper & keeper, Creation & creation)
{
    if (creation.state == Creation::State::Reserved)
        creation.cancel(keeper);
    if (creation.state != Creation::State::Sent)
        return;

    /// Without its fence, a multi that is still on its way is refused.
    const auto code = keeper.tryRemove(creation.fence);
    if (code != Error::ZOK && code != Error::ZNONODE)
        throw Coordination::Exception::fromPath(code, creation.fence);
    creation.state = Creation::State::Absent;
}

std::optional<String> SharedMergeTreeKeeper::registerRecoveryEpoch(
    zkutil::ZooKeeper & keeper, const Reservation & reservation, Int64 created) const
{
    const auto data = serializeRecord(ClosedEpoch{created, {}});
    while (true)
    {
        auto epoch = newEpoch(keeper);
        Requests ops{checkIdentity(recoveringPath(), reservation.czxid)};
        persistent(ops, joinZooKeeperPath(tablePath(), "closed_epochs", epoch), data);
        Responses responses;
        const auto code = tryWrite(keeper, ops, responses);
        if (code == Error::ZOK)
            return epoch;
        if (hasNoReservation(code, responses))
            return {};
        /// Never go on with an epoch that is there already: another worker can have written objects under it.
        if (code != Error::ZNODEEXISTS)
            zkutil::KeeperMultiException::check(code, ops, responses);
    }
}

Strings SharedMergeTreeKeeper::findDroppedTables(zkutil::ZooKeeper & keeper, const Strings & incarnations) const
{
    Strings paths;
    for (const auto & incarnation : incarnations)
        paths.push_back(joinZooKeeperPath(marker.root, "dropped_tables", incarnation));
    keeper.sync(marker.root);
    auto reads = keeper.tryGet(paths);
    Strings result;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        checkRead(reads[i], paths[i]);
        if (reads[i].error == Error::ZOK)
            result.push_back(incarnations[i]);
    }
    return result;
}

MapWithMemoryTracking<String, SharedMergeTreeKeeper::HeldReference> SharedMergeTreeKeeper::findReferences(
    zkutil::ZooKeeper & keeper, const Strings & owners, const String & holder) const
{
    MapWithMemoryTracking<String, HeldReference> result;
    for (size_t start = 0; start < owners.size(); start += zkutil::MULTI_BATCH_SIZE)
    {
        const size_t count = std::min(zkutil::MULTI_BATCH_SIZE, owners.size() - start);
        Strings paths;
        for (size_t i = start; i < start + count; ++i)
            paths.push_back(referencesPath(owners[i]));
        auto children = keeper.tryGetChildren(paths);

        Strings references;
        for (size_t i = 0; i < count; ++i)
        {
            checkRead(children[i], paths[i]);
            for (const auto & uid : children[i].names)
                references.push_back(referencePath(owners[start + i], uid));
        }
        zkutil::ZooKeeper::MultiTryGetResponse reads;
        for (size_t i = 0; i < references.size(); ++i)
        {
            /// A part can be shared with many others.
            const size_t in_batch = i % zkutil::MULTI_BATCH_SIZE;
            if (in_batch == 0)
                reads = keeper.tryGet(references.begin() + i, references.begin() + std::min(i + zkutil::MULTI_BATCH_SIZE, references.size()));
            const auto & read = reads[in_batch];
            checkRead(read, references[i]);
            if (read.error == Error::ZOK && parseRecord<Reference>(read.data).incarnation == holder)
            {
                const auto owner_path = references[i].substr(0, references[i].rfind('/'));
                result.emplace(owner_path.substr(owner_path.rfind('/') + 1), HeldReference{references[i], read.stat.czxid});
            }
        }
    }
    return result;
}

SharedMergeTreeKeeper::BuildResult SharedMergeTreeKeeper::buildRecoveredTree(
    zkutil::ZooKeeper & keeper, const Reservation & reservation, const RecoveredTree & tree, const std::function<void()> & check_cancelled) const
{
    if (reservation.is_abandoned || reservation.record.incarnation != marker.incarnation)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong reservation for the table {}", tablePath());

    auto check = [&]
    {
        if (check_cancelled)
            check_cancelled();
    };

    /// `ops` begins with the check of the reservation. Empty if another worker was faster, then the same nodes have to be read again.
    auto write = [&](const Requests & ops, Responses & responses) -> std::optional<BuildResult>
    {
        const auto code = tryWrite(keeper, ops, responses);
        if (code == Error::ZOK)
            return BuildResult::Complete;
        if (hasNoReservation(code, responses))
            return BuildResult::NoReservation;
        /// Only the references of the lost table are checked by their identity.
        if (code == Error::ZNONODE)
            return BuildResult::OwnerDropped;
        if (code != Error::ZNODEEXISTS && code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
        const auto * failed = dynamic_cast<const Coordination::CheckRequest *>(ops.at(zkutil::getFailedOpIndex(code, responses)).get());
        if (failed && failed->not_exists)
            return BuildResult::OwnerDropped;
        /// This server of Keeper can be behind.
        keeper.sync(tablePath());
        return {};
    };

    /// Without the reservation, these nodes belong to a table that is in use, or to nobody. So everything is read together with it, and it
    /// is the first path. False if it has gone.
    auto is_reserved = [&](const auto & read)
    {
        checkRead(read, recoveringPath());
        return read.error == Error::ZOK && read.stat.czxid == reservation.czxid;
    };

    SetWithMemoryTracking<String> all_owners;
    for (const auto & node : tree.nodes)
        for (const auto & reference : node.references)
            if (reference.incarnation != reservation.record.source)
                all_owners.insert(reference.incarnation);
    const auto dropped_tables = findDroppedTables(keeper, Strings(all_owners.begin(), all_owners.end()));

    for (size_t start = 0; start < tree.nodes.size();)
    {
        check();
        Strings paths{recoveringPath()};
        size_t end = start;
        size_t bytes = 0;
        while (end < tree.nodes.size()
            && (tree.nodes[end].is_with_previous || (paths.size() < zkutil::MULTI_BATCH_SIZE && bytes < max_bytes_in_multi)))
        {
            const auto & node = tree.nodes[end++];
            paths.push_back(joinZooKeeperPath(tablePath(), node.path));
            bytes += node.data.size();
            for (const auto & reference : node.references)
            {
                paths.push_back(referencePath(reference.owner, reference.uid));
                bytes += reference.data.size();
            }
        }

        /// One request, so a node and its references are from the same moment.
        auto reads = keeper.tryGet(paths);
        if (!is_reserved(reads[0]))
            return BuildResult::NoReservation;
        Requests ops{checkIdentity(recoveringPath(), reservation.czxid)};
        SetWithMemoryTracking<std::string_view> owners;
        Strings owners_of_dropped_tables;
        for (size_t i = start; i < end; ++i)
            for (const auto & reference : tree.nodes[i].references)
                if (std::ranges::contains(dropped_tables, reference.incarnation))
                    owners_of_dropped_tables.push_back(reference.owner);
        const auto held = findReferences(keeper, owners_of_dropped_tables, reservation.record.source);
        size_t next = 1;
        for (size_t i = start; i < end; ++i)
        {
            const auto & node = tree.nodes[i];
            const auto & path = paths[next];
            const auto & read = reads[next++];
            checkRead(read, path);
            const bool exists = read.error == Error::ZOK;
            if (exists)
                checkContent(path, read.data, node.data);
            else
                persistent(ops, path, node.data);

            for (const auto & reference : node.references)
            {
                const auto & reference_path = paths[next];
                const auto & found = reads[next++];
                checkRead(found, reference_path);
                if ((found.error == Error::ZOK) != exists)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Only one of the nodes {} and {} exists", path, reference_path);
                if (exists)
                {
                    checkContent(reference_path, found.data, reference.data);
                    continue;
                }
                ops.emplace_back(makeCreateRequest(
                    referencesPath(reference.owner), "", zkutil::CreateMode::Persistent, /*ignore_if_exists=*/ true));
                persistent(ops, reference_path, reference.data);
                /// The state is all that proves that these objects exist. A table that was dropped or released under this root can lose them at
                /// any moment, except for those that the lost table still has a reference to. The lost table itself cannot, because nobody
                /// deletes its objects before the decision.
                if (std::ranges::contains(dropped_tables, reference.incarnation))
                {
                    const auto it = held.find(reference.owner);
                    if (it == held.end())
                        return BuildResult::OwnerDropped;
                    if (owners.insert(reference.owner).second)
                        ops.emplace_back(checkIdentity(it->second.path, it->second.czxid));
                }
                else if (reference.incarnation != reservation.record.source && owners.insert(reference.incarnation).second)
                    ops.emplace_back(makeCheckRequest(
                        joinZooKeeperPath(marker.root, "dropped_tables", reference.incarnation), -1, /*not_exists=*/ true));
            }
        }
        if (ops.size() > 1)
        {
            Responses responses;
            const auto result = write(ops, responses);
            if (!result)
                continue;
            if (*result != BuildResult::Complete)
                return *result;
        }
        start = end;
    }

    /// The version of this node is the version of the metadata, and only writing raises it.
    while (true)
    {
        check();
        const Strings paths{recoveringPath(), metadataPath()};
        auto reads = keeper.tryGet(paths);
        if (!is_reserved(reads[0]))
            return BuildResult::NoReservation;
        if (reads[1].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[1].error, paths[1]);
        checkContent(metadataPath(), reads[1].data, tree.nodes.front().data);
        const auto current = reads[1].stat.version;
        if (current == tree.metadata_version)
            break;
        if (current > tree.metadata_version)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The node {} has the version {}, which is above {}",
                metadataPath(), current, tree.metadata_version);
        Requests ops{checkIdentity(recoveringPath(), reservation.czxid)};
        size_t bytes = 0;
        for (Int32 version = current; version < tree.metadata_version && ops.size() <= zkutil::MULTI_BATCH_SIZE && bytes < max_bytes_in_multi; ++version)
        {
            ops.emplace_back(makeSetRequest(metadataPath(), tree.nodes.front().data, version));
            bytes += tree.nodes.front().data.size();
        }
        Responses responses;
        if (const auto result = write(ops, responses); result && *result != BuildResult::Complete)
            return *result;
    }

    for (const auto & epoch : tree.epochs)
    {
        const auto path = joinZooKeeperPath(tablePath(), "closed_epochs", epoch);
        while (!keeper.exists(path))
        {
            Requests ops{checkIdentity(recoveringPath(), reservation.czxid)};
            persistent(ops, path, tree.content_of_epochs);
            Responses responses;
            if (const auto result = write(ops, responses); result && *result != BuildResult::Complete)
                return *result;
        }
    }

    /// The last one, so its existence proves that some worker has seen the whole tree.
    while (true)
    {
        check();
        const Strings paths{recoveringPath(), logPath(), logPath(0)};
        auto reads = keeper.tryGet(paths);
        if (!is_reserved(reads[0]))
            return BuildResult::NoReservation;
        for (size_t i = 1; i < paths.size(); ++i)
            checkRead(reads[i], paths[i]);
        if (reads[1].error == Error::ZOK)
        {
            if (reads[2].error == Error::ZNONODE)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", paths[2]);
            checkContent(paths[2], reads[2].data, tree.first_entry);
            return BuildResult::Complete;
        }
        Requests ops{checkIdentity(recoveringPath(), reservation.czxid)};
        persistent(ops, logPath());
        ops.emplace_back(makeCreateRequest(logPath() + "/log-", tree.first_entry, zkutil::CreateMode::PersistentSequential));
        Responses responses;
        if (const auto result = write(ops, responses); result && *result != BuildResult::Complete)
            return *result;
    }
}

bool SharedMergeTreeKeeper::publishRecoveredTable(zkutil::ZooKeeper & keeper, const Reservation & reservation, const RecoveredTree & tree) const
{
    if (reservation.is_abandoned || reservation.record.incarnation != marker.incarnation)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong reservation for the table {}", tablePath());

    Requests ops{
        checkIdentity(recoveringPath(), reservation.czxid),
        /// See `buildRecoveredTree`.
        makeCheckRequest(logPath(0), 0),
        makeRemoveRequest(recoveringPath(), -1),
        /// Nobody can open the table before it has all its features.
        makeSetRequest(tablePath() + "/format", tree.format, reservation.format_version)};
    persistent(ops, markerPath(), serializeRecord(marker));
    persistent(ops, joinZooKeeperPath(marker.root, "tables", marker.incarnation), serializeRecord(registry));
    /// If Keeper has lost only the nodes of the table, its root still says that the table is there.
    if (const auto lost = joinZooKeeperPath(marker.root, "tables", reservation.record.source); keeper.exists(lost))
        ops.push_back(makeRemoveRequest(lost, -1));
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (hasNoReservation(code, responses))
        return false;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return true;
}

bool SharedMergeTreeKeeper::abandonRecovery(zkutil::ZooKeeper & keeper, const String & table_path, const Reservation & reservation)
{
    if (reservation.is_abandoned)
        return true;
    const auto path = joinZooKeeperPath(table_path, "recovering-" + reservation.record.incarnation);
    Requests ops{checkIdentity(path, reservation.czxid), makeRemoveRequest(path, -1)};
    persistent(ops, joinZooKeeperPath(table_path, "abandoning-" + reservation.record.incarnation), reservation.data);
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (hasNoReservation(code, responses))
        return false;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return true;
}

void SharedMergeTreeKeeper::finishAbandoning(
    zkutil::ZooKeeper & keeper, const String & table_path, const Reservation & reservation, const std::function<void()> & check_cancelled)
{
    if (!reservation.is_abandoned)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The recovery at {} was not given up", table_path);
    removeTree(
        keeper, table_path, reservation.record.root, reservation.record.incarnation, "abandoning-" + reservation.record.incarnation,
        reservation.czxid, reservation.format_version, /*only_references_to=*/ {}, check_cancelled);
}

}
