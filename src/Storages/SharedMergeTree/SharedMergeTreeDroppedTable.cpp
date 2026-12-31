#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>

#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int METADATA_MISMATCH;
}

using namespace SharedMergeTree;
using Coordination::Error;
using Coordination::Requests;
using Coordination::Responses;

namespace
{

constexpr size_t nodes_in_one_read = 100;

void checkRead(Error error, const String & path)
{
    if (error != Error::ZOK)
        throw Coordination::Exception::fromPath(error, path);
}

}

SharedMergeTreeDroppedTable::SharedMergeTreeDroppedTable(
    const String & root_, const String & root_id_, const String & incarnation, const RegistryEntry & registry_, const Coordination::Stat & node)
    : root(root_), root_id(root_id_), registry(registry_), czxid(node.czxid), ctime(node.ctime)
{
    if (registry.incarnation != incarnation)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "The node {} describes the incarnation {}", path(), registry.incarnation);
    if (!registry.foreign && registry.root_id != root_id)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "The dropped table {} belongs to another root than {}", incarnation, root);
}

String SharedMergeTreeDroppedTable::listPath(const String & root)
{
    return root + "/dropped_tables";
}

Strings SharedMergeTreeDroppedTable::list(zkutil::ZooKeeper & keeper, const String & root)
{
    return keeper.getChildren(listPath(root));
}

String SharedMergeTreeDroppedTable::path() const
{
    return listPath(root) + "/" + registry.incarnation;
}

Coordination::RequestPtr SharedMergeTreeDroppedTable::checkNode() const
{
    return checkIdentity(path(), czxid);
}

bool SharedMergeTreeDroppedTable::isRecordLeft(zkutil::ZooKeeper & keeper) const
{
    keeper.sync(registry.table_path);
    return keeper.exists(registry.table_path + "/dropping-" + registry.incarnation);
}

void SharedMergeTreeDroppedTable::finishDrop(zkutil::ZooKeeper & keeper, const std::function<void()> & check_cancelled) const
{
    /// It proves again what it finds, and stops if the path belongs to another table by now.
    /// With recovery, the caller has seen that the object storage has the whole log and that nobody else needs the records.
    SharedMergeTreeKeeper({registry.incarnation, root, registry.root_id, registry.shards, {}, {}}, registry, /*has_recovery_=*/ false)
        .finishDrop(keeper, check_cancelled);
}

void SharedMergeTreeDroppedTable::removeEmptyParents(zkutil::ZooKeeper & keeper, const String & table_path, const String & owned)
{
    if (owned.empty() || !table_path.starts_with(owned + "/"))
        return;
    for (String path = table_path; path.size() > owned.size();)
    {
        path.resize(path.rfind('/'));
        String data;
        Coordination::Stat stat;
        /// An earlier try can have ended here.
        if (!keeper.tryGet(path, data, &stat))
            continue;
        if (!data.empty())
            return;
        /// A `CREATE` checks the parents of its path in its request, so it is refused and reads them again.
        const Requests ops{checkIdentity(path, stat.czxid), zkutil::makeRemoveRequest(path, stat.version)};
        Responses responses;
        const auto code = keeper.tryMulti(ops, responses);
        if (code == Error::ZNOTEMPTY || code == Error::ZNONODE || code == Error::ZBADVERSION)
            return;
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
}

std::optional<SharedMergeTreeKeeper::Lease> SharedMergeTreeDroppedTable::takeLease(zkutil::ZooKeeper & keeper, const String & holder) const
{
    const auto data = serializeRecord(Cleaner{holder, {}});
    Responses responses;
    const Requests ops{checkNode(), zkutil::makeCreateRequest(leasePath(), data, zkutil::CreateMode::Ephemeral)};
    const auto code = tryWrite(keeper, ops, responses);
    if (code != Error::ZOK && code != Error::ZNODEEXISTS)
        zkutil::KeeperMultiException::check(code, ops, responses);

    String found;
    Coordination::Stat stat;
    if (!keeper.tryGet(leasePath(), found, &stat))
        return {};
    return Lease{stat.czxid, stat.ctime, found == data && stat.ephemeralOwner == keeper.getClientID()};
}

std::optional<SharedMergeTreeKeeper::Lease> SharedMergeTreeDroppedTable::renewLease(
    zkutil::ZooKeeper & keeper, const String & holder, const Lease & lease) const
{
    const Requests ops{
        checkNode(), checkIdentity(leasePath(), lease.czxid), zkutil::makeRemoveRequest(leasePath(), -1),
        zkutil::makeCreateRequest(leasePath(), serializeRecord(Cleaner{holder, {}}), zkutil::CreateMode::Ephemeral)};
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if ((code == Error::ZNONODE || code == Error::ZBADVERSION) && zkutil::getFailedOpIndex(code, responses) == 1)
        return {};
    zkutil::KeeperMultiException::check(code, ops, responses);
    return takeLease(keeper, holder);
}

void SharedMergeTreeDroppedTable::removeLease(zkutil::ZooKeeper & keeper, const Lease & lease) const
{
    const Requests ops{checkIdentity(leasePath(), lease.czxid), zkutil::makeRemoveRequest(leasePath(), -1)};
    Responses responses;
    const auto code = keeper.tryMulti(ops, responses);
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
}

void SharedMergeTreeDroppedTable::checkIsDropped(zkutil::ZooKeeper & keeper) const
{
    const auto session_id = keeper.getClientID();
    keeper.sync(root);
    const Strings paths{
        path(), root + "/id", root + "/tables/" + registry.incarnation, registry.table_path + "/dropping-" + registry.incarnation,
        registry.table_path + "/table-" + registry.incarnation};
    /// One request, so all of it is from one moment.
    auto reads = keeper.tryGet(paths);
    checkRead(reads[0].error, paths[0]);
    checkRead(reads[1].error, paths[1]);
    if (reads[0].stat.czxid != czxid)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "The node {} was replaced", paths[0]);
    if (parseRecord<RootID>(reads[1].data).root_id != root_id)
        throw Exception(ErrorCodes::METADATA_MISMATCH, "The root {} was replaced while the dropped table {} was cleaned", root, registry.incarnation);
    for (size_t i = 2; i < paths.size(); ++i)
    {
        if (reads[i].error == Error::ZOK)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The table {} is registered as dropped, but {} exists", registry.incarnation, paths[i]);
        if (reads[i].error != Error::ZNONODE)
            checkRead(reads[i].error, paths[i]);
    }
    if (keeper.getClientID() != session_id)
        throw Coordination::Exception(Error::ZSESSIONEXPIRED, "The dropped table {} was checked in several sessions", registry.incarnation);
}

void SharedMergeTreeDroppedTable::registerOthers(zkutil::ZooKeeper & keeper, const VectorWithMemoryTracking<RegistryEntry> & others) const
{
    registerOthers(keeper, root, {checkNode()}, others);
}

void SharedMergeTreeDroppedTable::registerOthers(
    zkutil::ZooKeeper & keeper, const String & root, const Requests & proof, const VectorWithMemoryTracking<RegistryEntry> & others)
{
    for (const auto & other : others)
    {
        Requests ops = proof;
        ops.push_back(zkutil::makeCheckRequest(root + "/tables/" + other.incarnation, -1, /*not_exists=*/ true));
        ops.push_back(zkutil::makeCreateRequest(listPath(root) + "/" + other.incarnation, serializeRecord(other), zkutil::CreateMode::Persistent));
        Responses responses;
        const auto code = tryWrite(keeper, ops, responses);
        /// Somebody else was faster, or the reply of the first attempt was lost.
        if (code == Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == ops.size() - 1)
            continue;
        /// It was never dropped here. Either it is still used, or somebody has removed its nodes by hand.
        if (code == Error::ZNODEEXISTS && zkutil::getFailedOpIndex(code, responses) == ops.size() - 2)
            throw Exception(ErrorCodes::METADATA_MISMATCH,
                "The table {} is still registered in Keeper as {}, so its data stays", other.incarnation, ops[ops.size() - 2]->getPath());
        zkutil::KeeperMultiException::check(code, ops, responses);
    }
}

void SharedMergeTreeDroppedTable::checkIsKnown(zkutil::ZooKeeper & keeper, const std::optional<String> & last_incarnation) const
{
    if (!last_incarnation || *last_incarnation == registry.incarnation)
        return;
    /// In this order: `DROP TABLE` moves it from the first one to the second one.
    for (const auto & node : {root + "/tables/" + *last_incarnation, listPath(root) + "/" + *last_incarnation})
        if (keeper.exists(node))
            return;
    throw Exception(ErrorCodes::METADATA_MISMATCH,
        "The table {} goes on as {}, but Keeper does not know that one, so the data stays. Keeper has probably started with an older copy of its data",
        registry.incarnation, *last_incarnation);
}

SharedMergeTreeKeeper::UIDs SharedMergeTreeDroppedTable::findUnused(
    zkutil::ZooKeeper & keeper, const UIDs & uids, const HasGivenUp & has_given_up, const std::optional<String> & last_incarnation) const
{
    const auto session_id = keeper.getClientID();
    checkIsDropped(keeper);
    checkIsKnown(keeper, last_incarnation);

    UIDs result;
    const Strings all(uids.begin(), uids.end());
    for (size_t start = 0; start < all.size(); start += nodes_in_one_read)
    {
        const size_t count = std::min(nodes_in_one_read, all.size() - start);
        Strings owners;
        for (size_t i = start; i < start + count; ++i)
            owners.push_back(referencesPath(all[i]));
        auto referrers = keeper.tryGetChildren(owners);

        Strings references;
        for (size_t i = 0; i < count; ++i)
        {
            if (referrers[i].error == Error::ZNONODE)
                continue;
            checkRead(referrers[i].error, owners[i]);
            for (const auto & name : referrers[i].names)
                references.push_back(owners[i] + "/" + name);
        }
        /// A reference counts as the own one only if it says so itself. One that cannot be read stays, and so does the uid. If one has
        /// disappeared since the list was read, its table can have handed the uid on to another one before, so the next round decides.
        UnorderedSetWithMemoryTracking<String> used;
        struct Held
        {
            String path;
            Int64 czxid;
        };
        VectorWithMemoryTracking<Held> released;
        MapWithMemoryTracking<String, VectorWithMemoryTracking<Held>> by_others;
        zkutil::ZooKeeper::MultiTryGetResponse contents;
        for (size_t i = 0; i < references.size(); ++i)
        {
            /// A part can be shared with many others.
            const size_t in_batch = i % nodes_in_one_read;
            if (in_batch == 0)
                contents = keeper.tryGet(references.begin() + i, references.begin() + std::min(i + nodes_in_one_read, references.size()));
            const auto owner = references[i].substr(0, references[i].rfind('/'));
            if (contents[in_batch].error == Error::ZNONODE)
            {
                used.insert(owner);
                continue;
            }
            checkRead(contents[in_batch].error, references[i]);
            Held reference{references[i], contents[in_batch].stat.czxid};
            try
            {
                const auto holder = parseRecord<Reference>(contents[in_batch].data).incarnation;
                if (holder == registry.incarnation)
                    released.push_back(std::move(reference));
                else
                    by_others[holder].push_back(std::move(reference));
            }
            catch (const Exception & e)
            {
                if (!isDamagedRecord(e))
                    throw;
                used.insert(owner);
            }
        }

        /// After the references. A table that has given them up never takes them back, so the answer is still right when they are removed.
        Strings holders;
        for (const auto & [holder, _] : by_others)
        {
            holders.push_back(root + "/tables/" + holder);
            holders.push_back(listPath(root) + "/" + holder);
        }
        auto registrations = keeper.tryGet(holders);
        for (size_t i = 0; auto & [holder, references_of_holder] : by_others)
        {
            const auto is_there = [&](size_t index)
            {
                if (registrations[index].error != Error::ZNONODE)
                    checkRead(registrations[index].error, holders[index]);
                return registrations[index].error == Error::ZOK;
            };
            const bool is_table = is_there(i);
            const bool is_registered = is_there(i + 1);
            i += 2;
            if (!is_table && has_given_up(holder, is_registered))
                std::ranges::move(references_of_holder, std::back_inserter(released));
            else
                for (const auto & reference : references_of_holder)
                    used.insert(reference.path.substr(0, reference.path.rfind('/')));
        }

        for (size_t i = 0; i < released.size(); i += zkutil::MULTI_BATCH_SIZE)
        {
            Requests ops{checkNode()};
            for (size_t j = i; j < std::min(i + zkutil::MULTI_BATCH_SIZE, released.size()); ++j)
            {
                ops.push_back(checkIdentity(released[j].path, released[j].czxid));
                ops.push_back(zkutil::makeRemoveRequest(released[j].path, -1));
            }
            Responses responses;
            /// If another server has released one of them meanwhile, the next round goes on.
            zkutil::KeeperMultiException::check(keeper.tryMulti(ops, responses), ops, responses);
        }
        for (size_t i = 0; i < count; ++i)
        {
            if (used.contains(owners[i]))
                continue;
            if (referrers[i].error == Error::ZOK)
            {
                const auto code = keeper.tryRemove(owners[i]);
                if (code != Error::ZNONODE)
                    checkRead(code, owners[i]);
            }
            result.insert(all[start + i]);
        }
    }
    if (keeper.getClientID() != session_id)
        throw Coordination::Exception(Error::ZSESSIONEXPIRED, "The references to the dropped table {} were read in several sessions", registry.incarnation);
    return result;
}

bool SharedMergeTreeDroppedTable::remove(zkutil::ZooKeeper & keeper, const Lease & lease) const
{
    checkIsDropped(keeper);
    const Requests ops{
        checkNode(), checkIdentity(leasePath(), lease.czxid), zkutil::makeRemoveRequest(leasePath(), -1), zkutil::makeRemoveRequest(path(), -1)};
    Responses responses;
    const auto code = keeper.tryMulti(ops, responses);
    if ((code == Error::ZNONODE || code == Error::ZBADVERSION) && zkutil::getFailedOpIndex(code, responses) <= 1)
        return false;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return true;
}

}
