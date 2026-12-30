#include <Storages/SharedMergeTree/releaseLostTables.h>

#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryRight.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

using namespace SharedMergeTree;

size_t releaseLostTables(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid,
    const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects)
{
    const auto & marker = table.getMarker();
    std::optional<Predecessors> record;
    if (table.hasRecovery())
        record = get_objects(marker.incarnation).tryRead<Predecessors>("predecessors");
    if (!record)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The table at {} was not recovered, so it has not replaced a lost table", table.tablePath());

    VectorWithMemoryTracking<RegistryEntry> others;
    for (const auto & predecessor : record->predecessors)
    {
        /// The last object that goes, so there is nothing left to do without it.
        if (!get_objects(predecessor.incarnation).tryRead<TableObject>("table"))
            continue;
        const auto right = findRecoveryRight(predecessor.incarnation, marker.root_id, get_objects);
        if (!right.obstacle.empty())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot release the lost table {}: {}", predecessor.incarnation, right.obstacle);
        if (right.last_incarnation != marker.incarnation)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot release the lost table {}: it goes on as {} and not as {}",
                predecessor.incarnation, right.last_incarnation.value_or("none"), marker.incarnation);
        auto & other = others.emplace_back(table.getRegistry());
        other.incarnation = predecessor.incarnation;
        other.root_id = predecessor.root_id;
        other.shards = predecessor.shards;
        other.foreign = 1;
        other.returnable = {};
        other.extensions.clear();
    }
    SharedMergeTreeDroppedTable::registerOthers(keeper, marker.root, {checkIdentity(table.markerPath(), marker_czxid)}, others);
    return others.size();
}

}
