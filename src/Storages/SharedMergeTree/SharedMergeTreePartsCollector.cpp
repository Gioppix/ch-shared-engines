#include <Storages/SharedMergeTree/SharedMergeTreePartsCollector.h>

#include <Storages/MergeTree/Compaction/PartsCollectors/Common.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>


namespace DB
{

SharedMergeTreePartsCollector::SharedMergeTreePartsCollector(
    std::shared_ptr<const SharedMergeTreePartsUpdater::Snapshot> snapshot_, std::shared_ptr<const SharedMergeTreeMergePredicate> predicate_)
    : snapshot(std::move(snapshot_))
    , predicate(std::move(predicate_))
{
}

CollectedPartsRanges SharedMergeTreePartsCollector::grabAllPossibleRanges(
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const time_t & current_time,
    const std::optional<PartitionIdsHint> & partitions_hint,
    LogSeriesLimiter & series_log) const
{
    /// An unopened part splits the range. The predicate alone would also refuse to go over it, but only later.
    std::vector<MergeTreeDataPartsVector> ranges(1);
    MergeTreeDataPartsVector opened;
    for (const auto & state : snapshot->parts)
    {
        if (partitions_hint && !partitions_hint->contains(state.info.getPartitionId()))
            continue;
        if (!state.part)
        {
            ranges.emplace_back();
            continue;
        }
        opened.push_back(state.part);
        ranges.back().push_back(state.part);
    }

    auto statistics = calculateStatisticsForParts(opened, current_time);
    std::vector<MergeTreeDataPartsVector> usable;
    for (auto & range : ranges)
        for (auto & part_range : splitRangeByPredicate(
                 std::move(range), [this](const MergeTreeDataPartPtr & part) { return predicate->canUsePartInMerges(part->name, part->info); }, series_log))
            usable.push_back(std::move(part_range));
    return {constructPartsRanges(std::move(usable), metadata_snapshot, storage_policy, current_time), std::move(statistics)};
}

std::expected<PartsRange, PreformattedMessage> SharedMergeTreePartsCollector::grabAllPartsInsidePartition(
    const StorageMetadataPtr & metadata_snapshot,
    const StoragePolicyPtr & storage_policy,
    const time_t & current_time,
    const std::string & partition_id) const
{
    MergeTreeDataPartsVector parts;
    for (const auto & state : snapshot->parts)
    {
        if (state.info.getPartitionId() != partition_id)
            continue;
        if (!state.part)
            return std::unexpected(PreformattedMessage::create("Part {} is not opened yet", state.record->name));
        if (auto result = predicate->canUsePartInMerges(state.record->name, state.info); !result)
            return std::unexpected(std::move(result.error()));
        parts.push_back(state.part);
    }
    if (parts.empty())
        return PartsRange{};

    auto ranges = constructPartsRanges({std::move(parts)}, metadata_snapshot, storage_policy, current_time);
    chassert(ranges.size() == 1);
    return std::move(ranges.front());
}

}
