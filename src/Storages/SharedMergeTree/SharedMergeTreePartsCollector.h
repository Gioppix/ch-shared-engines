#pragma once

#include <Storages/MergeTree/Compaction/PartsCollectors/IPartsCollector.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>

#include <functional>


namespace DB
{

/// Candidates for a merge from one state, which is the one that the predicate has seen, and not from the parts at a later moment.
/// A part that is not opened yet is no candidate, and no range goes over it. The same is true for a part that cannot be used.
class SharedMergeTreePartsCollector final : public IPartsCollector
{
public:
    using CanUsePart = std::function<std::expected<void, PreformattedMessage>(const String & name, const MergeTreePartInfo & info)>;

    SharedMergeTreePartsCollector(std::shared_ptr<const SharedMergeTreePartsUpdater::Snapshot> snapshot_, CanUsePart can_use_part_);

    CollectedPartsRanges grabAllPossibleRanges(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::optional<PartitionIdsHint> & partitions_hint,
        LogSeriesLimiter & series_log) const override;

    std::expected<PartsRange, PreformattedMessage> grabAllPartsInsidePartition(
        const StorageMetadataPtr & metadata_snapshot,
        const StoragePolicyPtr & storage_policy,
        const time_t & current_time,
        const std::string & partition_id) const override;

private:
    const std::shared_ptr<const SharedMergeTreePartsUpdater::Snapshot> snapshot;
    const CanUsePart can_use_part;
};

}
