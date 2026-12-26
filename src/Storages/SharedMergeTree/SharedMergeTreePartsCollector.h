#pragma once

#include <Storages/MergeTree/Compaction/PartsCollectors/IPartsCollector.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergePredicate.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartsUpdater.h>


namespace DB
{

/// Candidates for a merge from the same state that the predicate has seen, and not from the parts at a later moment.
/// A part that is not opened yet is no candidate, and no range goes over it.
class SharedMergeTreePartsCollector final : public IPartsCollector
{
public:
    SharedMergeTreePartsCollector(
        std::shared_ptr<const SharedMergeTreePartsUpdater::Snapshot> snapshot_, std::shared_ptr<const SharedMergeTreeMergePredicate> predicate_);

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
    const std::shared_ptr<const SharedMergeTreeMergePredicate> predicate;
};

}
