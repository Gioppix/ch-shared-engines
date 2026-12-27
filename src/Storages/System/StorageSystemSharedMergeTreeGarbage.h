#pragma once

#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{

/// `system.shared_merge_tree_garbage`: the parts that were removed from `SharedMergeTree` tables and whose objects are not deleted yet.
/// Not a `IStorageSystemOneBlock`, because the log can be long, and a query with a `LIMIT` has to stop early.
class StorageSystemSharedMergeTreeGarbage final : public StorageWithCommonVirtualColumns
{
public:
    explicit StorageSystemSharedMergeTreeGarbage(const StorageID & table_id_);

    std::string getName() const override { return "SystemSharedMergeTreeGarbage"; }
    bool isSystemStorage() const override { return true; }

    static ColumnsDescription getColumnsDescription();
    static VirtualColumnsDescription createVirtuals();

protected:
    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;
};

}
