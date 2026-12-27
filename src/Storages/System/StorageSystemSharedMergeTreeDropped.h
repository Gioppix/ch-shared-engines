#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

class Context;

/// `system.shared_merge_tree_dropped`: the `SharedMergeTree` tables that all replicas have dropped and whose objects are not all deleted.
/// It reads the registry in Keeper, so it also works on a server without such a table.
class StorageSystemSharedMergeTreeDropped final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeDropped"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const override;
};

}
