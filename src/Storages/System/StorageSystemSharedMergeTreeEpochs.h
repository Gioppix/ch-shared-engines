#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

class Context;

/// `system.shared_merge_tree_epochs`: the replicas of all `SharedMergeTree` tables of this server, as Keeper shows them. The replicas
/// can be on other servers, or gone.
class StorageSystemSharedMergeTreeEpochs final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeEpochs"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const override;
    Block getFilterSampleBlock() const override;
};

}
