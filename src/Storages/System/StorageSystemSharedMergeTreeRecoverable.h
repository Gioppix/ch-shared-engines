#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

class Context;

/// `system.shared_merge_tree_recoverable`: the `SharedMergeTree` tables that can be recovered from the object storages of this server, see
/// `RECOVERY.md`. It does not need Keeper, and only reads.
class StorageSystemSharedMergeTreeRecoverable final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemSharedMergeTreeRecoverable"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const override;
    Block getFilterSampleBlock() const override;
};

}
