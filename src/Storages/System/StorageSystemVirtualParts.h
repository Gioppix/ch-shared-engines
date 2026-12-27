#pragma once

#include <Storages/System/IStorageSystemOneBlock.h>


namespace DB
{

class Context;

/// `system.virtual_parts`: the parts of `SharedMergeTree` tables, also the ones that this server has not opened yet, and the ones that
/// running merges and mutations of any replica will add.
class StorageSystemVirtualParts final : public IStorageSystemOneBlock
{
public:
    std::string getName() const override { return "SystemVirtualParts"; }

    static ColumnsDescription getColumnsDescription();

protected:
    using IStorageSystemOneBlock::IStorageSystemOneBlock;
    void fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const override;
    Block getFilterSampleBlock() const override;
};

}
