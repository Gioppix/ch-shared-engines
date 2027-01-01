#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/MergeTree/InsertBlockInfo.h>

#include <memory>


namespace DB
{

class MutationCommands;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

}

namespace DB::SharedMergeTree
{

/// Gives rows with the structure of the metadata version `version` the structure `metadata`. They get the values that they would have if they had been in
/// the table before: `alters` are the commands of the mutations of all these `ALTER`s, in their order. `storage_context` is the one in which the
/// mutations are executed. New columns get the defaults of `metadata`, as in any other insert, in `query_context`.
/// Throws if a value cannot be converted, and also if the commands do not explain the new structure.
BlockWithPartition applyAlters(
    const BlockWithPartition & rows, Int32 version, const MutationCommands & alters, const StorageMetadataPtr & metadata, bool share_nested_offsets,
    const ContextPtr & storage_context, const ContextPtr & query_context);

}
