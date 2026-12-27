#pragma once

#include <Core/Block.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

struct SharedMergeTreeTable
{
    String database;
    String table;
    UUID uuid;
    /// A `StorageSharedMergeTree`.
    StoragePtr storage;
};

/// The columns of the conditions that `getSharedMergeTreeTables` understands: `database`, `table` and `uuid`.
Block getSharedMergeTreeTablesSampleBlock();

/// For the system tables that ask Keeper about each table: the `SharedMergeTree` tables that the user can see and the predicate selects.
VectorWithMemoryTracking<SharedMergeTreeTable> getSharedMergeTreeTables(const ContextPtr & context, const ActionsDAG::Node * predicate);

}
