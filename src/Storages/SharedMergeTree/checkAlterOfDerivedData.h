#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class AlterCommands;
struct StorageInMemoryMetadata;

namespace SharedMergeTree
{

/// Parts contain data that was calculated from their columns: projections, indexes, statistics, and the bounds of TTLs. Throws if some of it
/// could answer for a column that has other values after the `ALTER`. See section 7 of the design.
void checkAlterOfDerivedData(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata, const ContextPtr & context);

}

}
