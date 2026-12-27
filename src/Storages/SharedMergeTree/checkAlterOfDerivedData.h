#pragma once

#include <Core/Names.h>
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

/// Columns that leave something in the parts, although `AlterCommands::getMutationCommands` has nothing for them, so they need a
/// `DROP COLUMN`: a stored column that becomes an `ALIAS` leaves its data, and an `ALIAS` that is dropped leaves its automatic index. The
/// next column with this name would get them.
Names getColumnsLeftInParts(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata);

}

}
