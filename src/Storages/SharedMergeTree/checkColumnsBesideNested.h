#pragma once

namespace DB
{

class AlterCommands;
struct StorageInMemoryMetadata;

namespace SharedMergeTree
{

/// With `share_nested_offsets`, all columns `a.*` belong to the `Nested` structure `a`, also if the table has a column `a` beside them. Throws
/// if an `ALTER` would give a column the name of a structure, if no part could be written any more after it, if its mutation could take the values
/// of `a.*` along with the ones of `a`, or if it drops or clears a whole structure and would reach only a part of it. See section 7 of the design.
void checkColumnsBesideNested(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata);

}

}
