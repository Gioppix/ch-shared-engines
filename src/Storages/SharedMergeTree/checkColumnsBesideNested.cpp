#include <Storages/SharedMergeTree/checkColumnsBesideNested.h>

#include <Core/Names.h>
#include <DataTypes/IDataType.h>
#include <Storages/AlterCommands.h>
#include <Storages/SharedMergeTree/checkAlterOfDerivedData.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/quoteString.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int DUPLICATE_COLUMN;
}

namespace SharedMergeTree
{

namespace
{

/// The columns that have the name of a `Nested` structure, each with a column of this structure, an array if there is one. The name of the
/// structure ends at the first point, as in `AlterConversions::isColumnDropped` and `Nested::splitName`.
MapWithMemoryTracking<String, const ColumnDescription *> getColumnsBesideNested(const ColumnsDescription & columns)
{
    MapWithMemoryTracking<String, const ColumnDescription *> result;
    for (const auto & column : columns)
    {
        const auto point = column.name.find('.');
        if (point == String::npos || !columns.has(column.name.substr(0, point)))
            continue;
        auto & member = result[column.name.substr(0, point)];
        if (!member || (isArray(column.type) && !isArray(member->type)))
            member = &column;
    }
    return result;
}

}

void checkColumnsBesideNested(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata)
{
    const auto & old_columns = old_metadata.getColumns();
    const auto & new_columns = new_metadata.getColumns();

    /// Some tables have such columns since their `CREATE` or from an earlier version. They can be altered, but it must not become worse.
    const auto old_names = getColumnsBesideNested(old_columns);
    for (const auto & [name, member] : getColumnsBesideNested(new_columns))
    {
        const auto old = old_names.find(name);
        if (old == old_names.end())
            throw Exception(ErrorCodes::DUPLICATE_COLUMN,
                "The table cannot have the column {} beside the column {}, because that one belongs to the Nested structure {} "
                "(setting `share_nested_offsets`). Use another name", backQuote(name), backQuote(member->name), backQuote(name));

        /// The arrays of a structure become one column `name` when a part is written, so no part could be written any more, and the mutation of
        /// this `ALTER` would fail for ever.
        if (isArray(member->type) && !isArray(old->second->type))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The column {} cannot be an array, because it would belong to the Nested structure {}, and the table has a column with this name. "
                "Rename the column {} first", backQuote(member->name), backQuote(name), backQuote(name));
    }

    /// The mutation of this `ALTER` has a `DROP COLUMN` for these. Readers, merges and the mutation itself take it for the whole structure.
    NameSet dropped;
    for (const auto & command : commands)
        if (!command.ignore && command.type == AlterCommand::DROP_COLUMN && old_columns.hasPhysical(command.column_name))
            dropped.insert(command.column_name);
    for (const auto & name : getColumnsLeftInParts(commands, old_metadata, new_metadata))
        dropped.insert(name);

    for (const auto & name : dropped)
    {
        if (!old_names.contains(name))
            continue;
        for (const auto & column : new_columns.getAllPhysical())
            if (column.name.starts_with(name + "."))
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "The values of the column {} cannot be removed, because the values of the column {} would be lost too: it belongs to the "
                    "Nested structure {} (setting `share_nested_offsets`). Rename the column {} first",
                    backQuote(name), backQuote(column.name), backQuote(name), backQuote(name));
    }
}

}

}
