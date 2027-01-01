#include <Storages/SharedMergeTree/checkColumnsBesideNested.h>

#include <Core/Names.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Storages/AlterCommands.h>
#include <Storages/SharedMergeTree/checkAlterOfDerivedData.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

#include <optional>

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

/// The columns `a` beside an array `a.b`.
NameSet getColumnsBesideArrays(const ColumnsDescription & columns)
{
    NameSet result;
    for (const auto & column : columns)
        if (const auto structure = Nested::extractTableName(column.name);
            isArray(column.type) && structure != column.name && columns.has(structure))
            result.insert(structure);
    return result;
}

/// A stored column `name.*`.
std::optional<String> findStoredMember(const ColumnsDescription & columns, const String & name)
{
    for (const auto & column : columns)
        if (column.name.starts_with(name + ".") && columns.hasPhysical(column.name))
            return column.name;
    return {};
}

}

void checkColumnsBesideNested(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata)
{
    const auto & old_columns = old_metadata.getColumns();
    const auto & new_columns = new_metadata.getColumns();

    const auto old_beside_arrays = getColumnsBesideArrays(old_columns);
    for (const auto & column : new_columns)
    {
        /// `AlterCommands::validate` refuses the same for `ADD COLUMN`.
        if (!old_columns.has(column.name) && old_columns.hasNested(column.name))
            throw Exception(ErrorCodes::DUPLICATE_COLUMN,
                "No column can get the name {}, because the column {} belongs to the Nested structure with this name "
                "(setting `share_nested_offsets`). Use another name",
                backQuote(column.name), backQuote(old_columns.getNested(column.name).front().name));

        /// The arrays of a structure become one column with its name when a part is written. So no part could be written any more, and a mutation,
        /// like the one of this `ALTER`, would fail for ever. Columns of other types do not disturb each other.
        const auto structure = Nested::extractTableName(column.name);
        if (isArray(column.type) && structure != column.name && new_columns.has(structure) && !old_beside_arrays.contains(structure))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The column {} cannot be an array, because it would belong to the Nested structure {} (setting `share_nested_offsets`), and the "
                "table has a column with this name. Use another name", backQuote(column.name), backQuote(structure));
    }

    /// A mutation takes `DROP COLUMN` and `RENAME COLUMN` of these for commands on the whole structure, at least in a part that does not store the
    /// column itself. That can be any part: the column can be younger than the part, or its values have expired.
    NameSet touched;
    for (const auto & command : commands)
        if (!command.ignore && ((command.type == AlterCommand::DROP_COLUMN && old_columns.hasPhysical(command.column_name))
            || (command.type == AlterCommand::RENAME_COLUMN && old_columns.has(command.column_name))))
            touched.insert(command.column_name);
    for (const auto & name : getColumnsLeftInParts(commands, old_metadata, new_metadata))
        touched.insert(name);

    for (const auto & name : touched)
        if (const auto member = findStoredMember(new_columns, name); member && findStoredMember(old_columns, name))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The column {} cannot be dropped, cleared, renamed or become an ALIAS, because the values of the column {} could be lost: it "
                "belongs to the Nested structure {} (setting `share_nested_offsets`). Copy them into a column with another name, and drop {} first",
                backQuote(name), backQuote(*member), backQuote(name), backQuote(*member));
}

}

}
