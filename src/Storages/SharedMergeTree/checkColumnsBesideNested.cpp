#include <Storages/SharedMergeTree/checkColumnsBesideNested.h>

#include <Core/Names.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Storages/AlterCommands.h>
#include <Storages/SharedMergeTree/checkAlterOfDerivedData.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>

#include <algorithm>

#include <fmt/ranges.h>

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

/// The stored arrays `a.b` beside a column `a`.
NameSet getArraysBesideColumns(const ColumnsDescription & columns)
{
    NameSet result;
    for (const auto & column : columns)
        if (const auto structure = Nested::extractTableName(column.name);
            isArray(column.type) && structure != column.name && columns.has(structure) && columns.hasPhysical(column.name))
            result.insert(column.name);
    return result;
}

/// The columns `name.*`, with quotes for a message.
VectorWithMemoryTracking<String> getMembers(const ColumnsDescription & columns, const String & name, bool only_stored)
{
    VectorWithMemoryTracking<String> result;
    for (const auto & column : columns)
        if (column.name.starts_with(name + ".") && (!only_stored || columns.hasPhysical(column.name)))
            result.push_back(backQuote(column.name));
    return result;
}

VectorWithMemoryTracking<String> getStoredMembers(const ColumnsDescription & columns, const String & name)
{
    return getMembers(columns, name, /*only_stored=*/ true);
}

bool changesMemberOf(const AlterCommand & command, const String & name)
{
    return !command.ignore && !command.isCommentAlter()
        && (command.column_name.starts_with(name + ".") || command.rename_to.starts_with(name + "."));
}

}

void checkColumnsBesideNested(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata)
{
    const auto & old_columns = old_metadata.getColumns();
    const auto & new_columns = new_metadata.getColumns();

    /// `AlterCommands::validate` refuses the same for `ADD COLUMN`. The name of a structure ends before the first point: `n.x.y` belongs to `n`, so
    /// another column of `n` may become `n.x`. `AlterConversions::isColumnDropped` and `Nested::extractTableName` cut there, too.
    for (const auto & column : new_columns)
        if (!old_columns.has(column.name) && !column.name.contains('.') && old_columns.hasNested(column.name))
            throw Exception(ErrorCodes::DUPLICATE_COLUMN,
                "No column can get the name {}, because the column {} belongs to the Nested structure with this name "
                "(setting `share_nested_offsets`). Use another name",
                backQuote(column.name), backQuote(old_columns.getNested(column.name).front().name));

    /// The arrays of a structure become one column with its name. So a part that stores a column with this name too cannot be written, and a compact
    /// part that does not have the array yet cannot be read, also if the column is an `ALIAS`. Then every `INSERT` or every mutation fails for
    /// ever. An array that was beside an `ALIAS` before, for example since the `CREATE`, may stay. Columns of other types do not disturb each other.
    auto old_arrays = getArraysBesideColumns(old_columns);
    for (const auto & command : commands)
    {
        if (command.type == AlterCommand::RENAME_COLUMN && !command.ignore && old_arrays.contains(command.column_name))
            old_arrays.insert(command.rename_to);
        /// Of `CLEAR`, because the parts do not have the array after it.
        if (command.type == AlterCommand::DROP_COLUMN && !command.ignore)
            old_arrays.erase(command.column_name);
    }
    for (const auto & name : getArraysBesideColumns(new_columns))
    {
        const auto structure = Nested::extractTableName(name);
        if (!old_arrays.contains(name) || (new_columns.hasPhysical(structure) && !old_columns.hasPhysical(structure)))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The table cannot store the array {} beside the column {} after this ALTER, because the array belongs to the Nested structure with "
                "this name (setting `share_nested_offsets`). Use another name for one of them", backQuote(name), backQuote(structure));
    }

    /// `DROP COLUMN a` and `CLEAR COLUMN a` without a column `a` are commands on the whole structure.
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::DROP_COLUMN || command.ignore || old_columns.has(command.column_name))
            continue;
        const auto & name = command.column_name;
        const auto members = getStoredMembers(old_columns, name);
        if (members.empty())
            continue;

        /// A mutation that copies the files of a wide part does not find a column with this name and changes nothing.
        if (command.clear)
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The Nested structure {} cannot be cleared as a whole. Clear its columns one by one: {}",
                backQuote(name), fmt::join(members, ", "));

        /// The table loses only the columns that stand next to each other, but the parts lose all of them. And if the first column is not stored,
        /// the command has no mutation, so the values stay in the parts (`AlterCommand::getMutationStageDecision`). Another command of this
        /// `ALTER` could change which column is the first one.
        if (!getStoredMembers(new_columns, name).empty() || !old_columns.hasColumnOrNested(GetColumnsOptions::AllPhysical, name)
            || std::ranges::any_of(commands, [&](const auto & other) { return changesMemberOf(other, name); }))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The Nested structure {} cannot be dropped as a whole, because there are other columns between its columns, its first column is not "
                "stored, or another command of this ALTER changes one of its columns. Drop its columns one by one: {}",
                backQuote(name), fmt::join(getMembers(old_columns, name, /*only_stored=*/ false), ", "));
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
        if (const auto members = getStoredMembers(new_columns, name); !members.empty() && !getStoredMembers(old_columns, name).empty())
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "The column {} cannot be dropped, cleared, renamed or become an ALIAS, because the values of the column {} could be lost: it "
                "belongs to the Nested structure {} (setting `share_nested_offsets`). Copy them into a column with another name, and drop {} first",
                backQuote(name), members.front(), backQuote(name), members.front());
}

}

}
