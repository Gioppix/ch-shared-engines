#include <Storages/SharedMergeTree/applyAlters.h>

#include <Columns/IColumn.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Parsers/ASTAlterQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MutationCommands.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int METADATA_MISMATCH;
}

}

namespace DB::SharedMergeTree
{

namespace
{

struct ChangedColumn
{
    /// With its present name.
    ColumnWithTypeAndName column;
    /// The types that it gets, one after the other. They are applied at the end, because the default that replaces `NULL` is only known from the
    /// last structure, and it can read other columns. And nobody converts the values of a column that is dropped later.
    DataTypes types;
};

using ChangedColumns = VectorWithMemoryTracking<ChangedColumn>;

[[noreturn]] void throwNotPossible(const String & reason)
{
    throw Exception(ErrorCodes::METADATA_MISMATCH,
        "Columns of the table were changed during the insert, and its rows cannot be converted: {}. Repeat the query", reason);
}

/// As `ColumnsDescription::remove`: either the column with this name, or else the whole `Nested` structure.
void drop(ChangedColumns & columns, const MutationCommand & command, bool share_nested_offsets, const ColumnsDescription & new_columns)
{
    const auto & name = command.column_name;
    if (std::erase_if(columns, [&](const auto & changed) { return changed.column.name == name; }) || !share_nested_offsets)
        return;

    for (const auto & changed : columns)
        if (!command.clear && changed.column.name.starts_with(name + ".") && new_columns.has(changed.column.name))
            /// Either it was dropped and added again, or a column with the name of the structure alone was added and dropped.
            throwNotPossible(fmt::format("nobody knows whether {} was dropped together with {}", changed.column.name, name));
    std::erase_if(columns, [&](const auto & changed) { return changed.column.name.starts_with(name + "."); });
}

void apply(ChangedColumns & columns, const MutationCommand & command, bool share_nested_offsets, const ColumnsDescription & new_columns)
{
    /// A column that is not there was added by one of the `ALTER`s.
    const auto it = std::ranges::find(columns, command.column_name, [](const auto & changed) -> const String & { return changed.column.name; });
    switch (command.type)
    {
        case MutationCommand::DROP_COLUMN:
            drop(columns, command, share_nested_offsets, new_columns);
            return;
        case MutationCommand::RENAME_COLUMN:
            if (it != columns.end())
                it->column.name = command.rename_to;
            return;
        case MutationCommand::READ_COLUMN:
            /// Not `command.data_type`: it lacks the modifier `NULL` of `MODIFY COLUMN c UInt64 NULL`.
            if (it != columns.end())
                it->types.push_back(AlterCommand::parse(command.ast().get(), /*stored_definition=*/ true).value().data_type);
            return;
        case MutationCommand::DROP_INDEX:
        case MutationCommand::DROP_PROJECTION:
        case MutationCommand::DROP_STATISTICS:
        case MutationCommand::MATERIALIZE_TTL:
            /// The new part gets what the new structure has.
            return;
        default:
            throwNotPossible(fmt::format("the command {} is not supported", command.ast_text));
    }
}

Block convert(const BlockWithPartition & rows, Int32 version, const MutationCommands & alters, const StorageInMemoryMetadata & metadata,
    bool share_nested_offsets, const ContextPtr & storage_context, const ContextPtr & query_context)
{
    const auto & new_columns = metadata.getColumns();
    ChangedColumns columns;
    for (const auto & column : *rows.block)
        columns.push_back({column, {}});

    NameSet cleared;
    for (const auto & command : alters)
    {
        /// `CLEAR ... IN PARTITION` can be in one `ALTER` with other commands.
        if (command.has_partition && !command.partition_ids)
            throwNotPossible(fmt::format("the partition of the command {} is not known", command.ast_text));
        if (command.has_partition && !command.partition_ids->contains(rows.partition_id))
            continue;
        apply(columns, command, share_nested_offsets, new_columns);
        if (command.type == MutationCommand::DROP_COLUMN && command.clear)
            cleared.insert(command.column_name);
    }

    if (!cleared.empty())
    {
        /// The mutation has calculated the `MATERIALIZED` columns that read a cleared one again, with the structure of its `ALTER`. Nobody knows
        /// that structure any more if there was another `ALTER` before or after it.
        if (metadata.getMetadataVersion() != version + 1)
            throwNotPossible("a `CLEAR COLUMN` was not the only `ALTER`");
        const MaterializedColumnDependencies dependencies(new_columns, storage_context);
        std::erase_if(columns, [&](const auto & changed)
        {
            return !dependencies.findColumnsToRecalculate(changed.column.name, cleared).empty();
        });
    }

    Block result;
    size_t max_types = 0;
    for (const auto & changed : columns)
    {
        if (!new_columns.hasPhysical(changed.column.name))
            throwNotPossible(fmt::format("the table has no column {} any more", changed.column.name));
        max_types = std::max(max_types, changed.types.size());
        result.insert(changed.column);
    }

    /// The function that converts the columns of old parts for readers and mutations.
    for (size_t i = 0; i < max_types; ++i)
    {
        NamesAndTypesList types;
        for (const auto & changed : columns)
            if (i < changed.types.size())
                types.emplace_back(changed.column.name, changed.types[i]);
        performRequiredConversions(result, types, storage_context, new_columns);
    }
    /// Also those that changed without a mutation, such as an `Enum` with more values.
    const auto all_columns = new_columns.getAllPhysical();
    performRequiredConversions(result, all_columns, storage_context, new_columns);

    size_t num_rows = rows.block->rows();
    if (result.empty())
    {
        /// Each column of the insert was dropped. Defaults cannot be calculated for a block without columns, and somebody has to know the number of
        /// rows. It is not among the columns of the table, so it is not in the result.
        String placeholder = "_rows";
        while (new_columns.has(placeholder))
            placeholder += "_";
        const DataTypePtr type = make_intrusive<DataTypeUInt8>();
        const ColumnPtr zeros = type->createColumn()->cloneResized(num_rows);
        result.insert(ColumnWithTypeAndName(zeros, type, placeholder));
    }
    const ExpressionActions add_defaults(
        addMissingDefaults(result, all_columns, new_columns, query_context, /*null_as_default=*/ false, share_nested_offsets),
        ExpressionActionsSettings(query_context));
    add_defaults.execute(result, num_rows);
    if (result.rows() != rows.block->rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} rows of an insert have become {} rows by an ALTER", rows.block->rows(), result.rows());
    return result;
}

}

BlockWithPartition applyAlters(
    const BlockWithPartition & rows, Int32 version, const MutationCommands & alters, const StorageMetadataPtr & metadata, bool share_nested_offsets,
    const ContextPtr & storage_context, const ContextPtr & query_context)
{
    try
    {
        auto parts = MergeTreeDataWriter::splitBlockIntoParts(
            convert(rows, version, alters, *metadata, share_nested_offsets, storage_context, query_context), /*max_parts=*/ 0, metadata, query_context);
        /// No `ALTER` can do this, see `checkAlterOfDerivedData`. The deduplication tokens and the other parts of the insert depend on it.
        if (parts.size() != 1 || parts.front().partition_id != rows.partition_id)
            throwNotPossible(fmt::format("they would leave the partition {}", rows.partition_id));
        return std::move(parts.front());
    }
    catch (Exception & e)
    {
        e.addMessage("while applying an ALTER to the rows of an insert that had begun before it");
        throw;
    }
}

}
