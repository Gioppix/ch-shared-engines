#include <Storages/SharedMergeTree/checkAlterOfDerivedData.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Storages/AlterCommands.h>
#include <Storages/IndicesDescription.h>
#include <Storages/KeyDescription.h>
#include <Storages/SharedMergeTree/ReadColumns.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/quoteString.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int BAD_ARGUMENTS;
}

namespace SharedMergeTree
{

namespace
{

/// The names of indexes, projections or statistics that an `ALTER` takes away and gives.
struct ChangedNames
{
    SetWithMemoryTracking<String> removed;
    SetWithMemoryTracking<String> added;

    void check(std::string_view kind) const
    {
        for (const auto & name : removed)
            if (added.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "One ALTER cannot remove the {} {} and add another one with this name, because the parts could not tell which one their data "
                    "belongs to. Use two statements", kind, backQuote(name));
    }
};

/// Only one command can change the data or the definition of a column. So nobody can drop a column and add another one with its name, or
/// exchange two names. That is possible after the mutation of the first command, and the next `ALTER` waits for it.
void checkColumns(const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata)
{
    SetWithMemoryTracking<String> columns;
    for (const auto & command : commands)
    {
        if (command.ignore || command.isCommentAlter()
            || (command.type != AlterCommand::ADD_COLUMN && command.type != AlterCommand::DROP_COLUMN
                && command.type != AlterCommand::MODIFY_COLUMN && command.type != AlterCommand::RENAME_COLUMN))
            continue;

        SetWithMemoryTracking<String> names;
        auto add = [&](const String & name)
        {
            names.insert(name);
            for (const auto & metadata : {&old_metadata, &new_metadata})
                for (const auto & nested : metadata->getColumns().getNested(name))
                    names.insert(nested.name);
        };
        add(command.column_name);
        if (command.type == AlterCommand::RENAME_COLUMN)
            add(command.rename_to);

        for (const auto & name : names)
            if (!columns.insert(name).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Two commands of one ALTER change the column {} or its name. Use two statements", backQuote(name));
    }
}

/// The same for what has a name of its own.
void checkNames(const AlterCommands & commands)
{
    ChangedNames indexes;
    ChangedNames projections;
    ChangedNames statistics;

    for (const auto & command : commands)
    {
        if (command.ignore || command.clear || command.partition)
            continue;
        switch (command.type)
        {
            case AlterCommand::ADD_INDEX:
                indexes.added.insert(command.index_name);
                break;
            case AlterCommand::DROP_INDEX:
                indexes.removed.insert(command.index_name);
                break;
            case AlterCommand::ADD_PROJECTION:
                projections.added.insert(command.projection_name);
                break;
            case AlterCommand::DROP_PROJECTION:
                projections.removed.insert(command.projection_name);
                break;
            case AlterCommand::ADD_STATISTICS:
                statistics.added.insert(command.statistics_columns.begin(), command.statistics_columns.end());
                break;
            case AlterCommand::DROP_STATISTICS:
                statistics.removed.insert(command.statistics_columns.begin(), command.statistics_columns.end());
                break;
            default:
                break;
        }
    }

    indexes.check("index");
    projections.check("projection");
    statistics.check("statistics of the column");
}

template <typename Type>
bool keepsEnumValues(const IDataType & from, const IDataType & to)
{
    const auto * old_enum = typeid_cast<const Type *>(&from);
    const auto * new_enum = typeid_cast<const Type *>(&to);
    return old_enum && new_enum && std::ranges::all_of(old_enum->getValues(),
        [&](const auto & value) { return std::ranges::contains(new_enum->getValues(), value); });
}

/// Then functions give the same results for the values that are stored. `EnumValues::containsAll` also allows another name for a number.
bool onlyAddsEnumValues(DataTypePtr from, DataTypePtr to)
{
    while (true)
    {
        const auto * old_array = typeid_cast<const DataTypeArray *>(from.get());
        const auto * new_array = typeid_cast<const DataTypeArray *>(to.get());
        const auto * old_nullable = typeid_cast<const DataTypeNullable *>(from.get());
        const auto * new_nullable = typeid_cast<const DataTypeNullable *>(to.get());
        if (old_array && new_array)
        {
            from = old_array->getNestedType();
            to = new_array->getNestedType();
        }
        else if (old_nullable && new_nullable)
        {
            from = old_nullable->getNestedType();
            to = new_nullable->getNestedType();
        }
        else
            return keepsEnumValues<DataTypeEnum8>(*from, *to) || keepsEnumValues<DataTypeEnum16>(*from, *to);
    }
}

/// What happens to the columns of the new structure.
class ChangedColumns
{
public:
    ChangedColumns(const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const ContextPtr & context)
        : old_columns(old_metadata.getColumns())
    {
        for (const auto & command : commands)
        {
            if (command.ignore)
                continue;
            if (command.type == AlterCommand::RENAME_COLUMN)
                renamed.insert(command.rename_to);
            else if (command.type == AlterCommand::DROP_COLUMN)
            {
                auto & names = command.clear ? cleared : dropped;
                names.insert(command.column_name);
                for (const auto & nested : old_columns.getNested(command.column_name))
                    names.insert(nested.name);
            }
            else if (command.type == AlterCommand::MODIFY_COLUMN && command.data_type
                && !command.getMutationStageDecision(old_metadata, context).requires_mutation)
            {
                const auto * column = old_columns.tryGet(command.column_name);
                if (column && column->type->getName() != command.data_type->getName())
                    has_type_without_mutation.insert(command.column_name);
            }
        }
    }

    /// The bytes of the values stay the same, but functions can give other results for them, such as `toHour` with another time zone.
    bool hasTypeWithoutMutation(const String & name) const { return has_type_without_mutation.contains(name); }

    /// The order, the partition and the primary index of existing parts still reflect the old key expressions. A mutation, for example for
    /// another element of the same `Tuple`, does not help: it writes the parts again, but does not sort them.
    void checkTypesOfKey(const KeyDescription & key, std::string_view key_name, const ColumnsDescription & new_columns) const
    {
        if (!key.expression_list_ast)
            return;

        for (const auto & expression : key.expression_list_ast->children)
        {
            /// The order of the values themselves stays the same.
            if (expression->as<ASTIdentifier>())
                continue;

            /// A key reads a stored column directly, even if it has a MATERIALIZED expression.
            IdentifierNameSet names;
            expression->collectIdentifierNames(names);
            for (const auto & name : names)
            {
                const auto old_column = old_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
                if (!old_column)
                    continue;

                /// The type of a sibling subcolumn can change independently.
                const auto new_column = new_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name);
                if (!new_column)
                    continue;

                /// Functions give the same results with `LowCardinality` and without it.
                const auto old_type = recursiveRemoveLowCardinality(old_column->type);
                const auto new_type = recursiveRemoveLowCardinality(new_column->type);
                if (old_type->getName() == new_type->getName() || onlyAddsEnumValues(old_type, new_type))
                    continue;

                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Cannot change the type of column {} from {} to {} because the {} contains {}. "
                    "Existing parts would keep the old key values. Create a new table and use INSERT ... SELECT",
                    backQuote(old_column->getNameInStorage()), old_column->type->getName(), new_column->type->getName(), key_name,
                    expression->formatForErrorMessage());
            }
        }
    }

    /// A column of the old structure.
    bool isDropped(const String & name) const { return dropped.contains(name); }

    /// Empty if its values stay the same under the same name.
    std::string_view getChange(const ColumnDescription & column) const
    {
        if (renamed.contains(column.name))
            return "RENAME";
        if (cleared.contains(column.name))
            return "CLEAR";
        const auto * old_column = old_columns.tryGet(column.name);
        if (old_column && (old_column->type->getName() != column.type->getName() || hasOtherExpression(*old_column, column)))
            return "MODIFY";
        return {};
    }

    /// An `ALTER` that changes only an expression, or the type of an `ALIAS`, has no mutation. So nobody calculates again what depends on it.
    bool hasOtherExpression(const ColumnDescription & column) const
    {
        const auto * old_column = old_columns.tryGet(column.name);
        if (!old_column)
            return false;
        const bool is_alias = old_column->default_desc.kind == ColumnDefaultKind::Alias || column.default_desc.kind == ColumnDefaultKind::Alias;
        return hasOtherExpression(*old_column, column) || (is_alias && old_column->type->getName() != column.type->getName());
    }

    /// The same for an `ALIAS`, or what was one. The values of other columns are stored, and an automatic index was calculated from them.
    bool hasOtherExpressionOfAlias(const ColumnDescription & column) const
    {
        const auto * old_column = old_columns.tryGet(column.name);
        return old_column && hasOtherExpression(column)
            && (old_column->default_desc.kind == ColumnDefaultKind::Alias || column.default_desc.kind == ColumnDefaultKind::Alias);
    }

private:
    static bool hasOtherExpression(const ColumnDescription & left, const ColumnDescription & right)
    {
        auto get_text = [](const ColumnDescription & column)
        {
            const auto & expression = column.default_desc.expression;
            return expression ? toString(column.default_desc.kind) + " " + expression->formatIgnoringRedundantParentheses() : "";
        };
        return get_text(left) != get_text(right);
    }

    const ColumnsDescription & old_columns;
    SetWithMemoryTracking<String> renamed;
    SetWithMemoryTracking<String> cleared;
    SetWithMemoryTracking<String> dropped;
    SetWithMemoryTracking<String> has_type_without_mutation;
};

/// `MergeTreePartition::getID` prints a `Date` and an `IPv4` in their own way, but only if the element of the key has exactly this type. So
/// the same value gets another ID as `UInt16`, and also as `LowCardinality(Date)`, which `toDate` returns for a `LowCardinality(String)`. The
/// old parts keep the ID in their names, and the table could not be loaded any more.
void checkTypesOfPartitionKey(const KeyDescription & old_key, const KeyDescription & new_key)
{
    chassert(old_key.data_types.size() == new_key.data_types.size());
    for (size_t i = 0; i < old_key.data_types.size(); ++i)
    {
        const auto & old_type = old_key.data_types[i];
        const auto & new_type = new_key.data_types[i];
        if (isDate(old_type) != isDate(new_type) || isIPv4(old_type) != isIPv4(new_type))
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "Cannot change the type of {} in the partition key from {} to {}, because the same values would get other partition IDs, and "
                "existing parts would keep the old ones. Create a new table and use INSERT ... SELECT",
                backQuote(old_key.column_names[i]), old_type->getName(), new_type->getName());
    }
}

/// All columns on which the data of the projection depends. With `SELECT *` these are all columns of the table.
ReadColumns getReadColumns(const ProjectionDescription & projection, const ColumnsDescription & columns)
{
    ReadColumns result(columns);
    result.add(*projection.query_ast);
    for (const auto & name : projection.required_columns)
        result.add(name);
    return result;
}

}

void checkAlterOfDerivedData(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata, const ContextPtr & context)
{
    checkColumns(commands, old_metadata, new_metadata);
    checkNames(commands);

    const ChangedColumns changed(commands, old_metadata, context);
    for (const auto & projection : new_metadata.getProjections())
    {
        /// No part has a new one yet.
        if (!old_metadata.getProjections().has(projection.name))
            continue;
        auto refuse = [&](std::string_view change, const String & column)
        {
            throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                "{} COLUMN is not possible for the column {}, because the projection {} depends on it. "
                "Drop the projection, change the column, add the projection again, and use MATERIALIZE PROJECTION",
                change, backQuote(column), backQuote(projection.name));
        };
        /// The new definition does not mention a column that was dropped, for example with `SELECT *`.
        const auto old_read = getReadColumns(old_metadata.getProjections().get(projection.name), old_metadata.getColumns());
        for (const auto & [name, _] : old_read.get())
            if (changed.isDropped(name))
                refuse("DROP", name);
        const auto read = getReadColumns(projection, new_metadata.getColumns());
        for (const auto & [name, column] : read.get())
            if (const auto change = changed.getChange(column); !change.empty())
                refuse(change, name);
    }

    if (old_metadata.hasAnyTTL() && new_metadata.hasAnyTTL())
    {
        ReadColumns read(new_metadata.getColumns());
        if (const auto & ttl = new_metadata.getTableTTLs().definition_ast)
            read.add(*ttl);
        for (const auto & column : new_metadata.getColumns())
            if (column.ttl)
                read.add(*column.ttl);
        for (const auto & [name, column] : read.get())
            if (const auto change = changed.getChange(column); !change.empty())
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "{} COLUMN is not possible for the column {}, because a TTL depends on it. "
                    "Remove the TTL, change the column, and then set the TTL again with MODIFY TTL", change, backQuote(name));
    }

    for (const auto & index : new_metadata.getSecondaryIndices())
    {
        if (!old_metadata.getSecondaryIndices().has(index.name))
            continue;
        const bool is_automatic = index.isImplicitlyCreated();
        const std::string_view way_out = is_automatic
            ? "It is an automatic index and cannot be dropped alone. Drop the column of the index and add it again with another statement"
            : "Drop the index, change the column, add the index again, and use MATERIALIZE INDEX";
        ReadColumns read(new_metadata.getColumns());
        read.add(*index.expression_list_ast);
        /// The list contains the expression of an `ALIAS` column instead of its name.
        read.add(*index.definition_ast->as<const ASTIndexDeclaration &>().getExpression());
        for (const auto & [name, column] : read.get())
            /// An automatic index over a stored column has the values of the parts, whatever the `DEFAULT` is.
            if (is_automatic ? changed.hasOtherExpressionOfAlias(column) : changed.hasOtherExpression(column))
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "The expression of the column {} cannot be changed, because the index {} depends on it. {}",
                    backQuote(name), backQuote(index.name), way_out);

        for (const auto & expression : index.expression_list_ast->children)
        {
            ReadColumns columns_of_expression(new_metadata.getColumns());
            columns_of_expression.add(*expression);
            const auto * identifier = expression->as<ASTIdentifier>();
            for (const auto & [name, column] : columns_of_expression.get())
                /// An index over the column itself contains its values, and they stay the same.
                if (changed.hasTypeWithoutMutation(name) && !(identifier && identifier->name() == name))
                    throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                        "The type of the column {} cannot be changed to {}, because the index {} contains the result of an expression with this "
                        "column, and this change does not calculate it again. {}",
                        backQuote(name), column.type->getName(), backQuote(index.name), way_out);
        }
    }

    const auto & new_columns = new_metadata.getColumns();
    checkTypesOfPartitionKey(old_metadata.getPartitionKey(), new_metadata.getPartitionKey());
    changed.checkTypesOfKey(old_metadata.getPartitionKey(), "partition key", new_columns);
    changed.checkTypesOfKey(old_metadata.getSortingKey(), "sorting key", new_columns);
    if (old_metadata.isPrimaryKeyDefined())
        changed.checkTypesOfKey(old_metadata.getPrimaryKey(), "primary key", new_columns);
    changed.checkTypesOfKey(old_metadata.getSamplingKey(), "sampling key", new_columns);

    /// The rows of a part are sorted by the values that the columns had when it was written. A column that was added to the sorting key later
    /// is missing in older parts, and all of its values there are the default of the type.
    if (new_metadata.hasSortingKey())
    {
        /// Every part has the columns that the primary key names, because it never changes. That does not hold for the ones that their `DEFAULT`
        /// reads.
        IdentifierNameSet primary;
        if (new_metadata.hasPrimaryKey())
            new_metadata.getPrimaryKey().expression_list_ast->collectIdentifierNames(primary);
        IdentifierNameSet sorting;
        new_metadata.getSortingKey().expression_list_ast->collectIdentifierNames(sorting);
        ReadColumns added(new_metadata.getColumns());
        for (const auto & name : sorting)
            if (!primary.contains(name))
                added.add(name);
        for (const auto & [name, column] : added.get())
            if (changed.hasOtherExpression(column))
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "The expression of the column {} cannot be changed, because the sorting key depends on it. Parts from before the column "
                    "was added would not be sorted any more", backQuote(name));
    }
}

Names getColumnsLeftInParts(
    const AlterCommands & commands, const StorageInMemoryMetadata & old_metadata, const StorageInMemoryMetadata & new_metadata)
{
    NameSet renamed;
    for (const auto & command : commands)
        if (!command.ignore && command.type == AlterCommand::RENAME_COLUMN)
            renamed.insert(command.column_name);

    const auto & old_columns = old_metadata.getColumns();
    const auto & new_columns = new_metadata.getColumns();
    Names result;
    for (const auto & column : old_columns)
    {
        if (renamed.contains(column.name))
            continue;
        const bool leaves_data = old_columns.hasPhysical(column.name) && new_columns.has(column.name) && !new_columns.hasPhysical(column.name);
        const bool leaves_index = !old_columns.hasPhysical(column.name) && !new_columns.has(column.name)
            && old_metadata.getSecondaryIndices().has(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column.name);
        if (leaves_data || leaves_index)
            result.push_back(column.name);
    }
    return result;
}

}

}
