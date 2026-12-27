#include <Storages/SharedMergeTree/getTTLHash.h>

#include <DataTypes/IDataType.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Parsers/ASTTTLElement.h>
#include <Storages/SharedMergeTree/ReadColumns.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>


namespace DB::SharedMergeTree
{

String getTTLHash(const StorageInMemoryMetadata & metadata)
{
    WriteBufferFromOwnString out;
    ReadColumns read(metadata.getColumns());

    /// As `ReplicatedMergeTreeTableMetadata` writes the TTL of the table.
    if (const auto & table_ttl = metadata.getTableTTLs().definition_ast)
    {
        const auto normalized = table_ttl->clone();
        FunctionNameNormalizer::visit(normalized.get());
        for (const auto & element : normalized->children)
            if (const auto mode = element->as<const ASTTTLElement &>().mode; mode == TTLMode::DELETE || mode == TTLMode::GROUP_BY)
            {
                out << element->formatIgnoringRedundantParentheses() << '\n';
                read.add(*element);
            }
    }

    MapWithMemoryTracking<String, String> columns;
    for (const auto & column : metadata.getColumns())
        if (column.ttl)
        {
            columns.emplace(column.name, column.ttl->formatIgnoringRedundantParentheses());
            read.add(*column.ttl);
        }
    for (const auto & [name, ttl] : columns)
        out << backQuote(name) << ' ' << ttl << '\n';

    if (out.stringView().empty())
        return {};

    /// If one of the columns that the TTLs read is defined in another way, the bounds that were calculated from it do not count any more.
    out << '\n';
    for (const auto & [name, column] : read.get())
    {
        out << backQuote(name) << ' ' << column.type->getName();
        if (const auto & expression = column.default_desc.expression)
            out << ' ' << toString(column.default_desc.kind) << ' ' << expression->formatIgnoringRedundantParentheses();
        out << '\n';
    }

    return sipHash128String(out.str());
}

}
