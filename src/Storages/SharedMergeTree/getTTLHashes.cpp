#include <Storages/SharedMergeTree/getTTLHashes.h>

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

namespace
{

String getHash(std::string_view ttls, const ReadColumns & read)
{
    if (ttls.empty())
        return {};

    /// If one of the columns that the TTLs read is defined in another way, the bounds that were calculated from it do not count any more.
    WriteBufferFromOwnString out;
    out << ttls << '\n';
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

DataTTLHashes getTTLHashes(const StorageInMemoryMetadata & metadata)
{
    WriteBufferFromOwnString rows;
    ReadColumns read_for_rows(metadata.getColumns());

    /// As `ReplicatedMergeTreeTableMetadata` writes the TTL of the table.
    if (const auto & table_ttl = metadata.getTableTTLs().definition_ast)
    {
        const auto normalized = table_ttl->clone();
        FunctionNameNormalizer::visit(normalized.get());
        for (const auto & element : normalized->children)
            if (const auto mode = element->as<const ASTTTLElement &>().mode; mode == TTLMode::DELETE || mode == TTLMode::GROUP_BY)
            {
                rows << element->formatIgnoringRedundantParentheses() << '\n';
                read_for_rows.add(*element);
            }
    }

    MapWithMemoryTracking<String, String> ttls;
    ReadColumns read_for_columns(metadata.getColumns());
    for (const auto & column : metadata.getColumns())
        if (column.ttl)
        {
            ttls.emplace(column.name, column.ttl->formatIgnoringRedundantParentheses());
            read_for_columns.add(*column.ttl);
        }
    WriteBufferFromOwnString columns;
    for (const auto & [name, ttl] : ttls)
        columns << backQuote(name) << ' ' << ttl << '\n';

    return {.rows = getHash(rows.stringView(), read_for_rows), .columns = getHash(columns.stringView(), read_for_columns)};
}

}
