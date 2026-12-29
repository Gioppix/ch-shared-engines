#include <Storages/SharedMergeTree/getAttachQuery.h>

#include <Databases/DatabasesCommon.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/ReplicatedMergeTreeTableMetadata.h>
#include <Storages/SharedMergeTree/RecoveryState.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

String getDefinition(const ASTCreateQuery & query)
{
    const auto copy = query.clone();
    auto & create = copy->as<ASTCreateQuery &>();
    cleanupObjectDefinitionFromTemporaryFlags(create);
    create.attach = false;
    create.attach_short_syntax = false;
    create.cluster.clear();
    return create.formatForLogging();
}

String getAttachQuery(const TableState & state, ContextPtr context)
{
    if (!state.definition)
        return {};

    ParserCreateQuery parser;
    const auto query = parseQuery(
        parser, *state.definition, "the definition in the state", /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    auto & create = query->as<ASTCreateQuery &>();
    if (!create.storage || !create.columns_list)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The definition in the state is not the one of a table with an engine and columns");

    const auto shared = ReplicatedMergeTreeTableMetadata::parseRaw(state.metadata);
    StorageInMemoryMetadata metadata;
    metadata.columns = ColumnsDescription::parse(state.columns);
    if (create.comment)
        metadata.comment = create.comment->as<ASTLiteral &>().value.safeGet<String>();

    metadata.partition_key = KeyDescription::parse(shared.partition_key, metadata.columns, {}, context, /*allow_order=*/ false);
    const auto virtuals = MergeTreeData::createVirtuals(
        shared.partition_key.empty() ? nullptr : &metadata.partition_key, metadata.columns, context);
    /// If the primary key has no definition of its own, only this field is there, and it is the sorting key. An
    /// `ALTER TABLE ... MODIFY ORDER BY` separates the two.
    const bool has_primary_key = !shared.sorting_key.empty();
    metadata.sorting_key = KeyDescription::parse(
        has_primary_key ? shared.sorting_key : shared.primary_key, metadata.columns, virtuals, context, /*allow_order=*/ true);
    /// An empty key is `tuple()`, for example after a `MODIFY ORDER BY` of a table with `ORDER BY tuple()`. Without it in the statement, the
    /// primary key would be the sorting key.
    if (has_primary_key)
        metadata.primary_key = KeyDescription::parse(
            shared.primary_key.empty() ? "tuple()" : shared.primary_key, metadata.columns, virtuals, context, /*allow_order=*/ false);
    metadata.sampling_key = KeyDescription::parse(shared.sampling_expression, metadata.columns, virtuals, context, /*allow_order=*/ false);

    ReplicatedMergeTreeTableMetadata::Diff rest;
    rest.skip_indices_changed = rest.constraints_changed = rest.projections_changed = rest.ttl_table_changed = true;
    rest.new_skip_indices = shared.skip_indices;
    rest.new_constraints = shared.constraints;
    rest.new_projections = shared.projections;
    rest.new_ttl_table = shared.ttl_table;
    metadata = rest.getNewMetadata(metadata.columns, virtuals, context, metadata);

    /// Nothing is executed here, so the statement is not checked. A hidden secret would not pass anyway.
    applyMetadataChangesToCreateQuery(query, metadata, context, /*validate_new_create_query=*/ false);
    create.attach = true;
    create.if_not_exists = false;
    /// The state has the secrets in expressions, for example the key of `encrypt` in a `DEFAULT`, in clear text.
    return format({context, *query, /*max_length=*/ 0, /*one_line=*/ false});
}

}
