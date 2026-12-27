#include <Storages/System/getSharedMergeTreeTables.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/VirtualColumnUtils.h>


namespace DB
{

Block getSharedMergeTreeTablesSampleBlock()
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "table" },
        { {}, make_intrusive<DataTypeUUID>(), "uuid" },
    };
}

VectorWithMemoryTracking<SharedMergeTreeTable> getSharedMergeTreeTables(const ContextPtr & context, const ActionsDAG::Node * predicate)
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
    const auto database_name_filter = extractNameFilter(predicate, "database", context);
    const auto table_name_filter = extractNameFilter(predicate, "table", context);

    VectorWithMemoryTracking<SharedMergeTreeTable> tables;
    auto database_column = ColumnString::create();
    auto table_column = ColumnString::create();
    auto uuid_column = ColumnUUID::create();
    auto index_column = ColumnUInt64::create();
    for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if ((database_name_filter && !database_name_filter(database_name)) || database->isExternal())
            continue;
        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);
        for (auto it = database->getTablesIterator(context, table_name_filter, /*skip_not_loaded=*/ false); it->isValid(); it->next())
        {
            auto table = castStorage<StorageSharedMergeTree>(it->table(), DeferredTable::Skip);
            if (!table || (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, it->name())))
                continue;
            const auto uuid = table->getStorageID().uuid;
            database_column->insert(database_name);
            table_column->insert(it->name());
            uuid_column->insert(uuid);
            index_column->insert(tables.size());
            tables.push_back({database_name, it->name(), uuid, std::move(table)});
        }
    }

    Block block
    {
        {std::move(database_column), make_intrusive<DataTypeString>(), "database"},
        {std::move(table_column), make_intrusive<DataTypeString>(), "table"},
        {std::move(uuid_column), make_intrusive<DataTypeUUID>(), "uuid"},
        {std::move(index_column), make_intrusive<DataTypeUInt64>(), "index"},
    };
    /// Each table that is left needs some requests to Keeper.
    VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);

    VectorWithMemoryTracking<SharedMergeTreeTable> selected;
    selected.reserve(block.rows());
    for (size_t row = 0; row < block.rows(); ++row)
        selected.push_back(std::move(tables[block.getByName("index").column->getUInt(row)]));
    return selected;
}

}
