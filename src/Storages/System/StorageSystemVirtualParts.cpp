#include <Storages/System/StorageSystemVirtualParts.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/extractTablesFilter.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

ColumnsDescription StorageSystemVirtualParts::getColumnsDescription()
{
    auto nullable = [](DataTypePtr type) { return make_intrusive<DataTypeNullable>(std::move(type)); };

    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table."},
        {"uuid", make_intrusive<DataTypeUUID>(), "UUID of the table."},
        {"partition_id", make_intrusive<DataTypeString>(), "ID of the partition."},
        {"name", make_intrusive<DataTypeString>(), "Name of the part."},
        {"uid", make_intrusive<DataTypeString>(), "Unique identifier of the part. The names of its objects in the object storage contain it."},
        {"rows", nullable(make_intrusive<DataTypeUInt64>()), "The number of rows. NULL for the result of a merge or mutation that is still running."},
        {"bytes_on_disk", nullable(make_intrusive<DataTypeUInt64>()), "The size of all files of the part in bytes. NULL for the result of a merge or mutation that is still running."},
        {"is_open", make_intrusive<DataTypeUInt8>(),
            "Whether this server has read the metadata of the part. Only then the part is in `system.parts`. A query that needs a part which is not open waits for it."},
        {"open_exception", make_intrusive<DataTypeString>(),
            "Why this server could not open the part the last time. "
            "Empty without the `SELECT` privilege on the table, or when a row policy or masking policy restricts the table for the user."},
        {"job_type", make_intrusive<DataTypeString>(), "`merge` or `mutate` if a replica replaces this part now, or if this is the result. Otherwise empty."},
        {"job_replica", make_intrusive<DataTypeString>(), "The replica that does this."},
        {"job_create_time", nullable(make_intrusive<DataTypeDateTime>()), "When it was assigned."},
        {"job_result", make_intrusive<DataTypeString>(), "Name of the part that it produces. The same as `name` if this is that part."},
        {"exception", make_intrusive<DataTypeString>(), "Why the running merges and mutations are not known. Then the columns with the prefix `job_` are empty."},
    };
}

Block StorageSystemVirtualParts::getFilterSampleBlock() const
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "table" },
        { {}, make_intrusive<DataTypeUUID>(), "uuid" },
        { {}, make_intrusive<DataTypeString>(), "partition_id" },
    };
}

void StorageSystemVirtualParts::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);
    const auto database_name_filter = extractNameFilter(predicate, "database", context);
    const auto table_name_filter = extractNameFilter(predicate, "table", context);
    const auto query_status = context->getProcessListElement();

    for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if ((database_name_filter && !database_name_filter(database_name)) || database->isExternal())
            continue;
        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, database_name);
        for (auto it = database->getTablesIterator(context, table_name_filter, /*skip_not_loaded=*/ false); it->isValid(); it->next())
        {
            if (query_status)
                query_status->checkTimeLimit();
            const auto table = castStorage<StorageSharedMergeTree>(it->table(), DeferredTable::Skip);
            if (!table || (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, database_name, it->name())))
                continue;

            /// The parts come first: a merge that ends after this is only missing in the jobs, and its result is not shown twice.
            const auto snapshot = table->getPartsSnapshot();
            SetWithMemoryTracking<String> partitions;
            for (const auto & part : snapshot.parts)
                partitions.insert(part.info.getPartitionId());

            auto database_column = ColumnString::create();
            auto table_column = ColumnString::create();
            auto uuid_column = ColumnUUID::create();
            auto partition_column = ColumnString::create();
            for (const auto & partition : partitions)
            {
                database_column->insert(database_name);
                table_column->insert(it->name());
                uuid_column->insert(table->getStorageID().uuid);
                partition_column->insert(partition);
            }
            Block block
            {
                {std::move(database_column), make_intrusive<DataTypeString>(), "database"},
                {std::move(table_column), make_intrusive<DataTypeString>(), "table"},
                {std::move(uuid_column), make_intrusive<DataTypeUUID>(), "uuid"},
                {std::move(partition_column), make_intrusive<DataTypeString>(), "partition_id"},
            };
            /// The jobs of each partition that is left are read from Keeper.
            VirtualColumnUtils::filterBlockWithPredicate(predicate, block, context);
            if (!block.rows())
                continue;

            Strings selected;
            UnorderedSetWithMemoryTracking<String> is_selected;
            const auto & selected_column = *block.getByName("partition_id").column;
            for (size_t i = 0; i < block.rows(); ++i)
                is_selected.insert(selected.emplace_back(selected_column.getDataAt(i)));

            const auto running = table->getRunningJobs(selected);
            using RunningJob = StorageSharedMergeTree::RunningJobs::RunningJob;
            UnorderedMapWithMemoryTracking<String, const RunningJob *> job_by_input;
            for (const auto & job : running.jobs)
                for (const auto & input : job.job.inputs)
                    job_by_input.emplace(input, &job);

            /// The message can quote values of the table's rows. Reads apply masking policies by the table's current name, so both
            /// names are checked.
            const StorageID current_id(database_name, it->name());
            const bool can_read_exception = access->isGranted(AccessType::SELECT, database_name, it->name())
                && !isReadRestrictedByRowPolicies(*table, current_id, context)
                && !MergeTreeData::hasEnabledMaskingPolicies(current_id, context)
                && !table->hasEnabledMaskingPolicies(context);

            auto add = [&](const String & partition, const String & name, const String & uid, const SharedMergeTreePartsUpdater::PartState * part, const RunningJob * job)
            {
                size_t i = 0;
                res_columns[i++]->insert(database_name);
                res_columns[i++]->insert(it->name());
                res_columns[i++]->insert(table->getStorageID().uuid);
                res_columns[i++]->insert(partition);
                res_columns[i++]->insert(name);
                res_columns[i++]->insert(uid);
                res_columns[i++]->insert(part ? Field(part->record->rows) : Field());
                res_columns[i++]->insert(part ? Field(part->record->bytes) : Field());
                res_columns[i++]->insert(part && part->part);
                res_columns[i++]->insert(part && part->error && can_read_exception ? getExceptionMessage(part->error, /*with_stacktrace=*/ false) : "");
                res_columns[i++]->insert(job ? job->job.type : "");
                res_columns[i++]->insert(job ? job->replica : "");
                res_columns[i++]->insert(job ? Field(static_cast<UInt64>(job->job.created)) : Field());
                res_columns[i++]->insert(job ? job->job.target : "");
                res_columns[i++]->insert(running.exception);
            };

            UnorderedSetWithMemoryTracking<String> uids;
            for (const auto & part : snapshot.parts)
            {
                uids.insert(part.record->uid);
                if (!is_selected.contains(part.info.getPartitionId()))
                    continue;
                const auto job = job_by_input.find(part.record->name);
                add(part.info.getPartitionId(), part.record->name, part.record->uid, &part, job == job_by_input.end() ? nullptr : job->second);
            }
            for (const auto & job : running.jobs)
                if (!uids.contains(job.job.uid))
                    add(job.partition_id, job.job.target, job.job.uid, nullptr, &job);
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemVirtualParts) }
