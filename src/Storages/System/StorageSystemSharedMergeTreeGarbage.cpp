#include <Storages/System/StorageSystemSharedMergeTreeGarbage.h>

#include <Columns/IColumn.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/SharedMergeTreeGarbageReader.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/getQueriedColumnsMaskAndHeader.h>
#include <Storages/System/getSharedMergeTreeTables.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int TABLE_IS_READ_ONLY;
}

using State = SharedMergeTreeGarbageReader::State;

namespace
{

enum class Source : int8_t
{
    Unknown = 0,
    Log = 1,
    Retired = 2,
};

class GarbageSource final : public ISource
{
public:
    GarbageSource(
        SharedHeader header_, VectorWithMemoryTracking<SharedMergeTreeTable> tables_, std::vector<UInt8> columns_mask_, ContextPtr context_)
        : ISource(std::move(header_))
        , tables(std::move(tables_))
        , columns_mask(std::move(columns_mask_))
        , context(std::move(context_))
    {
    }

    String getName() const override { return "SharedMergeTreeGarbage"; }

protected:
    /// Each batch with rows is returned at once, so that a query with a `LIMIT` does not read the rest of the log.
    Chunk generate() override
    {
        auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeGarbage::generate");
        const auto query_status = context->getProcessListElement();
        for (; next_table < tables.size(); ++next_table)
        {
            while (true)
            {
                if (isCancelled())
                    return {};
                if (query_status)
                    query_status->checkTimeLimit();

                const auto rows = readBatch();
                if (!rows)
                    break;
                if (!rows->empty())
                    return makeChunk(*rows);
            }
            reader.reset();
        }
        return {};
    }

private:
    /// Returns nothing if the table has no more rows. If Keeper cannot be asked, the last row has only the reason.
    std::optional<SharedMergeTreeGarbageReader::Rows> readBatch()
    {
        if (has_failed)
        {
            has_failed = false;
            return {};
        }

        String exception;
        try
        {
            if (!reader)
                /// NOLINT(storage-cast): `tables` is filled with already resolved storages.
                reader = dynamic_cast<const StorageSharedMergeTree &>(*tables[next_table].storage).getGarbageReader();
            return reader->readBatch();
        }
        catch (const Coordination::Exception & e)
        {
            exception = e.displayText();
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::TABLE_IS_READ_ONLY && !SharedMergeTree::isDamagedRecord(e))
                throw;
            exception = e.displayText();
        }
        has_failed = true;
        SharedMergeTreeGarbageReader::Rows rows;
        rows.push_back({.exception = std::move(exception)});
        return rows;
    }

    Chunk makeChunk(const SharedMergeTreeGarbageReader::Rows & rows) const
    {
        MutableColumns columns = getPort().getHeader().cloneEmptyColumns();
        const auto & table = tables[next_table];
        auto to_time = [](Int64 milliseconds) { return Field(static_cast<UInt64>(milliseconds / 1000)); };
        for (const auto & row : rows)
        {
            size_t source_index = 0;
            size_t result_index = 0;
            auto add = [&](const Field & value)
            {
                if (columns_mask[source_index++])
                    columns[result_index++]->insert(value);
            };

            const auto info = MergeTreePartInfo::tryParsePartName(row.part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
            const auto source = has_failed ? Source::Unknown : row.entry ? Source::Log : Source::Retired;
            add(table.database);
            add(table.table);
            add(table.uuid);
            add(info ? info->getPartitionId() : "");
            add(row.part.name);
            add(row.part.uid);
            add(static_cast<Int8>(source));
            add(row.entry ? Field(*row.entry) : Field());
            add(row.remove_time ? to_time(row.remove_time) : Field());
            add(row.part.own_blobs);
            add(row.part.own_bytes);
            add(static_cast<Int8>(row.state));
            add(Array(row.waits_for.begin(), row.waits_for.end()));
            add(row.references);
            add(row.ready_time ? Field(DecimalField<DateTime64>(*row.ready_time / 1000, /*scale_=*/ 0)) : Field());
            add(row.exception);
        }
        const size_t num_rows = rows.size();
        return Chunk(std::move(columns), num_rows);
    }

    const VectorWithMemoryTracking<SharedMergeTreeTable> tables;
    const std::vector<UInt8> columns_mask;
    const ContextPtr context;

    size_t next_table = 0;
    /// Of the table `next_table`.
    std::unique_ptr<SharedMergeTreeGarbageReader> reader;
    /// The row with the reason was returned, and nothing comes after it.
    bool has_failed = false;
};

class ReadFromSystemSharedMergeTreeGarbage final : public SourceStepWithFilter
{
public:
    ReadFromSystemSharedMergeTreeGarbage(
        const Names & column_names_, const SelectQueryInfo & query_info_, const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_, Block header, std::vector<UInt8> columns_mask_)
        : SourceStepWithFilter(std::make_shared<const Block>(std::move(header)), column_names_, query_info_, storage_snapshot_, context_)
        , columns_mask(std::move(columns_mask_))
    {
    }

    std::string getName() const override { return "ReadFromSystemSharedMergeTreeGarbage"; }

    void applyFilters(ActionDAGNodes added_filter_nodes) override
    {
        SourceStepWithFilter::applyFilters(std::move(added_filter_nodes));
        if (!filter_actions_dag)
            return;
        const Block sample = getSharedMergeTreeTablesSampleBlock();
        filter = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_actions_dag->getOutputs().at(0), &sample, context);
        /// In `initializePipeline` it would be too late, see the comment on `FutureSetFromSubquery`.
        if (filter)
            VirtualColumnUtils::buildSetsForDAG(*filter, context);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        auto tables = getSharedMergeTreeTables(context, filter ? filter->getOutputs().at(0) : nullptr);
        pipeline.init(Pipe(std::make_shared<GarbageSource>(getOutputHeader(), std::move(tables), columns_mask, context)));
    }

private:
    const std::vector<UInt8> columns_mask;
    std::optional<ActionsDAG> filter;
};

}

ColumnsDescription StorageSystemSharedMergeTreeGarbage::getColumnsDescription()
{
    auto source = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values
    {
        {"unknown", static_cast<Int8>(Source::Unknown)},
        {"log", static_cast<Int8>(Source::Log)},
        {"retired", static_cast<Int8>(Source::Retired)},
    });
    auto state = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values
    {
        {"unknown", static_cast<Int8>(State::Unknown)},
        {"deleting", static_cast<Int8>(State::Deleting)},
        {"waits for replicas", static_cast<Int8>(State::WaitsForReplicas)},
        {"waits for recovery", static_cast<Int8>(State::WaitsForRecovery)},
        {"waits for references", static_cast<Int8>(State::WaitsForReferences)},
        {"waits for age", static_cast<Int8>(State::WaitsForAge)},
        {"ready", static_cast<Int8>(State::Ready)},
    });
    auto nullable = [](DataTypePtr type) { return make_intrusive<DataTypeNullable>(std::move(type)); };

    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database on this server."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table on this server."},
        {"uuid", make_intrusive<DataTypeUUID>(), "UUID of the table on this server."},
        {"partition_id", make_intrusive<DataTypeString>(), "ID of the partition of the part."},
        {"name", make_intrusive<DataTypeString>(), "Name of the part."},
        {"uid", make_intrusive<DataTypeString>(), "Identifier of the part in the object storage. A part with the same name can have been written twice, but never with the same identifier."},
        {"source", std::move(source),
            "`log`: the entry of the log that has removed the part is still there. "
            "`retired`: the entry is gone, but parts of this or another table used objects of the part at that time. "
            "`unknown`: see `exception`."},
        {"entry", nullable(make_intrusive<DataTypeInt64>()), "The number of the log entry that has removed the part. NULL if the entry is gone."},
        {"remove_time", nullable(make_intrusive<DataTypeDateTime>()), "When the part was removed, by the clock of ClickHouse Keeper. For `retired`, when its log entry was cleaned."},
        {"own_blobs", make_intrusive<DataTypeUInt64>(), "The number of objects that belong to the part. Objects that it only uses are not counted."},
        {"own_bytes", make_intrusive<DataTypeUInt64>(), "The size of these objects."},
        {"state", std::move(state),
            "Why the objects are still there. If there are several reasons, the first one in this order. "
            "`deleting`: a replica deletes them, or has begun to. "
            "`waits for replicas`: see `waits_for`. "
            "`waits for recovery`: the backup of the metadata in the object storage has not reached the log entry. "
            "`waits for references`: other parts use the objects. "
            "`waits for age`: see `ready_time`. "
            "`ready`: the next round of cleaning on any replica can delete them, unless its server setting `shared_merge_tree_delete_objects` is 0. "
            "`unknown`: see `exception`."},
        {"waits_for", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "The replicas that have not applied the log entry yet, or still use its parts, for example in a long query."},
        {"references", make_intrusive<DataTypeUInt64>(), "The number of other parts that use objects of the part."},
        /// Not `DateTime`, which ends in 2106: the settings allow 100 years.
        {"ready_time", nullable(make_intrusive<DataTypeDateTime64>(/*scale_=*/ 0)),
            "For `waits for age`: when the objects can be deleted by the settings `old_parts_lifetime` and `shared_merge_tree_dropped_parts_lifetime` "
            "of the table on this server. Every replica deletes by its own settings, so another one can do it earlier. NULL in every other state. "
            "This does not mean that there is time left."},
        {"exception", make_intrusive<DataTypeString>(),
            "What is wrong with the record, or why ClickHouse Keeper could not be asked. In the second case, this is the last row of the table."},
    };
}

StorageSystemSharedMergeTreeGarbage::StorageSystemSharedMergeTreeGarbage(const StorageID & table_id_)
    : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(getColumnsDescription());
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageSystemSharedMergeTreeGarbage::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StorageSystemSharedMergeTreeGarbage::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    auto [columns_mask, header] = getQueriedColumnsMaskAndHeader(storage_snapshot->metadata->getSampleBlock(), column_names);
    query_plan.addStep(std::make_unique<ReadFromSystemSharedMergeTreeGarbage>(
        column_names, query_info, storage_snapshot, context, std::move(header), std::move(columns_mask)));
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSharedMergeTreeGarbage) }
