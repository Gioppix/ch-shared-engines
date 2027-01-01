#include <Storages/System/StorageSystemSharedMergeTreeRecoverable.h>

#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/RecoveryIndex.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Storages/SharedMergeTree/getAttachQuery.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/extractTablesFilter.h>
#include <Common/Exception.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <filesystem>


namespace DB
{

using namespace SharedMergeTree;

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

enum class State : int8_t
{
    Unknown = 0,
    Recoverable = 1,
    Attempt = 2,
};

struct Row
{
    String disk;
    String path;
    TableObject table;
    State state = State::Unknown;
    UInt64 generation = 0;
    Int64 position = 0;
    time_t last_write = 0;
    UInt64 parts = 0;
    UInt64 rows = 0;
    UInt64 bytes = 0;
    UInt64 detached_parts = 0;
    SetWithMemoryTracking<String> uses_data_of;
    String attach_query;
    String last_error;
};

/// All tables of one disk.
class Reader
{
public:
    Reader(String disk_, ObjectStoragePtr storage_, ContextPtr context_, std::function<void()> check_cancelled_)
        : disk(std::move(disk_)), storage(std::move(storage_)), context(std::move(context_)), check_cancelled(std::move(check_cancelled_))
    {
    }

    ListWithMemoryTracking<Row> read(const std::function<bool(const String &)> & path_filter)
    {
        /// One broken object must not hide the other tables, so every error becomes a row. In a list, a row stays where it is.
        ListWithMemoryTracking<Row> rows;
        SetWithMemoryTracking<String> paths;
        tryRead(rows.emplace_back(), [&](Row &)
        {
            const auto index = getObjects("recovery_index");
            for (const auto & name : index.list())
            {
                check_cancelled();
                auto & row = rows.emplace_back();
                tryRead(row, [&](Row &)
                {
                    const auto entry = index.tryRead<RecoveryIndexEntry>(name, /*is_expected=*/ true);
                    /// The table was dropped, and the entry was deleted since the listing.
                    if (!entry)
                        return;
                    row.path = entry->table_path;
                    if (!name.starts_with(getRecoveryIndexName(entry->table_path) + "/"))
                        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object belongs to another path");
                    if (!path_filter || path_filter(entry->table_path))
                        paths.emplace(entry->table_path);
                });
                /// Without a path, only the name tells which table it is.
                if (!row.last_error.empty())
                    row.last_error = fmt::format("Cannot use the object recovery_index/{}: {}", name, row.last_error);
            }
        });

        for (const auto & path : paths)
        {
            RecoveryIndex found;
            auto & error = rows.emplace_back();
            error.path = path;
            tryRead(error, [&](Row &)
            {
                found = readRecoveryIndex(path, getObjects("recovery_index/" + getRecoveryIndexName(path)),
                    [&](const auto & incarnation) { return getObjects("recovery/" + incarnation); }, check_cancelled);
            });
            for (auto & [incarnation, table] : found.current)
            {
                auto & row = rows.emplace_back();
                row.path = path;
                row.table = std::move(table);
                tryRead(row, [&](Row &) { readTable(row); });
            }
            for (auto & [incarnation, table] : found.attempts)
            {
                auto & row = rows.emplace_back();
                row.path = path;
                row.table = std::move(table);
                row.state = State::Attempt;
            }
        }

        std::erase_if(rows, [](const auto & row) { return row.state == State::Unknown && row.last_error.empty(); });
        for (auto & row : rows)
            row.disk = disk;
        return rows;
    }

private:
    template <typename F>
    void tryRead(Row & row, F && f) const
    {
        try
        {
            f(row);
        }
        catch (...)
        {
            /// A disk that cannot be reached can also throw an error of a library, for example the one of Azure.
            const auto error = getCurrentExceptionCode();
            /// These are not about the table.
            for (const auto code : {ErrorCodes::QUERY_WAS_CANCELLED, ErrorCodes::TIMEOUT_EXCEEDED, ErrorCodes::MEMORY_LIMIT_EXCEEDED})
                if (error == code)
                    throw;
            row.last_error = getCurrentExceptionMessage(
                /*with_stacktrace=*/ false, /*check_embedded_stacktrace=*/ false, /*with_extra_info=*/ false, /*with_version=*/ false);
        }
    }

    SharedMergeTreeRecoveryObjects getObjects(const String & directory) const
    {
        return {
            storage, (std::filesystem::path(storage->getCommonKeyPrefix()) / directory / "").string(),
            context->getReadSettings(), context->getWriteSettings()};
    }

    void readTable(Row & row) const
    {
        const auto objects = getObjects("recovery/" + row.table.incarnation);
        const auto generation = findRecoverableGeneration(objects);
        if (!generation)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The table has no state in the object storage, or has turned its recovery off");

        const auto [state, records] = readRecoveryState(objects, row.table, *generation, ReadChain::Listed, check_cancelled);
        row.generation = *generation;
        row.position = state.position;
        row.parts = state.parts.size();
        row.detached_parts = state.detached.size();
        UnorderedSetWithMemoryTracking<String> detached;
        for (const auto & part : state.detached)
            detached.emplace(part.uid);
        for (const auto & record : records)
        {
            for (const auto & dependency : record.deps)
                if (dependency.incarnation != row.table.incarnation)
                    row.uses_data_of.emplace(dependency.incarnation);
            if (detached.contains(record.uid))
                continue;
            row.rows += record.rows;
            row.bytes += record.bytes;
        }
        for (const auto & object : objects.listWithTimes())
            if (object.name.starts_with("delta-") || object.name.starts_with("base-") || object.name.starts_with("first-"))
                row.last_write = std::max(row.last_write, object.last_modified);

        row.state = State::Recoverable;
        /// The table can be recovered without it, too.
        tryRead(row, [&](Row &) { row.attach_query = getAttachQuery(state, context); });
    }

    const String disk;
    const ObjectStoragePtr storage;
    const ContextPtr context;
    const std::function<void()> check_cancelled;
};

}

ColumnsDescription StorageSystemSharedMergeTreeRecoverable::getColumnsDescription()
{
    auto state = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values
    {
        {"unknown", static_cast<Int8>(State::Unknown)},
        {"recoverable", static_cast<Int8>(State::Recoverable)},
        {"attempt", static_cast<Int8>(State::Attempt)},
    });

    return ColumnsDescription
    {
        {"disk", make_intrusive<DataTypeString>(), "The disk with the objects. If several disks of this server have the same endpoint, bucket and prefix, only one of them is shown."},
        {"path", make_intrusive<DataTypeString>(), "The path of the table in ClickHouse Keeper."},
        {"incarnation", make_intrusive<DataTypeString>(), "The identity of the table. It is a part of the names of its objects."},
        {"root_id", make_intrusive<DataTypeString>(), "The identity of the ClickHouse Keeper that the table belongs to. After the loss of ClickHouse Keeper, the new one has another."},
        {"create_time", make_intrusive<DataTypeDateTime>(), "When the table was created or, for an `attempt`, when the recovery began."},
        {"state", std::move(state),
            "`recoverable`: the object storage has the state of the table. This is also so while the table is in use. "
            "`attempt`: a recovery of an earlier table with this path that has not finished, or that another one has overtaken. "
            "`unknown`: something is missing or cannot be read, see `last_error`."},
        {"generation", make_intrusive<DataTypeUInt64>(), "How often the recovery of the table was switched on."},
        {"position", make_intrusive<DataTypeInt64>(), "The last entry of the log of the table that the object storage has."},
        {"last_write_time", make_intrusive<DataTypeDateTime>(), "When the newest object of the state was written, by the clock of the object storage."},
        {"parts", make_intrusive<DataTypeUInt64>(), "The number of active parts in the state."},
        {"rows", make_intrusive<DataTypeUInt64>(), "The number of rows in these parts."},
        {"bytes", make_intrusive<DataTypeUInt64>(), "The size of these parts."},
        {"detached_parts", make_intrusive<DataTypeUInt64>(), "The number of detached parts in the state."},
        {"uses_data_of", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),
            "The incarnations of other tables whose objects this table uses. After a recovery, it is the lost one."},
        {"attach_query", make_intrusive<DataTypeString>(),
            "A proposal for the `ATTACH TABLE` statement if no server has a definition of the table any more. Secrets are hidden as in "
            "`SHOW CREATE TABLE`, and the name and the settings are the ones of the replica that has written the state."},
        {"last_error", make_intrusive<DataTypeString>(), "Why the state or the statement cannot be read."},
    };
}

Block StorageSystemSharedMergeTreeRecoverable::getFilterSampleBlock() const
{
    return {{{}, make_intrusive<DataTypeString>(), "path"}};
}

void StorageSystemSharedMergeTreeRecoverable::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
{
    /// The tables do not belong to a database, so there is no smaller right to ask for.
    if (!context->getAccess()->isGranted(AccessType::SHOW_TABLES))
        return;

    const auto check_cancelled = [status = context->getProcessListElementSafe()]
    {
        if (status)
            status->checkTimeLimit(OverflowMode::THROW);
    };
    const auto path_filter = extractNameFilter(predicate, "path", context);

    SetWithMemoryTracking<String> storages;
    for (const auto & [name, disk] : context->getDisksMap())
    {
        const auto object_disk = std::dynamic_pointer_cast<DiskObjectStorage>(disk);
        if (!object_disk || object_disk->isReadOnly())
            continue;
        const auto storage = object_disk->getObjectStorage();
        if (!storages.emplace(storage->getDescription() + "\n" + storage->getObjectsNamespace() + "\n" + storage->getCommonKeyPrefix()).second)
            continue;

        for (const auto & row : Reader(name, storage, context, check_cancelled).read(path_filter))
        {
            Array uses_data_of(row.uses_data_of.begin(), row.uses_data_of.end());
            size_t i = 0;
            res_columns[i++]->insert(row.disk);
            res_columns[i++]->insert(row.path);
            res_columns[i++]->insert(row.table.incarnation);
            res_columns[i++]->insert(row.table.root_id);
            res_columns[i++]->insert(static_cast<UInt64>(row.table.created));
            res_columns[i++]->insert(static_cast<Int8>(row.state));
            res_columns[i++]->insert(row.generation);
            res_columns[i++]->insert(row.position);
            res_columns[i++]->insert(static_cast<UInt64>(row.last_write));
            res_columns[i++]->insert(row.parts);
            res_columns[i++]->insert(row.rows);
            res_columns[i++]->insert(row.bytes);
            res_columns[i++]->insert(row.detached_parts);
            res_columns[i++]->insert(std::move(uses_data_of));
            res_columns[i++]->insert(row.attach_query);
            res_columns[i++]->insert(row.last_error);
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSharedMergeTreeRecoverable) }
