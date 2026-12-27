#include <Storages/System/StorageSystemSharedMergeTreeDropped.h>

#include <Access/ContextAccess.h>
#include <Core/ServerSettings.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTablesCleaner.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <algorithm>


namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsString shared_merge_tree_root_path;
}

namespace
{

constexpr size_t tables_in_one_read = 100;

enum class State : int8_t
{
    Unknown = 0,
    RemovingRecords = 1,
    DeletingObjects = 2,
};

}

ColumnsDescription StorageSystemSharedMergeTreeDropped::getColumnsDescription()
{
    auto state = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values
    {
        {"unknown", static_cast<Int8>(State::Unknown)},
        {"removing records", static_cast<Int8>(State::RemovingRecords)},
        {"deleting objects", static_cast<Int8>(State::DeletingObjects)},
    });

    return ColumnsDescription
    {
        {"zookeeper_name", make_intrusive<DataTypeString>(), "Name of the ClickHouse Keeper with the registry, `default` or an auxiliary one."},
        {"path", make_intrusive<DataTypeString>(), "The path that the table had in ClickHouse Keeper. Another table can be there by now."},
        {"incarnation", make_intrusive<DataTypeString>(), "The identity of the dropped table. It is a part of the names of its objects."},
        {"drop_time", make_intrusive<DataTypeDateTime>(), "When the last replica was dropped, by the clock of ClickHouse Keeper."},
        {"state", std::move(state),
            "`removing records`: the drop has not finished in ClickHouse Keeper, and the path cannot be used yet. "
            "`deleting objects`: only the objects are left. They are deleted after `shared_merge_tree_dropped_tables_lifetime`, "
            "and the row disappears after seven more of these periods, but not before one day has passed. "
            "`unknown`: the registration cannot be read, see `last_error`."},
        {"endpoint", make_intrusive<DataTypeString>(), "The object storage with the data. Only servers with a disk for the same endpoint, bucket and prefix delete it."},
        {"bucket", make_intrusive<DataTypeString>(), "The bucket with the data."},
        {"prefix", make_intrusive<DataTypeString>(), "The prefix of all objects of the disk."},
        {"last_error", make_intrusive<DataTypeString>(),
            "Why this server could not go on when it has tried for the last time. Other servers can have another reason, or none."},
    };
}

void StorageSystemSharedMergeTreeDropped::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// The tables do not belong to a database any more, so there is no smaller right to ask for.
    if (!context->getAccess()->isGranted(AccessType::SHOW_TABLES))
        return;

    const auto & cleaner = SharedMergeTreeDroppedTablesCleaner::instance();
    const String root = context->getServerSettings()[ServerSetting::shared_merge_tree_root_path];
    Strings names = cleaner.getZooKeeperNames(root);
    const String default_name(zkutil::DEFAULT_ZOOKEEPER_NAME);
    if (context->hasZooKeeper() && std::ranges::find(names, default_name) == names.end())
        names.push_back(default_name);

    for (const auto & name : names)
    {
        auto component_guard = Coordination::setCurrentComponent("StorageSystemSharedMergeTreeDropped::fillData");
        const auto keeper = context->getDefaultOrAuxiliaryZooKeeper(name);
        Strings incarnations;
        const auto code = keeper->tryGetChildren(SharedMergeTreeDroppedTable::listPath(root), incarnations);
        /// No table was ever created.
        if (code == Coordination::Error::ZNONODE)
            continue;
        if (code != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(code, SharedMergeTreeDroppedTable::listPath(root));

        for (size_t start = 0; start < incarnations.size(); start += tables_in_one_read)
        {
            const size_t count = std::min(tables_in_one_read, incarnations.size() - start);
            Strings paths;
            for (size_t row = 0; row < count; ++row)
                paths.push_back(SharedMergeTreeDroppedTable::listPath(root) + "/" + incarnations[start + row]);
            auto nodes = keeper->tryGet(paths);

            VectorWithMemoryTracking<SharedMergeTree::RegistryEntry> registries(count);
            Strings errors(count);
            Strings records;
            for (size_t row = 0; row < count; ++row)
            {
                if (nodes[row].error != Coordination::Error::ZOK && nodes[row].error != Coordination::Error::ZNONODE)
                    throw Coordination::Exception::fromPath(nodes[row].error, paths[row]);
                try
                {
                    if (nodes[row].error == Coordination::Error::ZOK)
                        registries[row] = SharedMergeTree::parseRecord<SharedMergeTree::RegistryEntry>(nodes[row].data);
                }
                catch (const Exception & e)
                {
                    errors[row] = e.message();
                }
                /// The first path stands for a table whose own one is not known, its state is not shown.
                records.push_back(registries[row].table_path.empty()
                    ? paths[row] : registries[row].table_path + "/dropping-" + incarnations[start + row]);
            }
            auto left = keeper->exists(records);

            for (size_t row = 0; row < count; ++row)
            {
                /// Another server has just finished with it.
                if (nodes[row].error == Coordination::Error::ZNONODE)
                    continue;
                const auto & incarnation = incarnations[start + row];
                const auto & registry = registries[row];
                State state = State::Unknown;
                if (!registry.table_path.empty())
                    state = left[row].error == Coordination::Error::ZOK ? State::RemovingRecords : State::DeletingObjects;

                size_t i = 0;
                res_columns[i++]->insert(name);
                res_columns[i++]->insert(registry.table_path);
                res_columns[i++]->insert(incarnation);
                res_columns[i++]->insert(static_cast<UInt64>(nodes[row].stat.ctime / 1000));
                res_columns[i++]->insert(static_cast<Int8>(state));
                res_columns[i++]->insert(registry.endpoint);
                res_columns[i++]->insert(registry.bucket);
                res_columns[i++]->insert(registry.prefix);
                res_columns[i++]->insert(errors[row].empty() ? cleaner.getLastError(name, root, incarnation) : errors[row]);
            }
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSharedMergeTreeDropped) }
