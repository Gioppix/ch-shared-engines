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
            "and the row disappears after seven more of these periods. "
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

        Strings paths;
        for (const auto & incarnation : incarnations)
            paths.push_back(SharedMergeTreeDroppedTable::listPath(root) + "/" + incarnation);
        auto nodes = keeper->tryGet(paths);
        for (size_t row = 0; row < incarnations.size(); ++row)
        {
            if (nodes[row].error == Coordination::Error::ZNONODE)
                continue;
            if (nodes[row].error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(nodes[row].error, paths[row]);

            SharedMergeTree::RegistryEntry registry;
            State state = State::Unknown;
            String error = cleaner.getLastError(name, root, incarnations[row]);
            try
            {
                registry = SharedMergeTree::parseRecord<SharedMergeTree::RegistryEntry>(nodes[row].data);
            }
            catch (const Exception & e)
            {
                error = e.message();
            }
            if (!registry.table_path.empty())
                state = keeper->exists(registry.table_path + "/dropping-" + incarnations[row]) ? State::RemovingRecords : State::DeletingObjects;

            size_t i = 0;
            res_columns[i++]->insert(name);
            res_columns[i++]->insert(registry.table_path);
            res_columns[i++]->insert(incarnations[row]);
            res_columns[i++]->insert(static_cast<UInt64>(nodes[row].stat.ctime / 1000));
            res_columns[i++]->insert(static_cast<Int8>(state));
            res_columns[i++]->insert(registry.endpoint);
            res_columns[i++]->insert(registry.bucket);
            res_columns[i++]->insert(registry.prefix);
            res_columns[i++]->insert(error);
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSharedMergeTreeDropped) }
