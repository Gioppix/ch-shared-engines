#include <Storages/System/StorageSystemSharedMergeTreeEpochs.h>

#include <Core/UUID.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/StorageSharedMergeTree.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/getSharedMergeTreeTables.h>
#include <Common/Hex.h>

#include <algorithm>


namespace DB
{

using State = SharedMergeTreeKeeper::ReplicaStatus::State;

ColumnsDescription StorageSystemSharedMergeTreeEpochs::getColumnsDescription()
{
    auto state = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values
    {
        {"unknown", static_cast<Int8>(State::Unknown)},
        {"active", static_cast<Int8>(State::Active)},
        {"silent", static_cast<Int8>(State::Silent)},
        {"closed", static_cast<Int8>(State::Closed)},
    });
    auto nullable = [](DataTypePtr type) { return make_intrusive<DataTypeNullable>(std::move(type)); };

    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database on this server."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table on this server."},
        {"uuid", make_intrusive<DataTypeUUID>(), "UUID of the table on this server."},
        {"replica_name", make_intrusive<DataTypeString>(), "Name of the replica in ClickHouse Keeper."},
        {"epoch", make_intrusive<DataTypeString>(), "The epoch of the replica. It gets a new one each time it joins the table, for example after a restart."},
        {"server_uuid", make_intrusive<DataTypeUUID>(), "UUID of the server of the replica, see the function `serverUUID`."},
        {"is_local", make_intrusive<DataTypeUInt8>(), "Whether this is the replica of the table in this row on this server."},
        {"state", std::move(state),
            "`active`: the replica has a session with ClickHouse Keeper. "
            "`silent`: it has none, but its epoch is open, so the data that it could read is kept. A server that does not come back stays in this state. "
            "`closed`: the server was stopped, or another replica has closed the epoch. "
            "`unknown`: see `exception`."},
        {"last_sign_time", nullable(make_intrusive<DataTypeDateTime>()),
            "The last write to ClickHouse Keeper that shows that the replica was alive. An active replica does not have to write. NULL if the epoch is closed."},
        {"applied", nullable(make_intrusive<DataTypeInt64>()),
            "The number of the last log entry that the replica has published as applied. "
            "Under writes, it does so every 30 to 60 seconds, and more often with an `old_parts_lifetime` below 8 minutes, with a mutation that is not "
            "done, or after 1,000 entries."},
        {"entries_behind", nullable(make_intrusive<DataTypeUInt64>()), "How many entries of the log come after `applied`."},
        {"entries_in_use", nullable(make_intrusive<DataTypeUInt64>()),
            "The number of applied log entries that have removed parts which the replica still uses, for example in a long query."},
        {"oldest_entry_in_use", nullable(make_intrusive<DataTypeInt64>()), "The number of the first of these entries. NULL if there is none."},
        {"unresolved_attempts", nullable(make_intrusive<DataTypeUInt64>()),
            "The number of commits of this server whose outcome is not known, because the reply of ClickHouse Keeper was lost. "
            "NULL for all other replicas, only their servers know it."},
        {"holds_cleaning", nullable(make_intrusive<DataTypeUInt8>()),
            "Whether this is the replica that has applied the fewest log entries, and the next entry waits for it. All later entries stay too. "
            "If it is 0 for all replicas, no replica holds back the cleaning of the log. NULL if it is not known. "
            "On a table with writes, 1 for a moment is normal for the slowest replica, because positions are published only now and then. "
            "A replica is only a problem if it still has 1 after three minutes, with the same `applied`. "
            "Entries in use do not count here, because each of them holds back only itself."},
        {"format_version", nullable(make_intrusive<DataTypeUInt64>()), "The latest version of the format of the table that the server of the replica supports."},
        {"last_cleaning_time", nullable(make_intrusive<DataTypeDateTime>()),
            "When the last round of cleaning without an error has ended, by the clock of its replica. The same for all replicas of the table, like the next three columns. "
            "NULL if there was none. A round begins only if there is something to clean, so on an idle table this time can be long ago."},
        {"last_cleaning_replica", make_intrusive<DataTypeString>(), "The replica that has done the last round of cleaning, with or without an error."},
        {"last_cleaning_error", make_intrusive<DataTypeString>(), "The error of that round. Empty if it had none."},
        {"last_sweep_error", make_intrusive<DataTypeString>(),
            "Why the last search for objects that belong to nobody has deleted none of them, for example because it has found too many. "
            "Empty if it had no error. The search is repeated later."},
        {"recovery_delay", nullable(make_intrusive<DataTypeUInt64>()),
            "For how many seconds the object storage already lacks an entry of the log of the table. If ClickHouse Keeper loses its data, everything since then "
            "is lost or uncertain. A bit more than `shared_merge_tree_recovery_period_seconds` is normal, and 0 means that nothing is missing. "
            "Or for how many seconds this server knows that an object of the recovery is damaged. Then the log of the server names it. "
            "The same for all replicas. NULL if the table cannot be recovered."},
        {"exception", make_intrusive<DataTypeString>(),
            "What is wrong with the records of the replica, or why ClickHouse Keeper could not be asked. "
            "In that case, the only row of the table is the replica of this server."},
    };
}

Block StorageSystemSharedMergeTreeEpochs::getFilterSampleBlock() const
{
    return getSharedMergeTreeTablesSampleBlock();
}

void StorageSystemSharedMergeTreeEpochs::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
{
    const auto query_status = context->getProcessListElement();
    for (const auto & selected : getSharedMergeTreeTables(context, predicate))
    {
        if (query_status)
            query_status->checkTimeLimit();

        /// NOLINT(storage-cast): these are already resolved storages.
        const auto & table = dynamic_cast<const StorageSharedMergeTree &>(*selected.storage);
        const auto status = table.getEpochsStatus();
        for (const auto & replica : status.replicas)
        {
            const bool is_local = !status.exception.empty() || replica.epoch == status.local_epoch;
            const auto & position = replica.position;

            size_t i = 0;
            res_columns[i++]->insert(selected.database);
            res_columns[i++]->insert(selected.table);
            res_columns[i++]->insert(selected.uuid);
            res_columns[i++]->insert(replica.replica);
            res_columns[i++]->insert(replica.epoch);
            /// The records have the bytes in another order than the text of a `UUID`.
            res_columns[i++]->insert(replica.server.empty() ? UUIDHelpers::Nil : UUID(unhexUInt<UInt128>(replica.server.data())));
            res_columns[i++]->insert(is_local);
            res_columns[i++]->insert(static_cast<Int8>(replica.state));
            res_columns[i++]->insert(replica.last_sign_time ? Field(static_cast<UInt64>(replica.last_sign_time / 1000)) : Field());
            res_columns[i++]->insert(position ? Field(position->applied) : Field());
            res_columns[i++]->insert(position && status.log_head
                ? Field(static_cast<UInt64>(std::max<Int64>(0, *status.log_head - position->applied))) : Field());
            res_columns[i++]->insert(position ? Field(static_cast<UInt64>(position->in_use.size())) : Field());
            res_columns[i++]->insert(position && !position->in_use.empty() ? Field(std::ranges::min(position->in_use)) : Field());
            res_columns[i++]->insert(is_local && status.exception.empty() ? Field(static_cast<UInt64>(status.unresolved)) : Field());
            res_columns[i++]->insert(replica.holds_cleaning ? Field(static_cast<UInt64>(*replica.holds_cleaning)) : Field());
            res_columns[i++]->insert(replica.supported_layout ? Field(*replica.supported_layout) : Field());
            const auto & cleaning = status.last_cleaning;
            res_columns[i++]->insert(cleaning && cleaning->finished ? Field(static_cast<UInt64>(*cleaning->finished)) : Field());
            res_columns[i++]->insert(cleaning ? cleaning->replica : "");
            res_columns[i++]->insert(cleaning && cleaning->error ? *cleaning->error : "");
            res_columns[i++]->insert(cleaning && cleaning->sweep_error ? *cleaning->sweep_error : "");
            res_columns[i++]->insert(status.recovery_delay ? Field(*status.recovery_delay) : Field());
            res_columns[i++]->insert(status.exception.empty() ? replica.exception : status.exception);
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemSharedMergeTreeEpochs) }
