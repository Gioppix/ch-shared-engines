#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>

#include <Databases/DatabaseReplicated.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

SharedMergeTreeDatabaseEntry::SharedMergeTreeDatabaseEntry(
    const ContextPtr & context, const String & table_database_path_, bool is_report_deferred_)
    : transaction(context->getZooKeeperMetadataTransaction()), table_database_path(table_database_path_), is_report_deferred(is_report_deferred_)
{
}

void SharedMergeTreeDatabaseEntry::checkTable(
    const ZooKeeperMetadataTransactionPtr & transaction, const String & table_database_path, const SharedMergeTreeSession::Joined & joined)
{
    if (!transaction || transaction->isExecuted())
        return;
    const auto & database_cluster = transaction->getZooKeeper()->getArgs().zookeeper_name;
    const auto & table_cluster = joined.keeper->getArgs().zookeeper_name;
    if (database_cluster != table_cluster)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The table is in the Keeper cluster '{}', but its Replicated database is in '{}', so the statement cannot be one transaction",
            table_cluster, database_cluster);

    if (const auto database_path = transaction->getDatabaseZooKeeperPath(); database_path != table_database_path)
    {
        /// The entry is in the log already. A shard that is added later begins after it, or this sees the shard.
        joined.keeper->sync(database_path);
        SetWithMemoryTracking<String> shards;
        for (const auto & name : joined.keeper->getChildren(zkutil::joinZooKeeperPath(database_path, "replicas")))
            shards.insert(DatabaseReplicated::parseFullReplicaName(name).first);
        if (shards.size() > 1)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The table at {} is not in the Replicated database at {}, which has {} shards. Each of them would execute this statement, so if "
                "they lead to the same table, it would be changed more than once. Execute the statement on the table itself and not through "
                "this database",
                joined.table->tablePath(), database_path, shards.size());
        return;
    }

    /// A replica executes a statement only after it has joined the table, so of two shards at least one sees the other here.
    const auto & table_path = joined.table->tablePath();
    joined.keeper->sync(table_path);
    const auto members = joined.table->readDatabaseReplicas(*joined.keeper);
    const std::pair<const String, SharedMergeTree::DatabaseReplica> * first = nullptr;
    for (const auto & member : members)
    {
        if (member.second.path != transaction->getDatabaseZooKeeperPath())
            continue;
        if (!first)
            first = &member;
        if (member.second.shard != first->second.shard)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The replicas '{}' and '{}' of the table at {} belong to the shards '{}' and '{}' of the Replicated database. Each shard would "
                "execute this statement, so it would change the table more than once. Every shard needs a table with a path of its own, for example "
                "with the macro {{shard}}. If the configuration of a server has a macro `shard`, that one is used and not the shard of the database",
                first->first, member.first, table_path, first->second.shard, member.second.shard);
    }
}

bool SharedMergeTreeDatabaseEntry::isExecutedByAnyShard(
    const ReplicatedDatabaseEntry & query, const String & table_database_path, const SharedMergeTreeSession::Joined & joined)
{
    const auto shards_path = zkutil::joinZooKeeperPath(
        query.zookeeper_path, "log", DDLTaskBase::getLogEntryName(static_cast<UInt32>(query.number)), "shards");
    Strings shards;
    if (query.zookeeper_path == table_database_path)
    {
        for (const auto & [_, replica] : joined.table->readDatabaseReplicas(*joined.keeper))
            if (replica.path == query.zookeeper_path)
                shards.push_back(replica.shard);
    }
    else
        /// As in `checkTable`: nobody knows which shards lead to this table, so the first one counts for all.
        joined.keeper->tryGetChildren(shards_path, shards);
    return std::ranges::any_of(shards, [&](const auto & shard)
    {
        return joined.keeper->exists(zkutil::joinZooKeeperPath(shards_path, shard, "executed"));
    });
}

bool SharedMergeTreeDatabaseEntry::needsDefinition() const
{
    return transaction && transaction->isInitialQuery() && transaction->getDatabaseZooKeeperPath() == table_database_path;
}

void SharedMergeTreeDatabaseEntry::setDefinition(const String & table_name, const String & definition)
{
    requests.push_back(zkutil::makeSetRequest(
        zkutil::joinZooKeeperPath(transaction->getDatabaseZooKeeperPath(), "metadata", escapeForFileName(table_name)), definition, -1));
}

const Coordination::Requests & SharedMergeTreeDatabaseEntry::getRequests(const SharedMergeTreeSession::Joined & joined)
{
    if (transaction && !has_requests)
    {
        checkTable(transaction, table_database_path, joined);
        if (is_report_deferred)
            transaction->moveOpsBeforeReportTo(requests);
        else
            transaction->moveOpsTo(requests);
        has_requests = true;
    }
    return requests;
}

bool SharedMergeTreeDatabaseEntry::finish() const
{
    if (!transaction)
        return true;
    if (!transaction->isInitialQuery())
        return false;
    transaction->reportBeforeEnd();
    return true;
}

}
