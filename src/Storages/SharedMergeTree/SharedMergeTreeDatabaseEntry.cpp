#include <Storages/SharedMergeTree/SharedMergeTreeDatabaseEntry.h>

#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

SharedMergeTreeDatabaseEntry::SharedMergeTreeDatabaseEntry(const ContextPtr & context, bool is_report_deferred_)
    : transaction(context->getZooKeeperMetadataTransaction()), is_report_deferred(is_report_deferred_)
{
}

void SharedMergeTreeDatabaseEntry::checkTable(const ZooKeeperMetadataTransactionPtr & transaction, const SharedMergeTreeSession::Joined & joined)
{
    if (!transaction || transaction->isExecuted())
        return;
    const auto & database_cluster = transaction->getZooKeeper()->getArgs().zookeeper_name;
    const auto & table_cluster = joined.keeper->getArgs().zookeeper_name;
    if (database_cluster != table_cluster)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The table is in the Keeper cluster '{}', but its Replicated database is in '{}', so the statement cannot be one transaction",
            table_cluster, database_cluster);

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
    const ReplicatedDatabaseEntry & query, const SharedMergeTreeSession::Joined & joined)
{
    const auto shards_path = zkutil::joinZooKeeperPath(
        query.zookeeper_path, "log", DDLTaskBase::getLogEntryName(static_cast<UInt32>(query.number)), "shards");
    for (const auto & [_, replica] : joined.table->readDatabaseReplicas(*joined.keeper))
        if (replica.path == query.zookeeper_path
            && joined.keeper->exists(zkutil::joinZooKeeperPath(shards_path, replica.shard, "executed")))
            return true;
    return false;
}

bool SharedMergeTreeDatabaseEntry::needsDefinition() const
{
    return transaction && transaction->isInitialQuery();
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
        checkTable(transaction, joined);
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
