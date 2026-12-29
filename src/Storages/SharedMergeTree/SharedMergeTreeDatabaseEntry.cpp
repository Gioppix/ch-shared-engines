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
    extern const int UNFINISHED;
}

SharedMergeTreeDatabaseEntry::SharedMergeTreeDatabaseEntry(const ContextPtr & context, bool is_report_deferred_)
    : transaction(context->getZooKeeperMetadataTransaction()), is_report_deferred(is_report_deferred_)
{
}

bool SharedMergeTreeDatabaseEntry::begin(const ZooKeeperMetadataTransactionPtr & transaction, const SharedMergeTreeSession::Joined & joined)
{
    if (!transaction || transaction->isExecuted())
        return true;
    const auto & database_cluster = transaction->getZooKeeper()->getArgs().zookeeper_name;
    const auto & table_cluster = joined.keeper->getArgs().zookeeper_name;
    if (database_cluster != table_cluster)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The table is in the Keeper cluster '{}', but its Replicated database is in '{}', so the statement cannot be one transaction",
            table_cluster, database_cluster);
    /// The initial query is newer than all definitions, and nobody else knows it before its commit.
    if (!transaction->isInitialQuery() && isContained(transaction->getEntryOfDefinition(), joined))
        return false;
    transaction->markAsExecutedInTable(joined.table->getMarker().incarnation);
    return true;
}

bool SharedMergeTreeDatabaseEntry::isContained(const ReplicatedDatabaseEntry & query, const SharedMergeTreeSession::Joined & joined)
{
    /// The table can be newer than the query, although this replica has executed an old `CREATE`: another one was faster, and it had a newer
    /// definition.
    const auto & created = joined.table->getMarker().database_entry;
    if (created && created->zookeeper_path == query.zookeeper_path && created->czxid == query.czxid && query.number <= created->number)
        return true;
    const auto entry_path = zkutil::joinZooKeeperPath(
        query.zookeeper_path, "log", DDLTaskBase::getLogEntryName(static_cast<UInt32>(query.number)));
    return joined.keeper->exists(ZooKeeperMetadataTransaction::getExecutedTablePath(entry_path, joined.table->getMarker().incarnation));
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
        /// A statement looks at its beginning too, but another shard can have been faster since. The next attempt finds nothing to do.
        if (!begin(transaction, joined))
            throw Exception(ErrorCodes::UNFINISHED, "Another shard has executed the statement of the database in the meantime");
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
