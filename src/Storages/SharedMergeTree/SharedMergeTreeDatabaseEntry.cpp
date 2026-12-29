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

void SharedMergeTreeDatabaseEntry::checkKeeper(const ZooKeeperMetadataTransactionPtr & transaction, const zkutil::ZooKeeper & keeper)
{
    if (!transaction || transaction->isExecuted())
        return;
    const auto & database_cluster = transaction->getZooKeeper()->getArgs().zookeeper_name;
    const auto & table_cluster = keeper.getArgs().zookeeper_name;
    if (database_cluster != table_cluster)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The table is in the Keeper cluster '{}', but its Replicated database is in '{}', so the statement cannot be one transaction",
            table_cluster, database_cluster);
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

const Coordination::Requests & SharedMergeTreeDatabaseEntry::getRequests(const zkutil::ZooKeeper & keeper)
{
    if (transaction && !has_requests)
    {
        checkKeeper(transaction, keeper);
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
