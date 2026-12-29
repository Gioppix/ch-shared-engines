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

static constexpr std::string_view not_needed_on_cluster
    = "ON CLUSTER is not needed for it, because all replicas of the table share the data. Run it on one server of each shard";

SharedMergeTreeDatabaseEntry::SharedMergeTreeDatabaseEntry(const ContextPtr & context, bool is_report_deferred_)
    : transaction(context->getZooKeeperMetadataTransaction()), on_cluster_entry(context->getOnClusterEntry()), is_report_deferred(is_report_deferred_)
{
}

bool SharedMergeTreeDatabaseEntry::begin(const ContextPtr & context, const SharedMergeTreeSession::Joined & joined)
{
    return begin(context->getZooKeeperMetadataTransaction(), context->getOnClusterEntry(), joined);
}

bool SharedMergeTreeDatabaseEntry::begin(
    const ZooKeeperMetadataTransactionPtr & transaction, const std::shared_ptr<const OnClusterEntry> & on_cluster_entry,
    const SharedMergeTreeSession::Joined & joined)
{
    const auto & table_cluster = joined.keeper->getArgs().zookeeper_name;
    if (on_cluster_entry)
    {
        if (on_cluster_entry->zookeeper_name != table_cluster)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The table is in the Keeper cluster '{}', but the queue of ON CLUSTER is in '{}', so a server that dies could make another one "
                "execute the statement again. {}",
                table_cluster, on_cluster_entry->zookeeper_name, not_needed_on_cluster);
        return !isContained(*on_cluster_entry, joined);
    }

    if (!transaction || transaction->isExecuted())
        return true;
    const auto & database_cluster = transaction->getZooKeeper()->getArgs().zookeeper_name;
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

bool SharedMergeTreeDatabaseEntry::isContained(const DistributedQueryEntry & query, const SharedMergeTreeSession::Joined & joined)
{
    const auto & marker = joined.table->getMarker();
    String entry_path;
    if (const auto * on_cluster = std::get_if<OnClusterEntry>(&query))
    {
        /// Such a statement is refused.
        if (on_cluster->zookeeper_name != joined.keeper->getArgs().zookeeper_name)
            return false;
        entry_path = on_cluster->path;
    }
    else
    {
        const auto & entry = std::get<ReplicatedDatabaseEntry>(query);
        /// The table can be newer than the query, although this replica has executed an old `CREATE`: another one was faster, and it had a newer
        /// definition.
        const auto & created = marker.database_entry;
        if (created && created->zookeeper_path == entry.zookeeper_path && created->czxid == entry.czxid && entry.number <= created->number)
            return true;
        entry_path = zkutil::joinZooKeeperPath(entry.zookeeper_path, "log", DDLTaskBase::getLogEntryName(static_cast<UInt32>(entry.number)));
    }
    return joined.keeper->exists(ZooKeeperMetadataTransaction::getExecutedTablePath(entry_path, marker.incarnation));
}

Coordination::Requests SharedMergeTreeDatabaseEntry::makeRequestsOnCluster(const OnClusterEntry & entry, const String & incarnation, bool is_last)
{
    /// The queue deletes old entries, also while a server is frozen that executes one, and with the entry its mark. It removes this node first.
    Coordination::Requests requests{zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(entry.path, "active"), -1)};
    if (is_last)
        std::ranges::move(ZooKeeperMetadataTransaction::makeExecutedTableRequests(entry.path, incarnation), std::back_inserter(requests));
    else
        requests.push_back(zkutil::makeCheckRequest(
            ZooKeeperMetadataTransaction::getExecutedTablePath(entry.path, incarnation), -1, /*not_exists=*/ true));
    return requests;
}

void SharedMergeTreeDatabaseEntry::markWithoutCommit(
    const std::shared_ptr<const OnClusterEntry> & on_cluster_entry, const SharedMergeTreeSession & session)
{
    if (!on_cluster_entry)
        return;
    const auto joined = session.getJoined();
    const auto requests = makeRequestsOnCluster(*on_cluster_entry, joined->table->getMarker().incarnation, /*is_last=*/ true);
    Coordination::Responses responses;
    const auto code = joined->keeper->tryMulti(requests, responses);
    /// An earlier attempt or another server was faster.
    if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
        throw Coordination::Exception::fromPath(code, on_cluster_entry->path);
}

void SharedMergeTreeDatabaseEntry::checkIsNotOnCluster(const ContextPtr & context, const String & what)
{
    if (context->getOnClusterEntry())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} cannot be executed ON CLUSTER, because it has several commits. If the server dies between them, another one would begin again. {}",
            what, not_needed_on_cluster);
}

void SharedMergeTreeDatabaseEntry::setDefinition(const String & table_name, const String & definition)
{
    requests.push_back(zkutil::makeSetRequest(
        zkutil::joinZooKeeperPath(transaction->getDatabaseZooKeeperPath(), "metadata", escapeForFileName(table_name)), definition, -1));
}

const Coordination::Requests & SharedMergeTreeDatabaseEntry::getRequests(const SharedMergeTreeSession::Joined & joined)
{
    if ((transaction || on_cluster_entry) && !has_requests)
    {
        /// A statement looks at its beginning too, but another server can have been faster since. The next attempt finds nothing to do.
        if (!begin(transaction, on_cluster_entry, joined))
            throw Exception(ErrorCodes::UNFINISHED, "Another server has executed the statement in the meantime");
        if (on_cluster_entry)
            requests = makeRequestsOnCluster(*on_cluster_entry, joined.table->getMarker().incarnation, /*is_last=*/ true);
        else if (is_report_deferred)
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
