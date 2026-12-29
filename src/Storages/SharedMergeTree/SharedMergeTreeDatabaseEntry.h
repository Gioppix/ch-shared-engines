#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/ZooKeeper/IKeeper.h>

namespace DB
{

class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

/// The entry in the log of a `Replicated` database from which a statement comes. The multi that makes the statement effective also marks the
/// entry as executed. Otherwise a server that dies between the two would leave an entry that another replica executes again. See
/// "`Replicated` databases" in `ARCHITECTURE.md`. For a statement without such an entry, nothing here has an effect.
class SharedMergeTreeDatabaseEntry
{
public:
    using TableReplica = std::optional<SharedMergeTree::DatabaseReplica>;

    /// `table_replica_` is this server in the `Replicated` database that contains the table, or nothing. It can be another database than the one
    /// of the entry if the statement came through an `Alias`.
    /// With `is_report_deferred_`, the database reports the statement only when the object storage has it, see `IStorage::waitForDurability`.
    SharedMergeTreeDatabaseEntry(const ContextPtr & context, const TableReplica & table_replica_, bool is_report_deferred_);

    /// Throws if the table is in another Keeper cluster than the database, because one multi cannot reach both. And if replicas of several shards
    /// of the database are in this table: each shard would execute the statement, so `UPDATE v = v + 1` would add twice. A table outside of the
    /// database does not know from which shards its statements come, so there the database must not have several.
    ///
    /// The server that got the statement can belong to a shard with a table of its own. Then the statement is in the log already, and the queues
    /// of the shards that share a table must not stand still there for ever. So this returns the other shards, for which this one executes it too.
    static Strings checkTable(const ZooKeeperMetadataTransactionPtr & transaction, const TableReplica & table_replica,
        const SharedMergeTreeSession::Joined & joined);

    /// Takes the operations of the database for the last commit of the statement.
    static void takeRequests(ZooKeeperMetadataTransaction & transaction, const Strings & other_shards, bool is_report_deferred,
        Coordination::Requests & requests);

    /// Whether one of the shards whose replicas are in this table has executed a query. It can be in the log from before the second shard has
    /// joined the table. That one must not execute it again, and its queue must not stand still there for ever.
    static bool isExecutedByAnyShard(const ReplicatedDatabaseEntry & query, const TableReplica & table_replica,
        const SharedMergeTreeSession::Joined & joined);

    /// The database has a copy of the definition of each of its tables for its new replicas. The replica that got the statement changes it for
    /// all shards. It is the first one, so nobody else can put an older definition there later.
    bool needsDefinition() const;
    void setDefinition(const String & table_name, const String & definition);

    /// They go to the end of the commit. They are the same for each attempt, because a commit that was refused is sent again with them.
    const Coordination::Requests & getRequests(const SharedMergeTreeSession::Joined & joined);

    /// After the commit. Reports the statement to the database, which would otherwise wait with all later entries for the end of the statement,
    /// for example until a mutation is done. Returns false if nobody waits for this execution, because it only repeats a statement that
    /// another server has accepted.
    bool finish() const;

private:
    ZooKeeperMetadataTransactionPtr transaction;
    const TableReplica table_replica;
    const bool is_report_deferred;
    bool has_requests = false;
    Coordination::Requests requests;
};

}
