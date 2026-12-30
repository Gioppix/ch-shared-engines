#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/ZooKeeper/IKeeper.h>

namespace DB
{

struct OnClusterEntry;
class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

/// The entry in the log of a `Replicated` database from which a statement comes. The multi that makes the statement effective also marks the
/// entry as executed. Otherwise a server that dies between the two would leave an entry that another replica executes again. See
/// "`Replicated` databases" in `ARCHITECTURE.md`. An entry in the queue of `ON CLUSTER` is marked in the same way. For a statement without an
/// entry, nothing here has an effect.
class SharedMergeTreeDatabaseEntry
{
public:
    /// With `is_report_deferred_`, the database reports the statement only when the object storage has it, see `IStorage::waitForDurability`.
    SharedMergeTreeDatabaseEntry(const ContextPtr & context, bool is_report_deferred_);

    /// Before the first commit of a statement that one replica of each shard executes. The last commit then says in the entry that this table
    /// contains the statement. Shards can have the same table, also through an `Alias`, and then `UPDATE v = v + 1` must not add twice.
    /// Returns false if the table contains the statement already. Then nothing may be changed. Throws if the table is in another Keeper cluster than
    /// the entry, because one multi cannot reach both.
    static bool begin(const ContextPtr & context, const SharedMergeTreeSession::Joined & joined);

    /// Whether the table contains this entry already: it was created from a definition with the entry, or another server has executed it.
    static bool isContained(const DistributedQueryEntry & query, const SharedMergeTreeSession::Joined & joined);

    /// What each commit of a statement with `ON CLUSTER` has in its multi. The last one marks the entry as executed in this table. The ones before
    /// check that no other server has done that, because it does not wait for this one if the session has ended in the meantime.
    static Coordination::Requests makeRequestsOnCluster(const OnClusterEntry & entry, const String & incarnation, bool is_last);

    /// For a statement with `ON CLUSTER` that has found nothing to change, so it has no commit. Another server must not execute it later either,
    /// because it would change what was added since. Does nothing without `ON CLUSTER`.
    static void markWithoutCommit(const std::shared_ptr<const OnClusterEntry> & on_cluster_entry, const SharedMergeTreeSession & session);

    /// For a statement with several commits that must not be executed again from its beginning.
    static void checkIsNotOnCluster(const ContextPtr & context, const String & what);

    /// Changes the copy of the definition that the database has for its new replicas. Only the replica that got the statement does that, for all
    /// shards. It is the first one, so nobody else can put an older definition there later.
    void setDefinition(const String & table_name, const String & definition);

    /// They go to the end of the commit. They are the same for each attempt, because a commit that was refused is sent again with them.
    const Coordination::Requests & getRequests(const SharedMergeTreeSession::Joined & joined);

    /// After the commit. Reports the statement to the database, which would otherwise wait with all later entries for the end of the statement,
    /// for example until a mutation is done. Returns false if nobody waits for this execution, because it only repeats a statement that
    /// another server has accepted.
    bool finish() const;

private:
    static bool begin(
        const ZooKeeperMetadataTransactionPtr & transaction, const std::shared_ptr<const OnClusterEntry> & on_cluster_entry,
        const SharedMergeTreeSession::Joined & joined);

    ZooKeeperMetadataTransactionPtr transaction;
    std::shared_ptr<const OnClusterEntry> on_cluster_entry;
    const bool is_report_deferred;
    bool has_requests = false;
    Coordination::Requests requests;
};

}
