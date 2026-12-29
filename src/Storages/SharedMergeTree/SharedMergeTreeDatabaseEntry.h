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
    /// With `is_report_deferred_`, the database reports the statement only when the object storage has it, see `IStorage::waitForDurability`.
    SharedMergeTreeDatabaseEntry(const ContextPtr & context, bool is_report_deferred_);

    /// Before the first commit of a statement that one replica of each shard executes. The last commit then says in the entry that this table
    /// contains the statement. Shards can have the same table, also through an `Alias`, and then `UPDATE v = v + 1` must not add twice.
    /// Returns false if the table contains the statement already. Then nothing may be changed. Throws if the table is in another Keeper cluster than
    /// the database, because one multi cannot reach both.
    static bool begin(const ZooKeeperMetadataTransactionPtr & transaction, const SharedMergeTreeSession::Joined & joined);

    /// Whether the table contains this entry of a database already: it was created from a definition with the entry, or another shard with the
    /// same table has executed it.
    static bool isContained(const ReplicatedDatabaseEntry & query, const SharedMergeTreeSession::Joined & joined);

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
    ZooKeeperMetadataTransactionPtr transaction;
    const bool is_report_deferred;
    bool has_requests = false;
    Coordination::Requests requests;
};

}
