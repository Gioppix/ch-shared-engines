#pragma once

#include <base/types.h>

#include <variant>


namespace DB
{

/// A position in the log of a `Replicated` database.
struct ReplicatedDatabaseEntry
{
    /// Of the database in Keeper.
    String zookeeper_path;
    /// Of `max_log_ptr` there. The log of a database that was created again at the same path starts from the beginning, so its entries must not be
    /// compared with older ones.
    Int64 czxid = 0;
    UInt64 number = 0;
};

/// An entry in the queue of `ON CLUSTER`.
struct OnClusterEntry
{
    String zookeeper_name;
    String path;
};

/// From where a server gets a query that one replica of each shard executes.
using DistributedQueryEntry = std::variant<ReplicatedDatabaseEntry, OnClusterEntry>;

/// What a table says about such a query.
enum class ReplicatedQueryState : uint8_t
{
    /// The engine does not know it.
    NotTracked,
    /// The table was created from a definition that contains the query, or somebody has executed it, so nobody may execute it in the table.
    Contained,
    /// One replica of the shard has to execute it, or the shard never gets the change.
    Needed,
    /// Keeper cannot be asked at the moment.
    Unknown,
};

/// For messages about lost queries. It is better to write one too many.
inline bool canBeNeeded(ReplicatedQueryState state)
{
    return state == ReplicatedQueryState::Needed || state == ReplicatedQueryState::Unknown;
}

}
