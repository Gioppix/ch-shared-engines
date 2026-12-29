#pragma once

#include <base/types.h>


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

/// What a table says about a query in the log of its database that one replica of each shard executes.
enum class ReplicatedQueryState : uint8_t
{
    /// The engine does not know it.
    NotTracked,
    /// The table was created from a definition that contains the query, so nobody may execute it in the table.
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
