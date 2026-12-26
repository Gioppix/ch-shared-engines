#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Parsers/SyncReplicaMode.h>
#include <base/types.h>

#include <ctime>
#include <unordered_set>


namespace DB
{

struct ReplicatedTableStatus;
using PartitionIdToMaxBlock = UnorderedMapWithMemoryTracking<String, Int64>;

/// What the server asks a table of the `MergeTree` family whose replicas are coordinated by Keeper,
/// whichever engine it has. Use `castStorage<IReplicatedMergeTree>` to get it from a `StoragePtr`.
class IReplicatedMergeTree
{
public:
    virtual ~IReplicatedMergeTree() = default;

    /// If `with_zk_fields` is false, the fields that need a request to Keeper are not filled.
    virtual void getStatus(ReplicatedTableStatus & res, bool with_zk_fields) = 0;

    virtual bool isTableReadOnly() const = 0;

    /// The delay of this replica relative to the current time, in seconds.
    virtual time_t getAbsoluteDelay() const = 0;

    /// Also calculates the delay relative to the best replica. Can send requests to Keeper.
    /// Throws if the table is in readonly mode.
    virtual void getReplicaDelays(time_t & out_absolute_delay, time_t & out_relative_delay) = 0;

    /// Reads what is in the log of the table now, and waits until this replica has processed it: all of it
    /// (`DEFAULT`, `STRICT`), only what changes the visible data (`LIGHTWEIGHT`), or nothing (`PULL`).
    /// Returns false on timeout.
    /// Throws if the current query is cancelled or exceeds `max_execution_time`, whatever its `timeout_overflow_mode`.
    virtual bool waitForProcessingQueue(UInt64 max_wait_milliseconds, SyncReplicaMode sync_mode, std::unordered_set<String> source_replicas) = 0;

    /// The last block of each partition that a sequentially consistent `SELECT` has to read.
    virtual PartitionIdToMaxBlock getMaxAddedBlocks() const = 0;
};

}
