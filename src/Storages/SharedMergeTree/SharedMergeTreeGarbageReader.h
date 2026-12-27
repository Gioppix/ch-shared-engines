#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeSession.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>


namespace DB
{

/** The parts that were removed from a table and whose objects can still exist, for `system.shared_merge_tree_garbage`.
  * Reads the records in batches, the oldest entries of the log first, so a query with a `LIMIT` needs only a few requests.
  *
  * This is only for people. It takes no lease, and not all of it is read at the same moment, so it proves nothing, and nothing may be
  * deleted because of it. The proof is in `SharedMergeTreeKeeper::findGarbage`.
  */
class SharedMergeTreeGarbageReader
{
public:
    /// Of several reasons, the first one in this order.
    enum class State : uint8_t
    {
        /// The record is damaged.
        Unknown = 0,
        Deleting = 1,
        WaitsForReplicas = 2,
        WaitsForRecovery = 3,
        WaitsForReferences = 4,
        WaitsForAge = 5,
        Ready = 6,
    };

    /// How long removed parts are kept by the settings of the table on this server, in milliseconds.
    struct Lifetimes
    {
        Int64 parts;
        Int64 dropped_parts;
    };

    struct Row
    {
        SharedMergeTree::RemovedPart part{};
        /// The entry of the log that has removed the part. Nothing for a `retired` record: its entry is gone.
        std::optional<Int64> entry{};
        /// When the entry or the `retired` record was written, in milliseconds by the clock of Keeper.
        Int64 remove_time = 0;
        State state = State::Unknown;
        Strings waits_for{};
        UInt64 references = 0;
        /// Only for `WaitsForAge`, in milliseconds.
        std::optional<Int64> ready_time{};
        String exception{};
    };
    using Rows = VectorWithMemoryTracking<Row>;

    SharedMergeTreeGarbageReader(SharedMergeTreeSession::JoinedPtr joined_, Lifetimes lifetimes_);

    /// Returns nothing after the last record. A batch can be empty, because most entries of the log have removed nothing.
    std::optional<Rows> readBatch();

private:
    /// An open epoch. Its replica can still use the parts of an entry that it has not passed.
    struct Replica
    {
        String name;
        /// Nothing if it cannot be read. Then nobody knows what the replica needs.
        std::optional<SharedMergeTree::Position> position;
        String exception;
    };

    void start();
    Rows readEntries();
    Rows readRetired();
    void readReferences(Rows & rows) const;
    void findState(Row & row, bool is_dropped) const;

    const SharedMergeTreeSession::JoinedPtr joined;
    const Lifetimes lifetimes;

    bool is_started = false;
    VectorWithMemoryTracking<Int64> entries;
    size_t next_entry = 0;
    Strings retired;
    size_t next_retired = 0;

    VectorWithMemoryTracking<Replica> replicas;
    /// Nothing if recovery is off.
    std::optional<Int64> recovery_position;
    UnorderedSetWithMemoryTracking<String> being_deleted;
};

}
