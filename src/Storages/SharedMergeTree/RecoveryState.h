#pragma once

#include <Storages/SharedMergeTree/LogEntry.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <limits>


namespace DB::SharedMergeTree
{

/// `delta-<generation>-<from>`: the entries of the log after `from`, byte by byte as they are in Keeper.
struct Delta
{
    struct Entry
    {
        Int64 number = 0;
        String text;
    };

    /// The `id` of the entry `from`.
    String from_id;
    /// Without gaps, and never empty.
    VectorWithMemoryTracking<Entry> entries;
    Extensions extensions;
};

/// `segment-<generation>-<position>-<id>-<number>`, with the generation, the position and the id of the state that it belongs to: the records of parts. They are all that is left of them after a loss of Keeper.
struct Segment
{
    VectorWithMemoryTracking<AddedPart> parts;
    Extensions extensions;
};

/// `base-<generation>-<position>-<id>` and `first-<generation>-<position>-<id>`: everything that the log up to `position` says about the
/// table, except the records of the parts.
struct TableState
{
    /// A part whose record is in no segment yet. Such a state cannot be written.
    static constexpr UInt64 no_segment = std::numeric_limits<UInt64>::max();

    struct Partition
    {
        String id;
        /// The highest block number that any entry has shown.
        Int64 last_block = 0;
    };

    struct Part
    {
        String name;
        String uid;
        /// The number in the name of the segment.
        UInt64 segment = no_segment;
    };

    struct DeduplicationToken
    {
        String hash;
        /// The inserted part, also after it was merged.
        String name;
        String uid;
        Int64 block = 0;
    };

    struct EpochState
    {
        String epoch;
        /// `open` or `closed`.
        String state;
        /// Every insert with a lower counter is in the state, or it will never be committed.
        UInt64 mark = 0;
    };

    String incarnation;
    /// All features of `T/format`. A server that does not know one of them must not recover the table.
    VectorWithMemoryTracking<String> features;
    UInt64 generation = 0;
    Int64 position = -1;
    /// Of the entry at `position`.
    String id;
    Int32 metadata_version = 0;
    String metadata;
    String columns;
    /// A proposal for the operator if all definitions of the table are lost: the `CREATE` statement of the replica that has written this,
    /// without secrets. Nothing depends on it.
    std::optional<String> definition;
    /// Only in the first state of a recovery: when and by whom it was written. Entry 0 of the new log takes both from here, and its author
    /// from `id`, so that every server that builds the table writes the same. The author is an epoch that never joins.
    std::optional<Int64> created;
    std::optional<String> replica;
    UInt64 next_mutation = 0;
    /// The metadata version of the last `ALTER` with a mutation.
    std::optional<Int32> altered;
    /// The value of `replicated_deduplication_window` of the replica that has written this. The setting is not the same everywhere, and
    /// whoever repeats the calculation needs it.
    UInt64 token_window = 0;

    VectorWithMemoryTracking<Mutation> mutations;
    VectorWithMemoryTracking<Partition> partitions;
    /// How many there are. No other state uses them.
    UInt64 segments = 0;
    VectorWithMemoryTracking<Part> parts;
    VectorWithMemoryTracking<Part> detached;
    /// In the order of the log.
    VectorWithMemoryTracking<DeduplicationToken> tokens;
    VectorWithMemoryTracking<EpochState> epochs;
    /// The uids of committed inserts at or above the mark of their epoch.
    VectorWithMemoryTracking<String> committed;
    Extensions extensions;
};

template <> Delta parseRecord<Delta>(std::string_view text);
template <> String serializeRecord<Delta>(const Delta & record);
template <> Segment parseRecord<Segment>(std::string_view text);

struct FoldedState
{
    TableState state;
    /// Of the parts without a segment.
    VectorWithMemoryTracking<PartRecord> records;
};

struct StateSize
{
    UInt64 rows = 0;
    UInt64 bytes = 0;
};

/// The size of the active parts. Every part needs its record in `records`.
StateSize getSizeOfActiveParts(const FoldedState & state);

/// Applies entries of the log to a state. The result depends on nothing else, so everybody who folds the same entries gets the same state,
/// and it can be compared with Keeper.
class StateFold
{
public:
    /// Without entries, `state` is the one before the first entry of a table.
    StateFold(TableState state_, UInt64 token_window);

    /// The next entry. Throws if it does not fit to the state.
    void apply(Int64 number, const LogEntry & entry);

    FoldedState finish() &&;

private:
    struct Location
    {
        /// The uid of a live part, the name of a detached one.
        String other;
        UInt64 segment = TableState::no_segment;
    };

    struct LiveToken
    {
        TableState::DeduplicationToken token;
        String partition;
    };

    struct EpochInfo
    {
        bool closed = false;
        UInt64 mark = 0;
        SetWithMemoryTracking<UInt64> committed;
    };

    void applyEpochs(const LogEntry & entry);
    void applyParts(const LogEntry & entry);
    void applyTokens(const LogEntry & entry);
    void applySchema(const LogEntry & entry);
    void applyBlocks(const LogEntry & entry);

    void addToken(TableState::DeduplicationToken token);
    void raiseBlock(const String & partition, Int64 block);

    /// The members that are below in another form are empty here.
    TableState state;

    MapWithMemoryTracking<String, Location> parts;
    MapWithMemoryTracking<String, Location> detached;
    UnorderedMapWithMemoryTracking<String, PartRecord> records;
    /// By the order in which they were added.
    MapWithMemoryTracking<UInt64, LiveToken> tokens;
    UnorderedMapWithMemoryTracking<String, UInt64> token_orders;
    UInt64 next_token_order = 0;
    MapWithMemoryTracking<String, EpochInfo> epochs;
    MapWithMemoryTracking<String, Int64> partitions;
    MapWithMemoryTracking<String, String> mutations;
};

}
