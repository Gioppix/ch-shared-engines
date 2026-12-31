#pragma once

#include <Storages/SharedMergeTree/PartRecord.h>


namespace DB::SharedMergeTree
{

struct Attempt
{
    String type;
    Int64 created = 0;
    Extensions extensions;
};

struct Job
{
    String type;
    String uid;
    String target;
    VectorWithMemoryTracking<String> inputs;
    Int64 created = 0;
    Extensions extensions;

    /// After parsing a job, also verify the identity supplied by its path.
    void checkNode(std::string_view partition, std::string_view fence_id) const;
};

struct VoidRange : BlockRange
{
    String partition;
};

struct CrossTableMove
{
    String fence;
    String incarnation;
};

struct Mutation
{
    String id;
    String text;
};

/// All patch parts of one lightweight `UPDATE` are in one entry, so that it is visible at once and as a whole.
constexpr size_t max_parts_of_update = 1000;
/// Of the entry. The records of the parts are in the multi twice.
constexpr size_t max_bytes_of_update = 4 << 20;

struct LogEntry
{
    String type;
    String epoch;
    String id;
    Resolved resolved{};
    String replica;
    Int64 created = 0;

    VectorWithMemoryTracking<String> tokens;
    VectorWithMemoryTracking<VoidRange> void_ranges;
    std::optional<CrossTableMove> cross;
    std::optional<String> metadata;
    std::optional<String> columns;
    std::optional<Int32> metadata_version;
    /// Only in a `recovered` entry: the name of the state with which the table begins.
    std::optional<String> first;
    std::optional<Mutation> mutation;
    VectorWithMemoryTracking<String> forget_mutations;
    std::optional<String> closed;
    VectorWithMemoryTracking<RemovedPart> removed;
    VectorWithMemoryTracking<PartRecord> detached;
    VectorWithMemoryTracking<AddedPart> added;
    Extensions extensions;

    /// A detached record is addressed by uid. A live part with the same
    /// name may exist at the same time.
    bool isDetachedRemoval(const RemovedPart & part) const;
};

template <> LogEntry parseRecord<LogEntry>(std::string_view text);
/// For an entry in the object storage. The features of the table are only in the last state there, so an entry of a later version can come
/// before anybody has seen its feature. Throws `UNKNOWN_FORMAT_VERSION` for a type that this version does not know, and not that it is damaged.
LogEntry parseEntryOfDelta(std::string_view text);

/// Whether a statement has dropped or replaced the parts that this entry removes, and nothing has taken over their rows. A person can
/// have made a mistake then, so these parts are kept longer.
bool hasDroppedParts(const LogEntry & entry);

/// Whoever applies an entry or reads the live parts calls these. They throw `UNKNOWN_FORMAT_VERSION` for lightweight updates, which this
/// version does not know: it would take the rows of a patch part for ordinary ones. The codec accepts them, because an audit and the writer
/// of the recovery only copy or count them. Only a table with a feature that this version refuses should have any.
void checkCanApply(const LogEntry & entry);
void checkCanApplyPart(std::string_view part_name);

}
