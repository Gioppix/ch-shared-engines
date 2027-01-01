#pragma once

#include <Storages/SharedMergeTree/Records.h>


namespace DB::SharedMergeTree
{

/// The small records of `RECOVERY.md` that decide something. Each object is written once, and whoever comes later reads what was decided.
/// Compare only the keys that decide: whoever has written the record can be of a later version, and have added others.

/// `generation-<generation>`: how a generation ended.
struct GenerationEnd
{
    /// `closed` by a recovery, or `disabled` by the table.
    String decision;
    Extensions extensions;

    bool operator==(const GenerationEnd &) const = default;
};

/// `start-<generation>`: the state that a generation starts with.
struct GenerationStart
{
    /// The name of one candidate.
    String first;
    Extensions extensions;

    bool operator==(const GenerationStart &) const = default;
};

/// In `recovery_index`, the name is the incarnation.
struct RecoveryIndexEntry
{
    /// In Keeper.
    String table_path;
    Extensions extensions;

    bool operator==(const RecoveryIndexEntry &) const = default;
};

inline constexpr auto incarnation_end_name = "end";

/// `end`: how an incarnation ended.
struct IncarnationEnd
{
    /// `dropped` or `successor`.
    String decision;
    /// Of the side that has decided.
    String root_id;
    /// The incarnation of the successor.
    std::optional<String> successor;
    Extensions extensions;

    bool operator==(const IncarnationEnd &) const = default;
};

inline constexpr auto after_drop_name = "after-drop";

/// `after-drop`: whether a table that was dropped can still come back. Only if `end` says `dropped`. The cleaner writes it before it deletes
/// the first object, so nobody brings back a table without its data.
struct AfterDrop
{
    /// `deleted` or `successor`.
    String decision;
    /// Of the side that has decided.
    String root_id;
    /// The incarnation of the successor.
    std::optional<String> successor;
    Extensions extensions;

    bool operator==(const AfterDrop &) const = default;
};

/// `attempt-<incarnation>`: somebody has tried to recover this table as that incarnation.
struct RecoveryAttempt
{
    /// Of the side that has tried it.
    String root_id;
    Extensions extensions;

    bool operator==(const RecoveryAttempt &) const = default;
};

/// `mark-<number>` in `recovery_cross/<root id>/`: Keeper has announced this number with this id, see "If Keeper starts with an older copy of
/// its data" in `RECOVERY.md`.
struct Mark
{
    /// Random, because an older copy of Keeper announces the same numbers again.
    String id;
    Extensions extensions;

    bool operator==(const Mark &) const = default;
};

/// The node `<root>/marks/<place>`: the last mark that was announced for this place in the object storage.
struct AnnouncedMark
{
    UInt64 number = 0;
    String id;
    /// Of the mark before, which the object storage has. Only the first one has none.
    std::optional<String> previous_id;
    Extensions extensions;

    bool operator==(const AnnouncedMark &) const = default;
};

/// `predecessors`: all incarnations before this one. The last one is the direct predecessor.
struct Predecessors
{
    struct Predecessor
    {
        String incarnation;
        String root_id;
        UInt64 shards = 0;

        bool operator==(const Predecessor &) const = default;
    };

    VectorWithMemoryTracking<Predecessor> predecessors;
    Extensions extensions;

    bool operator==(const Predecessors &) const = default;
};

/// `first-<generation>-<position>-<id>` or `base-<generation>-<position>-<id>`: the name of an object with a state of the table.
struct StateName
{
    bool is_first = false;
    UInt64 generation = 0;
    Int64 position = 0;
    String id;

    static StateName parse(std::string_view text);
    String toString() const;

    bool operator==(const StateName &) const = default;
};

/// Of the directory in `recovery_index` that has an object for each table that has ever had this path in Keeper.
String getRecoveryIndexName(const String & table_path);
/// The object has the records of the parts with this segment in the state. The name says which state it belongs to, so nobody has to know
/// the state to see that the segment is not needed any more.
String getSegmentName(const StateName & state, UInt64 number);
/// The entries of the log after `from`.
String getDeltaName(UInt64 generation, Int64 from);
String getGenerationEndName(UInt64 generation);
String getGenerationStartName(UInt64 generation);
String getMarkName(UInt64 number);
/// The number, or nothing if the name is not one of a mark.
std::optional<UInt64> tryParseMarkName(std::string_view name);
/// The object contains a `RecoveryAttempt`.
String getRecoveryAttemptName(const String & incarnation);
/// The incarnation, or nothing if the name is not one of an attempt.
std::optional<String> tryParseRecoveryAttemptName(std::string_view name);

/// What an object in `recovery/<incarnation>/` means for whoever cleans up the dropped table.
enum class RecoveryObjectKind
{
    /// `table`. Every table has it, also without recovery.
    Table,
    /// `end`, `after-drop`, `start-...` and `generation-...` are never deleted.
    Decision,
    /// The states and the log: `first-...`, `base-...`, `segment-...` and `delta-...`. Also a `scratch-...` that was left behind.
    Chain,
    /// `predecessors` and `attempt-...`: parts of this table can belong to another incarnation, too, or the other way round.
    Relative,
    /// Written by another version, or by somebody else.
    Unknown,
};

RecoveryObjectKind getRecoveryObjectKind(std::string_view name);

}
