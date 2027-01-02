#pragma once

#include <base/types.h>

#include <functional>
#include <optional>


namespace DB
{
class SharedMergeTreeRecoveryObjects;
}

namespace DB::SharedMergeTree
{

/// What was decided about an incarnation, by `end` and, if that says `dropped`, by `after-drop`. Both are never deleted.
struct IncarnationDecision
{
    /// The side that has decided last.
    String root_id;
    std::optional<String> successor;
    /// The side that has dropped the table, also if it came back as the successor after that.
    std::optional<String> dropped_by;
    /// The table was dropped, and nobody can bring it back.
    bool is_deleted = false;

    /// Otherwise it was dropped, and somebody can still bring it back as another incarnation.
    bool isFinal() const { return successor || is_deleted; }
};

/// Nothing if the incarnation is a table, or can become one.
std::optional<IncarnationDecision> readDecision(const String & incarnation, const SharedMergeTreeRecoveryObjects & objects);

/// Who may delete the objects of an incarnation and release the references to them, see "Who may delete" in `RECOVERY.md`. At any time this
/// is one root at most, until nobody can need them any more: then it is every root. Only objects that are never deleted decide, so the answer
/// does not depend on what was cleaned up already.
struct RecoveryRight
{
    /// Why this root may not. Empty if it may.
    String obstacle;
    /// The table that goes on with this one, if it was recovered.
    std::optional<String> successor;
    /// Somebody has begun to recover a table as this incarnation, and another one was faster or the table was dropped.
    bool is_lost_attempt = false;
    /// The table was dropped, and nobody can bring it back any more.
    bool is_deleted = false;
    /// The one that goes on with this table in the end, or this one itself. Nobody if that was dropped, and cannot be brought back any more.
    /// Its objects can only go if Keeper knows this one: a Keeper that has started with an older copy of its data has the same `root id`,
    /// but not the references of the tables that are newer.
    std::optional<String> last_incarnation;
    /// The side that has made the last decision about this incarnation or about its successors. Empty without a decision.
    String owner;
    /// The last one was dropped.
    bool is_last_dropped = false;
    /// Another root has dropped this incarnation, and it can still come back. So this root may not delete anything. But if the other one is gone,
    /// this one may decide in its place that nobody brings the table back.
    bool is_dropped_by_another_root = false;
};

/// Has to be called after the last read from Keeper that decides what is deleted. Throws if anything does not fit together.
RecoveryRight findRecoveryRight(
    const String & incarnation, const String & root_id, const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects);

/// Whether an incarnation that is no table any more needs the objects of others no more, so that whoever cleans those can release the
/// references that it held. `is_registered`: it is in `<root>/dropped_tables`. The answer never goes back to false.
bool hasGivenUpReferences(
    const String & incarnation, bool is_registered, const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects);

}
