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

/// Who may delete the objects of an incarnation and release the references to them, see "Who may delete" in `RECOVERY.md`. At any time this
/// is one root at most. Only objects that are never deleted decide, so the answer does not depend on what was cleaned up already.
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
};

/// Has to be called after the last read from Keeper that decides what is deleted. Throws if anything does not fit together.
RecoveryRight findRecoveryRight(
    const String & incarnation, const String & root_id, const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects);

/// Whether an incarnation that is no table any more needs the objects of others no more, so that whoever cleans those can release the
/// references that it held. `is_registered`: it is in `<root>/dropped_tables`. The answer never goes back to false.
bool hasGivenUpReferences(
    const String & incarnation, bool is_registered, const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects);

}
