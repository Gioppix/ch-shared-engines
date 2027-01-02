#pragma once

#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <ctime>
#include <optional>


namespace DB
{

/// A table that was dropped, and its objects are still there.
struct DroppedTableInObjectStorage
{
    enum class State : int8_t
    {
        /// See `reason`.
        Stays = 0,
        CanBeReleased = 1,
        /// The cleaner of dropped tables looks after it now.
        Released = 2,
    };

    String path;
    String incarnation;
    /// The root that has dropped it.
    String root_id;
    /// By the clock of the object storage. Nothing if nobody knows.
    std::optional<time_t> drop_time;
    /// When the root has shown for the last time that it is in use.
    std::optional<time_t> last_sign_time;
    /// Of the active parts at the end. Nothing if this cannot be read. Nobody needs it to delete the table.
    std::optional<UInt64> rows;
    std::optional<UInt64> bytes;
    State state = State::Stays;
    String reason;
};

/// `SYSTEM RELEASE DROPPED TABLES`: finds the tables that were dropped under a Keeper that is lost. Only that one knew that their objects have to
/// be deleted. If `only_show` is false, they are registered in this Keeper, and then the cleaner of dropped tables deletes them after the
/// usual lifetime, and not before the other root has been silent for days. See "Tables that were dropped before the loss" in `RECOVERY.md`.
/// Deletes nothing itself, and can be repeated.
VectorWithMemoryTracking<DroppedTableInObjectStorage> releaseDroppedTables(const ContextPtr & context, const String & disk_name, bool only_show);

}
