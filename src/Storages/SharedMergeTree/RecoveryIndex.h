#pragma once

#include <Storages/SharedMergeTree/Records.h>
#include <Common/MapWithMemoryTracking.h>

#include <functional>


namespace DB
{
class SharedMergeTreeRecoveryObjects;
}

namespace DB::SharedMergeTree
{

struct RecoveryIndex
{
    /// Real incarnations without an end. The generation and its log still have to be checked before a recovery.
    MapWithMemoryTracking<String, TableObject> current;
    /// An attempt can have an index entry before its predecessor has decided.
    MapWithMemoryTracking<String, TableObject> attempts;
};

/// The index is by the hash of the path. A recovery writes an entry before handing the path over to its successor,
/// so a listing can show both, or only the predecessor even though the handover has succeeded by now.
RecoveryIndex readRecoveryIndex(
    const String & table_path,
    const SharedMergeTreeRecoveryObjects & index,
    const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects,
    const std::function<void()> & check_cancelled);

}
