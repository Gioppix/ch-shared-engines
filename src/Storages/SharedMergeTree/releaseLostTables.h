#pragma once

#include <base/types.h>

#include <functional>


namespace zkutil
{
    class ZooKeeper;
}

namespace DB
{

class SharedMergeTreeKeeper;
class SharedMergeTreeRecoveryObjects;

/// `SYSTEM RELEASE LOST TABLE`: registers the tables that this one has replaced as dropped, so that the cleaner deletes after the usual
/// lifetime what this one does not use. `marker_czxid` is the one of the marker of this table. Can be repeated. Returns how many of them
/// still have objects.
size_t releaseLostTables(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, Int64 marker_czxid,
    const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects);

}
