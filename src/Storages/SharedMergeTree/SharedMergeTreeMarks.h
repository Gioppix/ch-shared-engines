#pragma once

#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <optional>


namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

class SharedMergeTreeRecoveryObjects;

/** The marks show whether Keeper has started with an older copy of its data. Nothing in Keeper itself shows that.
  *
  * A mark is a number and a random id. It is announced in Keeper, in one node for each root and each place in the object storage, and then
  * written there, once. The next one can only be announced when the one before is there. So a Keeper that does not know the newest mark in the
  * object storage has lost what it had confirmed. See "If Keeper starts with an older copy of its data" in `RECOVERY.md`.
  *
  * `objects` are always the ones of the root, below `recovery_cross/<root id>/`.
  */
class SharedMergeTreeMarks : private boost::noncopyable
{
public:
    /// The place is a bucket and a key prefix, without the address: two addresses can lead to the same objects, and these have one sequence.
    SharedMergeTreeMarks(String root_, const String & bucket, const String & prefix);

    /// Announces the next mark and writes it. Does nothing if another server is faster, or without a root: Keeper can have lost everything.
    /// Throws if this Keeper is older.
    void write(zkutil::ZooKeeper & keeper, const SharedMergeTreeRecoveryObjects & objects);

    enum class Age
    {
        /// Keeper has everything that it had confirmed before the newest mark was announced.
        Current,
        Older,
        /// Nothing is proven. This can change with the next mark.
        Unknown,
    };

    struct Comparison
    {
        Age age = Age::Unknown;
        /// For everything but `Current`.
        String reason;
    };

    /// Lists the marks and reads Keeper then. `Current` counts as long as `keeper` has its session. The list may not be from before the session.
    Comparison compare(zkutil::ZooKeeper & keeper, const SharedMergeTreeRecoveryObjects & objects) const;

    const String & getPath() const { return path; }

private:
    const String root;
    const String path;
    /// The last mark that this process has announced and written. So it does not have to look whether the object is there.
    std::optional<SharedMergeTree::AnnouncedMark> written;
};

}
