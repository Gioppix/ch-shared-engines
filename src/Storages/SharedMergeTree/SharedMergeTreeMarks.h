#pragma once

#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Common/Stopwatch.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <ctime>
#include <functional>
#include <memory>
#include <mutex>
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
  * object storage has lost what it had confirmed. And one that has announced the newest mark itself, in a session that goes on, has not.
  * See "If Keeper starts with an older copy of its data" in `RECOVERY.md`.
  *
  * `objects` are always the ones of the root, below `recovery_cross/<root id>/`. All threads can use one instance.
  */
class SharedMergeTreeMarks : private boost::noncopyable
{
public:
    using KeeperPtr = std::shared_ptr<zkutil::ZooKeeper>;

    /// The place is a bucket and a key prefix, without the address: two addresses can lead to the same objects, and these have one sequence.
    SharedMergeTreeMarks(String root_, const String & bucket, const String & prefix);

    /// Announces the next mark and writes it. Does nothing if another server is faster, or without a root: Keeper can have lost everything.
    /// Returns the evidence if this Keeper is older.
    std::optional<String> write(const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects);

    enum class Age
    {
        /// Proven: Keeper has everything that it had confirmed before the newest mark was announced.
        Current,
        Older,
        /// There has never been a mark in this place.
        NoMarks,
        /// Nothing is proven. This can change with the next mark.
        Unknown,
    };

    struct Comparison
    {
        Age age = Age::Unknown;
        /// For everything but `Current`.
        String reason;
        /// When the newest mark was written, by the clock of the object storage. Only for `Current`.
        std::optional<time_t> time;
    };

    /// Counts as long as the session of `keeper` goes on.
    Comparison compare(const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects);
    /// The same, but the last answer of this session counts for some minutes.
    Comparison compareSometimes(const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects);
    /// For a statement: does not wait until somebody writes the next mark, but writes one. Without marks, it writes the first one only if
    /// `has_to_begin`.
    Comparison compareAtOnce(
        const KeeperPtr & keeper, const SharedMergeTreeRecoveryObjects & objects, bool has_to_begin, const std::function<void()> & check_cancelled);

    /// Whether objects may be deleted in this place. Returns the reason if not. A table without recovery needs no proof if there are no marks.
    static std::optional<String> findObstacle(const Comparison & comparison, bool has_recovery);

    /// Whether this place has marks, as far as Keeper knows.
    bool areAnnounced(zkutil::ZooKeeper & keeper) const;

    /// Only after `compare` has proven that Keeper is not older. Keeps some of the last ones.
    void removeOld(const SharedMergeTreeRecoveryObjects & objects) const;

    const String & getPath() const { return path; }

private:
    /// Before the first look in a session, because the node of Keeper can lag behind the one of the last session. With a number that is too small, a
    /// mark from before the session would prove something.
    void syncNewSession(const KeeperPtr & keeper);
    /// The number that the node has now, or 0. Returns the one that it had at the first look in this session.
    UInt64 rememberFirstNumber(const KeeperPtr & keeper, UInt64 number);
    Comparison remember(const KeeperPtr & keeper, Comparison comparison);

    const String root;
    const String path;

    struct Session
    {
        /// Not its id. The counter of the ids belongs to the data of Keeper, so an older one gives them out again.
        std::weak_ptr<zkutil::ZooKeeper> keeper;
        UInt64 first_number = 0;
        std::optional<Comparison> last{};
        Stopwatch watch{};
    };

    std::mutex mutex;
    Session session;
    /// The last mark that this process has seen both in Keeper and in the object storage. So it does not have to write that one again.
    std::optional<SharedMergeTree::AnnouncedMark> seen;
};

}
