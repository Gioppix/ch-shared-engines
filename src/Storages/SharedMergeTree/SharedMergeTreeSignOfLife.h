#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>
#include <Common/Logger_fwd.h>
#include <Common/Stopwatch.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <atomic>
#include <ctime>
#include <functional>
#include <memory>
#include <optional>


namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

/** Shows in the object storage that the tables of a root are in use: one of its servers writes the object `recovery_cross/<root id>/alive`
  * in each period, right after it has written to Keeper. Only its age matters. A server with the wrong Keeper configuration sees it, and
  * does not recover these tables by mistake, see "Is the old side alive?" in `RECOVERY.md`. The same server writes the next of the
  * `SharedMergeTreeMarks` then, and deletes old ones.
  *
  * A server without tables with recovery takes part where there are marks. Otherwise nobody would write any after the last such table has gone,
  * and the last one would show nothing about a Keeper that has started with an older copy.
  */
class SharedMergeTreeSignOfLife : private boost::noncopyable
{
public:
    /// `prefix` is the key prefix of the disk. Each place in the object storage needs its own sign, because a recovery sees only one.
    SharedMergeTreeSignOfLife(
        const ContextPtr & context_, String zookeeper_name_, String root_, const String & place, std::shared_ptr<SharedMergeTreeMarks> marks_,
        ObjectStoragePtr storage_, String prefix_);

    /// A table with recovery is in use.
    void begin();

    /// Does not wait. The request that is under way is the last one.
    void beginToStop() { stopped = true; }
    void stop();

    /// When a root has shown for the last time that it is in use, by the clock of the object storage. Nothing if it has left no sign, and then
    /// nobody knows. `objects` are the ones of this root, below `recovery_cross/<root id>/`.
    static std::optional<time_t> findLastSign(const SharedMergeTreeRecoveryObjects & objects);

    /// Whose turn it is. Every server looks once in a period.
    class Turn
    {
    public:
        Turn(String root_, const String & name) : root(std::move(root_)), path(root + "/alive/" + name) { }

        /// Calls `write` if nobody has done that since the last look of this server, and at its first look. If it fails, others are first for
        /// some time. Does nothing without a root: Keeper can have lost everything.
        void look(zkutil::ZooKeeper & keeper, const std::function<void()> & write);

    private:
        const String root;
        /// Its version is raised before each write.
        const String path;
        std::optional<Int32> seen_version;
        size_t looks_to_skip = 0;
    };

private:
    void run();

    const ContextPtr context;
    const String zookeeper_name;
    const String root;
    const ObjectStoragePtr storage;
    const String prefix;
    const LoggerPtr log;
    /// Only for the task.
    Turn turn;
    std::optional<Stopwatch> since_old_marks_are_removed;
    const std::shared_ptr<SharedMergeTreeMarks> marks;
    std::atomic<bool> has_recovery = false;
    std::atomic<bool> stopped = false;
    BackgroundSchedulePoolTaskHolder task;
};

}
