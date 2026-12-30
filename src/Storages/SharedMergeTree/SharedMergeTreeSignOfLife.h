#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>
#include <Common/Logger_fwd.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <functional>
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
  * `SharedMergeTreeMarks` then.
  */
class SharedMergeTreeSignOfLife : private boost::noncopyable
{
public:
    /// `prefix` is the key prefix of the disk. Each place in the object storage needs its own sign, because a recovery sees only one.
    SharedMergeTreeSignOfLife(
        const ContextPtr & context_, String zookeeper_name_, String root_, const String & place, const String & bucket, ObjectStoragePtr storage_,
        String prefix_);

    void stop();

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
    SharedMergeTreeMarks marks;
    BackgroundSchedulePoolTaskHolder task;
};

}
