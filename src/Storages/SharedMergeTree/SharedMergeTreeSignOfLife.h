#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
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
  * does not recover these tables by mistake, see "Is the old side alive?" in `RECOVERY.md`.
  */
class SharedMergeTreeSignOfLife : private boost::noncopyable
{
public:
    /// `prefix` is the key prefix of the disk. Each place in the object storage needs its own sign, because a recovery sees only one.
    SharedMergeTreeSignOfLife(
        const ContextPtr & context_, String zookeeper_name_, String root_, const String & place, ObjectStoragePtr storage_, String prefix_);

    void stop();

    /// Whose turn it is. Every server looks once in a period.
    class Turn
    {
    public:
        explicit Turn(String path_) : path(std::move(path_)) { }

        /// Calls `write` if nobody has done that since the last look of this server. If it fails, others are first for some time.
        void look(zkutil::ZooKeeper & keeper, const std::function<void()> & write);

    private:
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
    BackgroundSchedulePoolTaskHolder task;
};

}
