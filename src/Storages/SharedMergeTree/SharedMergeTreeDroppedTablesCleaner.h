#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Types.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <atomic>
#include <compare>
#include <memory>
#include <mutex>


namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

class SharedMergeTreeDroppedTable;
class SharedMergeTreeMarks;
class SharedMergeTreeSignOfLife;

/** Deletes the objects of `SharedMergeTree` tables that all replicas have dropped, after `shared_merge_tree_dropped_tables_lifetime`.
  *
  * Not a part of a table, because the last table of a server can be the dropped one. There is one task for each registry in Keeper
  * and each place in object storage that a table of this server uses or has used since the start. It also looks after tables that
  * other servers have dropped, and finishes a drop whose server has died.
  */
class SharedMergeTreeDroppedTablesCleaner : private boost::noncopyable
{
public:
    struct Location
    {
        String zookeeper_name;
        String root;
        /// As in the registration of a table.
        String endpoint;
        String bucket;
        String prefix;

        auto operator<=>(const Location &) const = default;
    };

    static SharedMergeTreeDroppedTablesCleaner & instance();
    ~SharedMergeTreeDroppedTablesCleaner();

    /// Called for each table that starts. What it starts goes on until the server stops.
    void add(const ContextPtr & context, const Location & location, const ObjectStoragePtr & object_storage);
    /// The same for each table with recovery, as soon as it is in use.
    void addSignOfLife(const ContextPtr & context, const Location & location, const ObjectStoragePtr & object_storage);
    /// Each deletion needs them, whether they are in use there or not. The endpoint does not matter.
    std::shared_ptr<SharedMergeTreeMarks> getMarks(Location location);
    /// After a table was dropped.
    void wakeup();
    void shutdown();

    /// The server setting, in seconds.
    static void setLifetime(UInt64 seconds);
    static UInt64 getLifetime();

    /// Where the tables of this server with this registry have it.
    Strings getZooKeeperNames(const String & root) const;
    /// Why this server could not finish with a dropped table when it has tried for the last time. Empty if there is no reason.
    String getLastError(const String & zookeeper_name, const String & root, const String & incarnation) const;

private:
    class Worker;

    mutable std::mutex mutex;
    bool is_shut_down = false;
    MapWithMemoryTracking<Location, std::shared_ptr<Worker>> workers;
    MapWithMemoryTracking<Location, std::shared_ptr<SharedMergeTreeSignOfLife>> signs_of_life;
    MapWithMemoryTracking<Location, std::shared_ptr<SharedMergeTreeMarks>> marks;

    std::shared_ptr<SharedMergeTreeMarks> getMarksLocked(Location location);
    std::shared_ptr<SharedMergeTreeSignOfLife> getSignOfLifeLocked(
        const ContextPtr & context, const Location & location, const ObjectStoragePtr & object_storage);
};

}
