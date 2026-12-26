#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>

#include <algorithm>
#include <base/scope_guard.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

using namespace std::chrono_literals;

SharedMergeTreeKeeperBackoff::Ptr SharedMergeTreeKeeperBackoff::forConfig(const String & config_name)
{
    static std::mutex clusters_mutex;
    static MapWithMemoryTracking<String, Ptr> clusters;
    std::lock_guard lock(clusters_mutex);
    auto & cluster = clusters[config_name];
    if (!cluster)
        cluster.reset(new SharedMergeTreeKeeperBackoff);
    return cluster;
}

SharedMergeTreeKeeperBackoff::Ptr SharedMergeTreeKeeperBackoff::get(const String & zookeeper_name)
{
    return forConfig(zookeeper_name == zkutil::DEFAULT_ZOOKEEPER_NAME ? "zookeeper" : "auxiliary_zookeepers." + zookeeper_name);
}

SharedMergeTreeKeeperBackoff::Ptr SharedMergeTreeKeeperBackoff::get(const zkutil::ZooKeeper & keeper)
{
    return forConfig(keeper.getArgs().zookeeper_name);
}

void SharedMergeTreeKeeperBackoff::reportIfRefused(Coordination::Error code, Time now)
{
    if (code != Coordination::Error::ZOUTOFMEMORY)
        return;
    std::lock_guard lock(mutex);
    /// Many tables may report the same loss of the shared session.
    if (now < until)
        return;
    pause = std::clamp(pause * 2, 1s, 60s);
    until = now + pause;
}

SharedMergeTreeKeeperBackoff::Request SharedMergeTreeKeeperBackoff::tryStart(Time now) noexcept
{
    std::unique_lock lock(mutex, std::try_to_lock);
    if (!lock)
        return Request(shared_from_this(), 1);
    if (now < until)
        return Request(shared_from_this(), std::chrono::ceil<std::chrono::milliseconds>(until - now).count());
    if (pause == 0s)
        return Request(shared_from_this(), 0);
    if (probing)
        return Request(shared_from_this(), 1000);
    probing = true;
    return Request(shared_from_this(), 0, until);
}

SharedMergeTreeKeeperBackoff::Request::Request(Ptr owner_, UInt64 delay_ms_, Time probe_)
    : owner(std::move(owner_)), delay_ms(delay_ms_), probe(probe_)
{
}

SharedMergeTreeKeeperBackoff::Request::~Request()
{
    finish(false);
}

void SharedMergeTreeKeeperBackoff::Request::finish(bool accepted)
{
    if (owner && probe != Time{})
    {
        std::lock_guard lock(owner->mutex);
        owner->probing = false;
        /// A delayed success must not shorten a newer pause.
        if (accepted && owner->until == probe)
        {
            owner->pause = 0s;
            owner->until = {};
        }
    }
    owner.reset();
}

bool SharedMergeTreeKeeperBackoff::Request::run(const std::function<bool()> & write)
{
    if (!owner || delay_ms)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No permission for a SharedMergeTree Keeper write");
    bool accepted = false;
    SCOPE_EXIT({ finish(accepted); });
    try
    {
        accepted = write();
        return accepted;
    }
    catch (const Coordination::Exception & e)
    {
        owner->reportIfRefused(e.code);
        throw;
    }
}

}
