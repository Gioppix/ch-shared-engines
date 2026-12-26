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

SharedMergeTreeKeeperBackoff::Ptr SharedMergeTreeKeeperBackoff::get(const String & zookeeper_name)
{
    static std::mutex clusters_mutex;
    static MapWithMemoryTracking<String, Ptr> clusters;
    std::lock_guard lock(clusters_mutex);
    auto & cluster = clusters[zookeeper_name];
    if (!cluster)
        cluster.reset(new SharedMergeTreeKeeperBackoff);
    return cluster;
}

SharedMergeTreeKeeperBackoff::Ptr SharedMergeTreeKeeperBackoff::get(const zkutil::ZooKeeper & keeper)
{
    /// Only auxiliary sessions have a separate logical name. The default
    /// session can come from `zookeeper`, `keeper` or `keeper_server`.
    constexpr std::string_view prefix = "auxiliary_zookeepers.";
    const auto & config_name = keeper.getArgs().zookeeper_name;
    if (config_name.starts_with(prefix))
        return get(config_name.substr(prefix.size()));
    return get(String(zkutil::DEFAULT_ZOOKEEPER_NAME));
}

void SharedMergeTreeKeeperBackoff::reportIfRefused(Coordination::Error code, Time now)
{
    reportIfRefused(Write::Growing, code, now);
}

void SharedMergeTreeKeeperBackoff::reportIfRefused(Write write, Coordination::Error code, Time now)
{
    if (code != Coordination::Error::ZOUTOFMEMORY)
        return;
    std::lock_guard lock(mutex);
    if (write == Write::SignOfLife)
        signs_refused = true;
    /// Many tables may report the same loss of the shared session.
    if (now < until)
        return;
    pause = std::clamp(pause * 2, 1s, 60s);
    until = now + pause;
}

SharedMergeTreeKeeperBackoff::Request SharedMergeTreeKeeperBackoff::tryStart(Time now) noexcept
{
    return tryStart(Write::Growing, now);
}

SharedMergeTreeKeeperBackoff::Request SharedMergeTreeKeeperBackoff::tryStartSign(Time now) noexcept
{
    return tryStart(Write::SignOfLife, now);
}

SharedMergeTreeKeeperBackoff::Request SharedMergeTreeKeeperBackoff::tryStart(Write write, Time now) noexcept
{
    std::unique_lock lock(mutex, std::try_to_lock);
    if (!lock)
        return Request(shared_from_this(), write, 1);
    if (write == Write::SignOfLife && !signs_refused)
        return Request(shared_from_this(), write, 0);
    if (now < until)
        return Request(shared_from_this(), write, std::chrono::ceil<std::chrono::milliseconds>(until - now).count());
    if (write == Write::Growing && pause == 0s)
        return Request(shared_from_this(), write, 0);
    if (probing)
        return Request(shared_from_this(), write, 1000);
    probing = true;
    return Request(shared_from_this(), write, 0, until);
}

SharedMergeTreeKeeperBackoff::Request::Request(Ptr owner_, Write write_, UInt64 delay_ms_, std::optional<Time> probe_)
    : owner(std::move(owner_)), write(write_), delay_ms(delay_ms_), probe(probe_)
{
}

SharedMergeTreeKeeperBackoff::Request::~Request()
{
    finish(false);
}

void SharedMergeTreeKeeperBackoff::Request::finish(bool accepted)
{
    if (owner && probe)
    {
        std::lock_guard lock(owner->mutex);
        owner->probing = false;
        /// A delayed success must not shorten a newer pause.
        if (accepted && owner->until == *probe)
        {
            if (write == Write::SignOfLife)
                owner->signs_refused = false;
            else
            {
                owner->pause = 0s;
                owner->until = {};
            }
        }
    }
    owner.reset();
}

bool SharedMergeTreeKeeperBackoff::Request::run(const std::function<bool()> & send)
{
    if (!owner || delay_ms)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No permission for a SharedMergeTree Keeper write");
    bool accepted = false;
    SCOPE_EXIT({ finish(accepted); });
    try
    {
        accepted = send();
        return accepted;
    }
    catch (const Coordination::Exception & e)
    {
        owner->reportIfRefused(write, e.code, Clock::now());
        throw;
    }
}

}
