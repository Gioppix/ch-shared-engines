#pragma once

#include <Common/ZooKeeper/IKeeper.h>

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>

namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

/// Keeper ends the shared session on `ZOUTOFMEMORY`. Retrying once per table
/// would lose the next session too. Share a pause across all `SharedMergeTree`
/// tables of one Keeper cluster, including across session replacements.
/// `ReplicatedMergeTree` can use the same session but does not observe this pause.
class SharedMergeTreeKeeperBackoff : public std::enable_shared_from_this<SharedMergeTreeKeeperBackoff>
{
    using Ptr = std::shared_ptr<SharedMergeTreeKeeperBackoff>;
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;

public:
    /// Use the logical name from the table path, including `default`.
    static Ptr get(const String & zookeeper_name);
    static Ptr get(const zkutil::ZooKeeper & keeper);

    class Request
    {
    public:
        Request(const Request &) = delete;
        Request & operator=(const Request &) = delete;
        ~Request();

        /// When nonzero, reschedule the task and ask again then.
        UInt64 remainingPauseMs() const { return delay_ms; }

        /// Run once. Return true from the callback only for a confirmed write.
        /// A lost reply or an abandoned request lets another task go first.
        bool run(const std::function<bool()> & write);

    private:
        friend class SharedMergeTreeKeeperBackoff;
        Request(Ptr owner_, UInt64 delay_ms_, Time probe_ = {});
        void finish(bool accepted);

        Ptr owner;
        UInt64 delay_ms;
        Time probe;
    };

    /// Ask just before a create or set, even if the new value is smaller.
    /// Requests that only remove do not need a permit.
    [[nodiscard]] Request tryStart(Time now = Clock::now()) noexcept;

    /// Inserts and jobs can report a refusal without asking for a permit.
    /// The reconnect must use `tryStart`. Only a confirmed write through
    /// the first permit after a pause resets its duration.
    void reportIfRefused(Coordination::Error code, Time now = Clock::now());

private:
    SharedMergeTreeKeeperBackoff() = default;

    std::mutex mutex;
    std::chrono::seconds pause{};
    Time until{};
    bool probing = false;
};

}
