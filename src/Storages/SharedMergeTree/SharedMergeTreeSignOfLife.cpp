#include <Storages/SharedMergeTree/SharedMergeTreeSignOfLife.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// A recovery waits for ten of them, so another server has enough time to take over.
constexpr UInt64 period_ms = 30'000;
constexpr size_t looks_to_skip_after_error = 2;
constexpr UInt64 period_of_old_marks_ms = 5 * 60 * 1000;
constexpr auto sign_name = "alive";

}

void SharedMergeTreeSignOfLife::Turn::look(zkutil::ZooKeeper & keeper, const std::function<void()> & write)
{
    if (looks_to_skip)
    {
        --looks_to_skip;
        return;
    }

    Coordination::Stat stat;
    if (!keeper.exists(path, &stat))
    {
        /// A root without its id is neither free nor usable. Nobody could create or recover a table in it.
        for (const auto & node : {root + "/alive", path})
        {
            const Coordination::Requests ops{
                zkutil::makeCheckRequest(root + "/id", -1), zkutil::makeCreateRequest(node, "", zkutil::CreateMode::Persistent)};
            Coordination::Responses responses;
            const auto code = keeper.tryMulti(ops, responses);
            if (code == Coordination::Error::ZNONODE)
                return;
            if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS)
                throw Coordination::Exception::fromPath(code, node);
        }
        stat = {};
    }
    else if (seen_version && *seen_version != stat.version)
    {
        seen_version = stat.version;
        return;
    }
    const auto code = keeper.trySet(path, "", stat.version);
    if (code == Coordination::Error::ZBADVERSION)
        return;
    if (code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(code, path);
    seen_version = stat.version + 1;

    try
    {
        write();
    }
    catch (...)
    {
        looks_to_skip = looks_to_skip_after_error;
        throw;
    }
}

std::optional<time_t> SharedMergeTreeSignOfLife::findLastSign(const SharedMergeTreeRecoveryObjects & objects)
{
    std::optional<time_t> result;
    for (const auto & object : objects.listWithTimes())
    {
        if (object.name != sign_name && !SharedMergeTree::tryParseMarkName(object.name))
            continue;
        if (!object.last_modified)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The object storage does not say when the object {} was written", object.name);
        result = std::max(result.value_or(0), object.last_modified);
    }
    return result;
}

SharedMergeTreeSignOfLife::SharedMergeTreeSignOfLife(
    const ContextPtr & context_, String zookeeper_name_, String root_, const String & place, std::shared_ptr<SharedMergeTreeMarks> marks_,
    ObjectStoragePtr storage_, String prefix_)
    : context(context_->getGlobalContext())
    , zookeeper_name(std::move(zookeeper_name_))
    , root(std::move(root_))
    , storage(std::move(storage_))
    , prefix(std::move(prefix_))
    , log(getLogger("SharedMergeTreeSignOfLife"))
    , turn(root, sipHash128String(place))
    , marks(std::move(marks_))
{
    task = context->getSchedulePool()->createTask(StorageID::createEmpty(), "SharedMergeTreeSignOfLife", [this] { run(); });
    task->activateAndSchedule();
}

void SharedMergeTreeSignOfLife::begin()
{
    /// A recovery of these tables must not wait a period for the first sign.
    if (!has_recovery.exchange(true))
        task->schedule();
}

void SharedMergeTreeSignOfLife::stop()
{
    beginToStop();
    task->deactivate();
}

void SharedMergeTreeSignOfLife::run()
{
    auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeSignOfLife::run");
    if (stopped)
        return;
    /// Otherwise the server could not stop for as long as the object storage does not answer.
    const auto check = [this]
    {
        if (stopped)
            throw Exception(ErrorCodes::ABORTED, "The server is shutting down");
    };
    try
    {
        const ThreadGroupSwitcher switcher(
            SharedMergeTreeRecovery::makeStoppableGroup(context, check), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);
        const auto keeper = context->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
        const auto write = [&]
        {
            const auto root_id = SharedMergeTree::parseRecord<SharedMergeTree::RootID>(keeper->get(root + "/id")).root_id;
            const SharedMergeTreeRecoveryObjects objects(
                storage, fmt::format("{}recovery_cross/{}/", prefix, root_id), context->getReadSettings(), context->getWriteSettings());
            objects.touch(sign_name);
            if (const auto evidence = marks->write(keeper, objects))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "{}", *evidence);
            if (since_old_marks_are_removed && since_old_marks_are_removed->elapsedMilliseconds() < period_of_old_marks_ms)
                return;
            if (marks->compare(keeper, objects).age == SharedMergeTreeMarks::Age::Current)
            {
                marks->removeOld(objects);
                since_old_marks_are_removed.emplace();
            }
        };
        /// Without recovery, the object storage need not support conditional writes. If there are marks, it does.
        if (has_recovery || marks->areAnnounced(*keeper))
            turn.look(*keeper, write);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot show in the object storage that the tables are in use, another server or the next attempt can");
    }
    task->scheduleAfter(period_ms);
}

}
