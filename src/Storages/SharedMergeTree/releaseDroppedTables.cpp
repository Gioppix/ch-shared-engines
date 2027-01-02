#include <Storages/SharedMergeTree/releaseDroppedTables.h>

#include <Core/ServerSettings.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Storages/SharedMergeTree/RecordValidation.h>
#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryRight.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>
#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTablesCleaner.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSignOfLife.h>
#include <Storages/SharedMergeTree/getRegistryLocation.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/logger_useful.h>
#include <Common/threadPoolCallbackRunner.h>

#include <filesystem>


namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsString shared_merge_tree_root_path;
}

namespace FailPoints
{
    extern const char smt_another_root_is_silent[];
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
}

using namespace SharedMergeTree;

namespace
{

/// As for a recovery, see "Is the old side alive?" in `RECOVERY.md`. Before it deletes anything, the cleaner waits much longer.
constexpr time_t seconds_until_not_in_use = 300;

using State = DroppedTableInObjectStorage::State;

struct Candidate
{
    String incarnation;
    /// Only if the table was dropped.
    std::optional<DroppedTableInObjectStorage> row{};
    std::optional<TableObject> table{};
};

class DroppedTablesReader
{
public:
    DroppedTablesReader(const ContextPtr & context_, const ObjectStoragePtr & storage_, String own_root_id_, std::function<void()> check_cancelled_)
        : context(context_)
        , storage(storage_)
        , own_root_id(std::move(own_root_id_))
        , check_cancelled(std::move(check_cancelled_))
    {
    }

    SharedMergeTreeRecoveryObjects getObjects(const String & directory) const
    {
        return {
            storage, (std::filesystem::path(storage->getCommonKeyPrefix()) / directory / "").string(),
            context->getReadSettings(), context->getWriteSettings()};
    }

    VectorWithMemoryTracking<Candidate> read() const
    {
        VectorWithMemoryTracking<Candidate> candidates;
        for (const auto & name : getObjects("recovery_index").list())
            candidates.push_back({.incarnation = name.substr(name.rfind('/') + 1)});

        {
            ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::REMOTE_FS_READ_THREAD_POOL);
            for (auto & candidate : candidates)
            {
                check_cancelled();
                runner.enqueueAndKeepTrack([this, &candidate] { examine(candidate); });
            }
            runner.waitForAllToFinishAndRethrowFirstError();
        }
        std::erase_if(candidates, [](const auto & candidate) { return !candidate.row; });
        checkSigns(candidates);
        return candidates;
    }

    /// Reads all records, so this is not done for tables that stay.
    void readSize(Candidate & candidate) const
    {
        check_cancelled();
        try
        {
            const auto objects = getObjects("recovery/" + candidate.incarnation);
            const auto generation = findRecoverableGeneration(objects);
            if (!generation)
                return;
            const auto size = getSizeOfActiveParts(readRecoveryState(objects, *candidate.table, *generation, ReadChain::Listed, check_cancelled));
            candidate.row->rows = size.rows;
            candidate.row->bytes = size.bytes;
        }
        catch (...)
        {
            rethrowIfNotAboutTable();
            /// Nobody can bring this table back, so it does not matter for it.
            tryLogCurrentException(getLogger("releaseDroppedTables"),
                fmt::format("Cannot read how large the dropped table {} is", candidate.incarnation), LogsLevel::debug);
        }
    }

private:
    static void rethrowIfNotAboutTable()
    {
        const auto error = getCurrentExceptionCode();
        for (const auto code : {ErrorCodes::QUERY_WAS_CANCELLED, ErrorCodes::TIMEOUT_EXCEEDED, ErrorCodes::MEMORY_LIMIT_EXCEEDED})
            if (error == code)
                throw;
    }

    /// One broken object must not hide the other tables, so its error becomes the reason why this one stays.
    void examine(Candidate & candidate) const
    {
        auto make_row = [&]() -> DroppedTableInObjectStorage &
        {
            candidate.row.emplace();
            candidate.row->incarnation = candidate.incarnation;
            return *candidate.row;
        };
        try
        {
            RecordIO::checkUUID(candidate.incarnation);
            const auto right = findRecoveryRight(
                candidate.incarnation, own_root_id, [this](const String & other) { return getObjects("recovery/" + other); });
            /// It is a table, or it can be recovered, or it is an attempt to recover one.
            if (!right.is_last_dropped)
                return;
            const bool can_nobody_need_it = right.obstacle.empty() && !right.last_incarnation;
            /// The cleaner comes to what belongs to a dropped table when it has decided about that one.
            if (right.owner != own_root_id && !can_nobody_need_it && !right.is_dropped_by_another_root)
                return;

            auto & row = make_row();
            row.root_id = right.owner;
            const auto objects = getObjects("recovery/" + candidate.incarnation);
            candidate.table = objects.tryRead<TableObject>("table");
            if (candidate.table)
                row.path = candidate.table->table_path;
            if (right.owner == own_root_id)
            {
                row.reason = "It was dropped under this Keeper, which looks after it without this statement";
                return;
            }
            if (!candidate.table || candidate.table->incarnation != candidate.incarnation)
            {
                row.reason = "Its object `table` is missing or describes another table";
                return;
            }
            for (const auto & object : objects.listWithTimes())
            {
                if (object.name == incarnation_end_name && object.last_modified)
                    row.drop_time = object.last_modified;
                if (getRecoveryObjectKind(object.name) == RecoveryObjectKind::Unknown)
                    row.reason = fmt::format("It has the object {}, which this version does not know", object.name);
            }
            if (row.reason.empty())
                row.state = State::CanBeReleased;
        }
        catch (...)
        {
            rethrowIfNotAboutTable();
            auto & row = make_row();
            row.reason = getCurrentExceptionMessage(
                /*with_stacktrace=*/ false, /*check_embedded_stacktrace=*/ false, /*with_extra_info=*/ false, /*with_version=*/ false);
        }
    }

    void checkSigns(VectorWithMemoryTracking<Candidate> & candidates) const
    {
        MapWithMemoryTracking<String, std::optional<time_t>> signs;
        std::optional<time_t> now;
        time_t min_silence = seconds_until_not_in_use;
        fiu_do_on(FailPoints::smt_another_root_is_silent, { min_silence = 0; });
        for (auto & candidate : candidates)
        {
            auto & row = *candidate.row;
            if (row.state != State::CanBeReleased)
                continue;
            check_cancelled();
            if (!now)
                now = getObjects("recovery/" + candidate.incarnation).getStorageTime();
            auto sign = signs.find(row.root_id);
            if (sign == signs.end())
                sign = signs.emplace(row.root_id, SharedMergeTreeSignOfLife::findLastSign(getObjects("recovery_cross/" + row.root_id))).first;
            row.last_sign_time = sign->second;
            if (!row.last_sign_time)
                row.reason = "The root that has dropped it has left no sign of life in the object storage, so nobody knows whether it is still there";
            else if (*now - *row.last_sign_time < min_silence)
                row.reason = fmt::format("The root that has dropped it is in use: its last sign of life is {} seconds old. It deletes the objects itself",
                    *now - *row.last_sign_time);
            if (!row.reason.empty())
                row.state = State::Stays;
        }
    }

    const ContextPtr context;
    const ObjectStoragePtr storage;
    const String own_root_id;
    const std::function<void()> check_cancelled;
};

}

VectorWithMemoryTracking<DroppedTableInObjectStorage> releaseDroppedTables(const ContextPtr & context, const String & disk_name, bool only_show)
{
    auto component_guard = Coordination::setCurrentComponent("releaseDroppedTables");
    const auto check_cancelled = [status = context->getProcessListElementSafe()]
    {
        if (status)
            status->checkTimeLimit(OverflowMode::THROW);
    };
    const auto disk = std::dynamic_pointer_cast<DiskObjectStorage>(context->getDisk(disk_name));
    if (!disk || disk->isReadOnly())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The disk {} does not write to an object storage, so no table has its data there", disk_name);
    const auto storage = disk->getObjectStorage();
    const String root = context->getServerSettings()[ServerSetting::shared_merge_tree_root_path];

    const auto keeper = context->getZooKeeper();
    String own_root_id;
    Coordination::Stat root_stat;
    if (String data; keeper->tryGet(root + "/id", data, &root_stat))
        own_root_id = parseRecord<RootID>(data).root_id;
    /// After a loss, the tables are recovered first. This also makes the root.
    else if (!only_show)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "This Keeper has no {} yet, so no SharedMergeTree table was created or recovered with it. Recover the lost tables first", root);

    const DroppedTablesReader reader(context, storage, own_root_id, check_cancelled);
    auto candidates = reader.read();

    Strings nodes;
    for (const auto & candidate : candidates)
        for (const auto & list : {SharedMergeTreeDroppedTable::listPath(root), root + "/tables"})
            nodes.push_back(list + "/" + candidate.incarnation);
    auto registered = keeper->exists(nodes);
    VectorWithMemoryTracking<RegistryEntry> others;
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        auto & row = *candidates[i].row;
        if (row.state != State::CanBeReleased)
            continue;
        if (registered[2 * i].error == Coordination::Error::ZOK)
            row.state = State::Released;
        else if (registered[2 * i + 1].error == Coordination::Error::ZOK)
        {
            row.state = State::Stays;
            row.reason = "This Keeper has it as a table that is in use";
            continue;
        }
        reader.readSize(candidates[i]);
        if (row.state == State::Released)
            continue;
        auto & other = others.emplace_back(getRegistryLocation(*storage));
        other.table_path = candidates[i].table->table_path;
        other.incarnation = candidates[i].incarnation;
        other.root_id = candidates[i].table->root_id;
        other.shards = candidates[i].table->shards;
        other.foreign = 1;
    }

    if (!only_show && !others.empty())
    {
        auto & cleaner = SharedMergeTreeDroppedTablesCleaner::instance();
        const auto place = getRegistryLocation(*storage);
        const SharedMergeTreeDroppedTablesCleaner::Location location{
            .zookeeper_name = String(zkutil::DEFAULT_ZOOKEEPER_NAME),
            .root = root,
            .endpoint = place.endpoint,
            .bucket = place.bucket,
            .prefix = place.prefix};
        /// A registration says that this Keeper looks after the table. An older copy of its data could forget that.
        const auto comparison = cleaner.getMarks(location)->compareAtOnce(
            keeper, reader.getObjects("recovery_cross/" + own_root_id), /*has_to_begin=*/ true, check_cancelled);
        if (const auto obstacle = SharedMergeTreeMarks::findObstacle(comparison, /*has_recovery=*/ true))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot release the dropped tables. {}", *obstacle);
        SharedMergeTreeDroppedTable::registerOthers(*keeper, root, {checkIdentity(root + "/id", root_stat.czxid)}, others);
        for (auto & candidate : candidates)
            if (candidate.row->state == State::CanBeReleased)
                candidate.row->state = State::Released;
        LOG_INFO(getLogger("releaseDroppedTables"), "Released {} tables on the disk {} that were dropped under another Keeper", others.size(), disk_name);
        /// This server need not have a table there.
        cleaner.add(context, location, storage);
        cleaner.wakeup();
    }

    VectorWithMemoryTracking<DroppedTableInObjectStorage> result;
    for (auto & candidate : candidates)
        result.push_back(std::move(*candidate.row));
    return result;
}

}
