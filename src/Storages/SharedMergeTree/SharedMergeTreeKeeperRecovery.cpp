#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int TABLE_IS_READ_ONLY;
}

using namespace SharedMergeTree;
using Coordination::Error;
using Coordination::Requests;
using Coordination::Responses;

namespace
{

constexpr size_t min_entries_in_one_read = 4;
constexpr size_t max_entries_in_one_read = 64;
/// Without knowing their size.
constexpr Int64 max_entries_in_first_read = 16;

[[noreturn]] void throwDropped(const String & table)
{
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} was dropped", table);
}

void checkRead(const auto & read, const String & path)
{
    if (read.error == Error::ZNONODE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", path);
    if (read.error != Error::ZOK)
        throw Coordination::Exception::fromPath(read.error, path);
}

}

SharedMergeTreeKeeper::RecoveryLog SharedMergeTreeKeeper::readRecoveryLog(
    zkutil::ZooKeeper & keeper, Int64 marker_czxid, size_t max_bytes, std::optional<Int64> last_entry, LogOf log_of,
    const std::optional<ExpectedRecoveryLog> & expected) const
{
    const bool is_dropped = log_of == LogOf::DroppedTable;
    const auto marker_path = is_dropped ? tablePath() + "/dropping-" + marker.incarnation : markerPath();
    std::optional<RecoveryLog> result;
    size_t bytes = 0;
    while (true)
    {
        Strings paths{marker_path, recoveryPath(), replacedPath()};
        const size_t first_entry = paths.size();
        if (result)
        {
            size_t count = min_entries_in_one_read;
            if (!result->entries.empty())
            {
                const size_t bytes_left = last_entry ? max_bytes : max_bytes - bytes;
                const size_t bytes_in_entry = std::max<size_t>(1, bytes / result->entries.size());
                count = std::clamp<size_t>(bytes_left / bytes_in_entry, 1, max_entries_in_one_read);
            }
            auto next = result->recovery.position + static_cast<Int64>(result->entries.size()) + 1;
            for (size_t i = 0; i < count && (!last_entry || next <= *last_entry); ++i, ++next)
                paths.push_back(logPath(next));
        }
        else if (expected && !last_entry)
        {
            const auto end = std::min(expected->last_entry, expected->position + max_entries_in_first_read);
            for (auto next = expected->position + 1; next <= end; ++next)
                paths.push_back(logPath(next));
        }

        /// One request shows one state.
        auto reads = keeper.tryGet(paths);
        if (reads[0].error == Error::ZNONODE || (reads[0].error == Error::ZOK && reads[0].stat.czxid != marker_czxid))
        {
            if (!is_dropped)
                throwDropped(tablePath());
            result.emplace();
            result->is_removed = true;
            return std::move(*result);
        }
        checkRead(reads[0], paths[0]);
        if (is_dropped && reads[1].error == Error::ZNONODE)
        {
            result.emplace();
            result->is_removed = true;
            return std::move(*result);
        }
        checkRead(reads[1], paths[1]);
        if (reads[2].error != Error::ZNONODE)
            checkRead(reads[2], paths[2]);

        /// The entries after the position are never removed, so with the same version all that was read before is still there.
        if (!result || result->version != reads[1].stat.version)
        {
            const bool is_first = !result;
            result.emplace();
            result->recovery = parseRecord<Recovery>(reads[1].data);
            result->version = reads[1].stat.version;
            bytes = 0;
            /// The entries that were read begin after another position.
            if (paths.size() > first_entry && !(is_first && result->recovery.position == expected->position))
                continue;
        }
        result->is_replaced = reads[2].error == Error::ZOK;
        if (result->is_replaced || result->recovery.state != "on")
        {
            result->entries.clear();
            return std::move(*result);
        }

        for (size_t i = first_entry; i < paths.size(); ++i)
        {
            if (reads[i].error == Error::ZNONODE)
            {
                /// What comes before a lost entry can still be written. The next read begins with the lost one.
                if (!last_entry && !result->entries.empty())
                    return std::move(*result);
                for (size_t j = i + 1; j < paths.size(); ++j)
                    if (reads[j].error == Error::ZOK)
                        throw LostLogEntryException(ErrorCodes::CORRUPTED_DATA, "The log entry {} is missing, but {} exists", paths[i], paths[j]);
                return std::move(*result);
            }
            checkRead(reads[i], paths[i]);
            if (is_dropped && reads[i].stat.czxid == marker_czxid)
                return std::move(*result);
            const size_t size = reads[i].data.size();
            if (!last_entry && !result->entries.empty() && bytes + size > max_bytes)
                return std::move(*result);
            bytes += size;
            result->entries.push_back({parseLogName(zkutil::zooKeeperNodeName(paths[i])), reads[i].data});
        }
        if (last_entry && result->recovery.position + static_cast<Int64>(result->entries.size()) >= *last_entry)
            return std::move(*result);
        if (!last_entry && bytes >= max_bytes)
            return std::move(*result);
        /// The later ones have time until the next call.
        if (expected && expected->last_entry > result->recovery.position
            && result->recovery.position + static_cast<Int64>(result->entries.size()) >= expected->last_entry)
            return std::move(*result);
    }
}

std::optional<SharedMergeTreeKeeper::FoundEntry> SharedMergeTreeKeeper::findEntryAfter(zkutil::ZooKeeper & keeper, Int64 position) const
{
    Coordination::Stat stat;
    if (keeper.exists(logPath(position + 1), &stat))
        return FoundEntry{.number = position + 1, .time_ms = stat.ctime};

    /// The log ends there, or entries are lost.
    std::optional<Int64> next;
    Strings names;
    /// If this node is missing, somebody is removing the table.
    keeper.tryGetChildren(logPath(), names);
    for (const auto & name : names)
        if (const auto number = parseLogName(name); number > position && (!next || number < *next))
            next = number;
    if (!next || !keeper.exists(logPath(*next), &stat))
        return {};
    return FoundEntry{.number = *next, .time_ms = stat.ctime};
}

void SharedMergeTreeKeeper::checkHasEntryAfter(zkutil::ZooKeeper & keeper, Int64 marker_czxid, Int64 position, Int64 last) const
{
    chassert(position < last);
    /// One request shows one state.
    const Strings paths{markerPath(), recoveryPath(), replacedPath(), logPath(position + 1)};
    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
        if (reads[i].error != Error::ZNONODE)
            checkRead(reads[i], paths[i]);
    auto exists = [&](size_t i) { return reads[i].error == Error::ZOK; };
    if (!exists(0) || reads[0].stat.czxid != marker_czxid || !exists(1) || exists(2) || exists(3))
        return;
    const auto recovery = parseRecord<Recovery>(reads[1].data);
    if (recovery.state == "on" && recovery.position == position)
        throw LostLogEntryException(ErrorCodes::CORRUPTED_DATA,
            "The log entry {} is missing, although the entry {} was committed", paths[3], last);
}

bool SharedMergeTreeKeeper::advanceRecovery(
    zkutil::ZooKeeper & keeper, Int64 marker_czxid, const RecoveryLog & read, Int64 position, const String & id, LogOf log_of) const
{
    if (position <= read.recovery.position)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The recovery position of the table {} cannot go from {} to {}",
            tablePath(), read.recovery.position, position);

    auto recovery = read.recovery;
    recovery.position = position;
    recovery.id = id;
    /// They can say something about the earlier position, and this version does not know what.
    recovery.extensions.clear();
    Requests ops{
        checkIdentity(log_of == LogOf::DroppedTable ? tablePath() + "/dropping-" + marker.incarnation : markerPath(), marker_czxid),
        zkutil::makeSetRequest(recoveryPath(), serializeRecord(recovery), read.version)};
    checkNotReplaced(ops);
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZBADVERSION && zkutil::getFailedOpIndex(code, responses) == 1)
        return false;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return true;
}

void SharedMergeTreeKeeper::setReplaced(zkutil::ZooKeeper & keeper, Int64 marker_czxid, UInt64 generation) const
{
    while (true)
    {
        const auto read = readRecoveryLog(keeper, marker_czxid, /*max_bytes=*/ 0, /*last_entry=*/ 0);
        /// A request that comes late must not stop a later generation.
        if (read.is_replaced || read.recovery.generation != generation)
            return;

        const Requests ops{
            checkIdentity(markerPath(), marker_czxid),
            zkutil::makeCheckRequest(recoveryPath(), read.version),
            zkutil::makeCreateRequest(replacedPath(), serializeRecord(Replaced{generation, {}}), zkutil::CreateMode::Persistent)};
        Responses responses;
        const auto code = tryWrite(keeper, ops, responses);
        /// Somebody has written a delta or this node meanwhile.
        if (code == Error::ZNODEEXISTS || (code == Error::ZBADVERSION && zkutil::getFailedOpIndex(code, responses) == 1))
            continue;
        zkutil::KeeperMultiException::check(code, ops, responses);
        return;
    }
}

}
