#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_ESCAPE_SEQUENCE;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

using namespace SharedMergeTree;
using Coordination::Error;

namespace
{

/// An exception other than the one of a damaged record is not about this replica.
template <typename T>
std::optional<T> tryParseRecord(const String & data, const String & path, String & exception)
{
    try
    {
        return parseRecord<T>(data);
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CORRUPTED_DATA && e.code() != ErrorCodes::UNKNOWN_FORMAT_VERSION
            && e.code() != ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE)
            throw;
        exception = fmt::format("Cannot read {}: {}", path, e.message());
        return {};
    }
}

bool exists(const auto & read, const String & path)
{
    if (read.error != Error::ZOK && read.error != Error::ZNONODE)
        throw Coordination::Exception::fromPath(read.error, path);
    return read.error == Error::ZOK;
}

/// The cleaner removes the entries of the log that no open epoch needs. If the one before the oldest entry that is still needed is
/// there, it is the cleaner that is behind, and no replica.
void findWhoHoldsCleaning(
    zkutil::ZooKeeper & keeper, const SharedMergeTreeKeeper & table, SharedMergeTreeKeeper::ReplicaStatuses & replicas)
{
    using State = SharedMergeTreeKeeper::ReplicaStatus::State;
    auto is_open = [](const auto & status) { return status.state == State::Active || status.state == State::Silent; };

    /// Without its position nobody knows what this replica needs, so nothing is cleaned.
    const bool is_position_missing = std::ranges::any_of(replicas, [&](const auto & status) { return is_open(status) && !status.position; });
    std::optional<Int64> oldest;
    for (const auto & status : replicas)
    {
        if (!status.position)
            continue;
        Int64 needed = status.position->applied + 1;
        for (const auto entry : status.position->in_use)
            needed = std::min(needed, entry);
        oldest = std::min(oldest.value_or(needed), needed);
    }

    bool is_cleaned_up_to_oldest = false;
    if (oldest && !is_position_missing)
    {
        Strings paths{table.logPath(*oldest)};
        if (*oldest > 0)
            paths.push_back(table.logPath(*oldest - 1));
        auto reads = keeper.exists(paths);
        is_cleaned_up_to_oldest = exists(reads[0], paths[0]) && (paths.size() == 1 || !exists(reads[1], paths[1]));
    }

    for (auto & status : replicas)
    {
        if (status.state == State::Closed)
            status.holds_cleaning = false;
        else if (!is_open(status))
            continue;
        else if (!status.position)
            status.holds_cleaning = true;
        else if (!is_position_missing)
            status.holds_cleaning = is_cleaned_up_to_oldest
                && (status.position->applied < *oldest || std::ranges::contains(status.position->in_use, *oldest));
    }
}

}

SharedMergeTreeKeeper::ReplicaStatuses SharedMergeTreeKeeper::readReplicas(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    /// Both at the same moment, so an epoch that no name refers to is not one that was created in between.
    auto lists = keeper.getChildren(Strings{tablePath() + "/members", tablePath() + "/epochs"});

    Strings paths;
    for (const auto & name : lists[0].names)
        paths.push_back(replicaPath(name));

    ReplicaStatuses replicas;
    UnorderedSetWithMemoryTracking<String> epochs_with_name;
    if (!paths.empty())
    {
        auto members = keeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            /// Dropped since then.
            if (!exists(members[i], paths[i]))
                continue;
            auto & status = replicas.emplace_back();
            status.replica = lists[0].names[i];
            if (auto record = tryParseRecord<Replica>(members[i].data, paths[i], status.exception))
            {
                status.epoch = std::move(record->epoch);
                status.server = std::move(record->server);
                epochs_with_name.insert(status.epoch);
            }
        }
    }
    for (const auto & epoch : lists[1].names)
        if (!epochs_with_name.contains(epoch))
            replicas.emplace_back().epoch = epoch;

    paths = {markerPath()};
    for (const auto & status : replicas)
        if (!status.epoch.empty())
            paths.insert(paths.end(), {epochPath(status.epoch), activePath(status.epoch), alivePath(status.epoch), positionPath(status.epoch)});

    auto reads = keeper.tryGet(paths);
    /// The path can belong to the next table by now.
    if (!exists(reads[0], paths[0]) || reads[0].stat.czxid != joined.marker_czxid)
        throw Coordination::Exception::fromPath(Error::ZNONODE, paths[0]);

    ReplicaStatuses result;
    size_t next = 1;
    for (auto & status : replicas)
    {
        if (status.epoch.empty())
        {
            result.push_back(std::move(status));
            continue;
        }

        const size_t index = next;
        next += 4;
        const auto & epoch = reads[index];
        const auto & active = reads[index + 1];
        const auto & alive = reads[index + 2];
        const auto & position = reads[index + 3];
        if (!exists(epoch, paths[index]))
        {
            /// The epoch is created together with its name, so it is not a new one.
            status.state = ReplicaStatus::State::Closed;
            if (!status.replica.empty())
                result.push_back(std::move(status));
            continue;
        }

        status.last_sign_time = epoch.stat.ctime;
        status.state = ReplicaStatus::State::Silent;
        if (exists(active, paths[index + 1]))
        {
            status.state = ReplicaStatus::State::Active;
            status.last_sign_time = std::max(status.last_sign_time, active.stat.ctime);
        }
        if (exists(alive, paths[index + 2]))
            status.last_sign_time = std::max(status.last_sign_time, alive.stat.mtime);
        else
            status.exception = fmt::format("Missing node {}", paths[index + 2]);
        if (exists(position, paths[index + 3]))
        {
            /// Written only by the owner, and only while it has `active`.
            status.last_sign_time = std::max(status.last_sign_time, position.stat.mtime);
            status.position = tryParseRecord<Position>(position.data, paths[index + 3], status.exception);
        }
        else
            status.exception = fmt::format("Missing node {}", paths[index + 3]);

        if (auto record = tryParseRecord<Epoch>(epoch.data, paths[index], status.exception))
        {
            status.supported_layout = record->supported_layout;
            if (status.replica.empty())
            {
                status.replica = std::move(record->replica);
                status.server = std::move(record->server);
                status.exception = fmt::format("No name in the table at {} has the epoch {}", tablePath(), status.epoch);
            }
        }
        result.push_back(std::move(status));
    }

    findWhoHoldsCleaning(keeper, *this, result);
    return result;
}

std::optional<Int64> SharedMergeTreeKeeper::findLogHead(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, Int64 position) const
{
    /// Usually the first request is the only one, because the replica has applied everything.
    constexpr size_t max_doublings = 18;
    constexpr Int64 entries_in_one_read = 256;
    VectorWithMemoryTracking<Int64> entries;
    for (size_t i = 0; i < max_doublings; ++i)
        entries.push_back(position + (1ll << i));

    while (true)
    {
        Strings paths{epochPath(joined.epoch)};
        for (const auto entry : entries)
            paths.push_back(logPath(entry));
        auto reads = keeper.exists(paths);
        if (!exists(reads[0], paths[0]) || reads[0].stat.czxid != joined.epoch_czxid)
            return {};

        /// The head is between the last entry before the first missing one, and that one.
        size_t found = 0;
        while (found < entries.size() && exists(reads[found + 1], paths[found + 1]))
            ++found;
        if (found)
            position = entries[found - 1];
        if (found == entries.size())
            return findLogHead(keeper, joined, position);
        const Int64 missing = entries[found];
        if (missing - position == 1)
            return position;

        entries.clear();
        const Int64 step = std::max<Int64>(1, (missing - position) / entries_in_one_read);
        for (Int64 entry = position + step; entry < missing; entry += step)
            entries.push_back(entry);
        entries.push_back(missing);
    }
}

}
