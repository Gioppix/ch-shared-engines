#include <Storages/SharedMergeTree/SharedMergeTreeGarbageReader.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>
#include <chrono>


namespace DB
{

using namespace SharedMergeTree;
using Coordination::Error;

namespace
{

/// An entry can contain small files, so more of them would make the replies of Keeper long.
constexpr size_t entries_in_one_read = 16;
constexpr size_t records_in_one_read = 100;
/// A `DROP PARTITION` can remove thousands of parts in one entry.
constexpr size_t references_in_one_read = 1000;

bool exists(const auto & read, const String & path)
{
    if (read.error != Error::ZOK && read.error != Error::ZNONODE)
        throw Coordination::Exception::fromPath(read.error, path);
    return read.error == Error::ZOK;
}

/// Damage of one record does not hide the others.
template <typename T>
std::optional<T> tryParseRecord(const String & data, const String & path, String & exception)
{
    try
    {
        return parseRecord<T>(data);
    }
    catch (const Exception & e)
    {
        if (!isDamagedRecord(e))
            throw;
        exception = fmt::format("Cannot read {}: {}", path, e.message());
        return {};
    }
}

}

SharedMergeTreeGarbageReader::SharedMergeTreeGarbageReader(SharedMergeTreeSession::JoinedPtr joined_, Lifetimes lifetimes_)
    : joined(std::move(joined_))
    , lifetimes(lifetimes_)
{
}

std::optional<SharedMergeTreeGarbageReader::Rows> SharedMergeTreeGarbageReader::readBatch()
{
    if (!is_started)
    {
        start();
        is_started = true;
    }
    if (next_entry < entries.size())
        return readEntries();
    if (next_retired < retired.size())
        return readRetired();
    return {};
}

void SharedMergeTreeGarbageReader::start()
{
    auto & keeper = *joined->keeper;
    const auto & table = *joined->table;

    keeper.sync(table.tablePath());
    /// The positions come after the list of the log, as for the cleaner. So a replica that has just passed an entry is not shown as
    /// the one that holds it back.
    auto lists = keeper.getChildren(Strings{table.logPath(), table.tablePath() + "/retired", table.tablePath() + "/epochs"});
    entries.reserve(lists[0].names.size());
    for (const auto & name : lists[0].names)
        entries.push_back(SharedMergeTreeKeeper::parseLogName(name));
    std::ranges::sort(entries);
    retired = std::move(lists[1].names);

    const auto & epochs = lists[2].names;
    Strings paths{table.markerPath(), table.tablePath() + "/recovery", table.cleaningPath()};
    const size_t first_epoch = paths.size();
    for (const auto & epoch : epochs)
    {
        paths.push_back(table.epochPath(epoch));
        paths.push_back(table.positionPath(epoch));
    }
    auto reads = keeper.tryGet(paths);
    /// The path can belong to the next table by now.
    if (!exists(reads[0], paths[0]) || reads[0].stat.czxid != joined->epoch.marker_czxid)
        throw Coordination::Exception::fromPath(Error::ZNONODE, paths[0]);
    for (size_t i = 1; i < first_epoch; ++i)
        if (!exists(reads[i], paths[i]))
            throw Coordination::Exception::fromPath(Error::ZNONODE, paths[i]);

    if (const auto recovery = parseRecord<Recovery>(reads[1].data); recovery.state != "off")
        recovery_position = recovery.position;
    const auto cleaning = parseRecord<Cleaning>(reads[2].data);
    being_deleted.insert(cleaning.uids.begin(), cleaning.uids.end());

    for (size_t i = 0; i < epochs.size(); ++i)
    {
        const size_t index = first_epoch + 2 * i;
        /// It was closed since the list was read.
        if (!exists(reads[index], paths[index]))
            continue;
        auto & replica = replicas.emplace_back();
        if (auto record = tryParseRecord<Epoch>(reads[index].data, paths[index], replica.exception))
            replica.name = std::move(record->replica);
        else
            replica.name = epochs[i];
        if (exists(reads[index + 1], paths[index + 1]))
            replica.position = tryParseRecord<Position>(reads[index + 1].data, paths[index + 1], replica.exception);
        else
            replica.exception = fmt::format("Missing node {}", paths[index + 1]);
    }
}

SharedMergeTreeGarbageReader::Rows SharedMergeTreeGarbageReader::readEntries()
{
    const size_t end = std::min(next_entry + entries_in_one_read, entries.size());
    Strings paths;
    for (size_t i = next_entry; i < end; ++i)
        paths.push_back(joined->table->logPath(entries[i]));
    auto reads = joined->keeper->tryGet(paths);

    Rows rows;
    VectorWithMemoryTracking<UInt8> is_dropped;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        /// Cleaned since the list was read.
        if (!exists(reads[i], paths[i]))
            continue;
        Row row{.entry = entries[next_entry + i], .remove_time = reads[i].stat.ctime};
        auto entry = tryParseRecord<LogEntry>(reads[i].data, paths[i], row.exception);
        if (!entry)
        {
            rows.push_back(std::move(row));
            is_dropped.push_back(false);
            continue;
        }
        for (auto & part : entry->removed)
        {
            row.part = std::move(part);
            rows.push_back(row);
            is_dropped.push_back(hasDroppedParts(*entry));
        }
    }
    next_entry = end;

    readReferences(rows);
    for (size_t i = 0; i < rows.size(); ++i)
        findState(rows[i], is_dropped[i]);
    return rows;
}

SharedMergeTreeGarbageReader::Rows SharedMergeTreeGarbageReader::readRetired()
{
    const size_t end = std::min(next_retired + records_in_one_read, retired.size());
    Strings paths;
    for (size_t i = next_retired; i < end; ++i)
        paths.push_back(joined->table->retiredPath(retired[i]));
    auto reads = joined->keeper->tryGet(paths);

    Rows rows;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (!exists(reads[i], paths[i]))
            continue;
        Row row{.remove_time = reads[i].stat.ctime};
        if (auto record = tryParseRecord<Retired>(reads[i].data, paths[i], row.exception))
            row.part = std::move(*record);
        else
            row.part.uid = retired[next_retired + i];
        rows.push_back(std::move(row));
    }
    next_retired = end;

    readReferences(rows);
    for (auto & row : rows)
        findState(row, /*is_dropped=*/ false);
    return rows;
}

void SharedMergeTreeGarbageReader::readReferences(Rows & rows) const
{
    for (size_t start = 0; start < rows.size(); start += references_in_one_read)
    {
        const size_t end = std::min(start + references_in_one_read, rows.size());
        Strings paths;
        VectorWithMemoryTracking<size_t> indexes;
        for (size_t i = start; i < end; ++i)
        {
            if (rows[i].part.uid.empty())
                continue;
            paths.push_back(joined->table->referencesPath(rows[i].part.uid));
            indexes.push_back(i);
        }
        if (paths.empty())
            continue;
        auto reads = joined->keeper->exists(paths);
        for (size_t i = 0; i < paths.size(); ++i)
            if (exists(reads[i], paths[i]))
                rows[indexes[i]].references = reads[i].stat.numChildren;
    }
}

void SharedMergeTreeGarbageReader::findState(Row & row, bool is_dropped) const
{
    /// The record of the part is damaged, so nothing else is known.
    if (!row.exception.empty())
        return;

    if (being_deleted.contains(row.part.uid))
    {
        row.state = State::Deleting;
        return;
    }

    /// A `retired` record is only written after every replica and the recovery have passed the entry, and after its time.
    if (row.entry)
    {
        for (const auto & replica : replicas)
        {
            if (replica.position && replica.position->applied >= *row.entry && !std::ranges::contains(replica.position->in_use, *row.entry))
                continue;
            row.waits_for.push_back(replica.name);
            if (!replica.position)
                row.exception = replica.exception;
        }
        if (!row.waits_for.empty())
        {
            row.state = State::WaitsForReplicas;
            return;
        }
        if (recovery_position && *recovery_position < *row.entry)
        {
            row.state = State::WaitsForRecovery;
            return;
        }
    }

    if (row.references)
    {
        row.state = State::WaitsForReferences;
        return;
    }

    if (row.entry)
    {
        const Int64 ready_time = row.remove_time + (is_dropped ? std::max(lifetimes.parts, lifetimes.dropped_parts) : lifetimes.parts);
        const Int64 now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        if (ready_time > now)
        {
            row.state = State::WaitsForAge;
            row.ready_time = ready_time;
            return;
        }
    }
    row.state = State::Ready;
}

}
