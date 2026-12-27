#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
}

using namespace SharedMergeTree;
using Coordination::Error;
using Coordination::Requests;
using Coordination::Responses;

namespace
{

/// An entry can contain small files, so more of them would make the replies of Keeper long.
constexpr size_t entries_in_one_read = 16;
constexpr size_t records_in_one_read = 100;
constexpr size_t tokens_in_one_read = 1000;
/// So many can be left over by failures before nothing new is begun. The parts of one entry are never
/// separated, so this keeps the node far below the limit of a request.
constexpr size_t max_uids_in_list = 1000;

void checkRead(const auto & read, const String & path)
{
    if (read.error == Error::ZNONODE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", path);
    if (read.error != Error::ZOK)
        throw Coordination::Exception::fromPath(read.error, path);
}

[[noreturn]] void throwDropped(const String & table)
{
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} was dropped while it was cleaned", table);
}

/// A path without the marker can belong to another table. An absent node there is no proof of anything.
void checkMarkerRead(const auto & read, const String & path, Int64 czxid, const String & table)
{
    if (read.error != Error::ZOK && read.error != Error::ZNONODE)
        throw Coordination::Exception::fromPath(read.error, path);
    if (read.error == Error::ZNONODE || read.stat.czxid != czxid)
        throwDropped(table);
}

void checkDependencies(const RemovedPart & part)
{
    /// The references have to go together with the record. Leave both until that is supported.
    if (!part.deps.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot clean the part {}, because it uses objects of other parts", part.uid);
}

/// A person can have made a mistake then. The second step of a deletion (`DROP DETACHED PARTITION`) and patch parts that nobody needs
/// any more have no void range.
bool isDropped(const LogEntry & entry)
{
    return entry.type == "replace" || (entry.type == "drop" && !entry.void_ranges.empty());
}

UnorderedSetWithMemoryTracking<String> toSet(const VectorWithMemoryTracking<String> & uids)
{
    return {uids.begin(), uids.end()};
}

}

SharedMergeTreeKeeper::GarbageList SharedMergeTreeKeeper::findGarbage(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, size_t max_entries, Holding & holding) const
{
    /// The order is the proof: the records first, the positions afterwards, and the references at last (`beginCleaning`), all
    /// of it in this session. An epoch that is created after the list was read never sees the parts of these records.
    keeper.sync(tablePath());
    const auto retired_path = tablePath() + "/retired";
    const auto epochs_path = tablePath() + "/epochs";
    auto lists = keeper.getChildren(Strings{logPath(), retired_path, epochs_path});

    VectorWithMemoryTracking<Int64> sequences;
    sequences.reserve(lists[0].names.size());
    for (const auto & name : lists[0].names)
        sequences.push_back(parseLogName(name));
    std::ranges::sort(sequences);

    const auto recovery_path = tablePath() + "/recovery";
    const auto & epochs = lists[2].names;
    Strings paths{markerPath(), recovery_path, cleaningPath()};
    const size_t first_epoch = paths.size();
    for (const auto & epoch : epochs)
    {
        paths.push_back(epochPath(epoch));
        paths.push_back(positionPath(epoch));
    }
    auto reads = keeper.tryGet(paths);
    checkMarkerRead(reads[0], paths[0], joined.marker_czxid, tablePath());
    checkRead(reads[1], paths[1]);
    checkRead(reads[2], paths[2]);
    if (sequences.empty())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The log of the table {} is empty", tablePath());

    Int64 passed_by_all = std::numeric_limits<Int64>::max();
    if (const auto recovery = parseRecord<Recovery>(reads[1].data); recovery.state != "off")
        passed_by_all = recovery.position;
    UnorderedSetWithMemoryTracking<Int64> in_use;
    bool is_own_open = false;
    for (size_t i = 0; i < epochs.size(); ++i)
    {
        const size_t index = first_epoch + 2 * i;
        const auto & epoch = reads[index];
        /// It was closed since the list was read.
        if (epoch.error == Error::ZNONODE && reads[index + 1].error == Error::ZNONODE)
            continue;
        checkRead(epoch, paths[index]);
        checkRead(reads[index + 1], paths[index + 1]);
        const auto position = parseRecord<Position>(reads[index + 1].data);
        passed_by_all = std::min(passed_by_all, position.applied);
        in_use.insert(position.in_use.begin(), position.in_use.end());
        if (epochs[i] == joined.epoch)
            is_own_open = epoch.stat.czxid == joined.epoch_czxid;
    }
    if (!is_own_open)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The epoch {} of the table {} was closed", joined.epoch, tablePath());

    const auto being_deleted = toSet(parseRecord<Cleaning>(reads[2].data).uids);
    auto is_begun = [&](const Garbage & garbage)
    {
        return std::ranges::any_of(garbage.parts, [&](const auto & part) { return being_deleted.contains(part.uid); });
    };

    GarbageList result;
    const Int64 newest = sequences.back();
    result.newest_entry = newest;
    if (!holding.holds_all && std::ranges::any_of(being_deleted, [&](const auto & uid) { return !holding.being_deleted.contains(uid); }))
        holding.entries.clear();
    /// While everything is held, nobody looks at who has begun what.
    holding.being_deleted = holding.holds_all ? UnorderedSetWithMemoryTracking<String>{} : being_deleted;
    std::erase_if(holding.entries, [&](const auto & entry) { return !std::ranges::binary_search(sequences, entry.first); });
    /// An entry in use is only read to see that nobody deletes what is still in use. These have a limit of their own, because
    /// a long query can hold the oldest ones, and that must not hold back all the others.
    VectorWithMemoryTracking<Int64> selected;
    size_t unused_entries = 0;
    size_t used_entries = 0;
    bool is_newest_empty = false;
    for (const auto sequence : sequences)
    {
        if (sequence > passed_by_all)
            break;
        const bool is_used = in_use.contains(sequence);
        if (is_used && (being_deleted.empty() || sequence == newest))
            continue;
        if (const auto held = holding.entries.find(sequence); !is_used && held != holding.entries.end() && holding.holds(held->second))
        {
            ++result.held;
            continue;
        }
        auto & count = is_used ? used_entries : unused_entries;
        if (count == max_entries)
            continue;
        ++count;
        selected.push_back(sequence);
    }
    for (size_t start = 0; start < selected.size(); start += entries_in_one_read)
    {
        Strings entries;
        for (size_t i = start; i < std::min(start + entries_in_one_read, selected.size()); ++i)
            entries.push_back(logPath(selected[i]));
        auto responses = keeper.tryGet(entries);
        for (size_t i = 0; i < entries.size(); ++i)
        {
            /// Another cleaner was faster.
            if (responses[i].error == Error::ZNONODE)
                continue;
            checkRead(responses[i], entries[i]);
            auto entry = parseRecord<LogEntry>(responses[i].data);
            const Holding::Entry age{responses[i].stat.ctime, isDropped(entry)};
            Garbage garbage{selected[start + i], std::move(entry.removed), keeper.getClientID()};
            if (in_use.contains(*garbage.sequence))
            {
                if (is_begun(garbage))
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Objects of the parts that the log entry {} removes are being deleted, although a replica still uses them", entries[i]);
                continue;
            }
            const bool is_newest = *garbage.sequence == newest;
            if (garbage.parts.empty())
            {
                if (is_newest)
                    is_newest_empty = true;
                else
                    result.empty_entries.push_back(*garbage.sequence);
            }
            else if (holding.holds_all || (holding.holds(age) && !is_begun(garbage)))
            {
                holding.entries.insert_or_assign(*garbage.sequence, age);
                ++result.held;
                ++result.newly_held;
            }
            else if (is_newest)
                result.is_newest_garbage = true;
            else
                result.garbage.push_back(std::move(garbage));
        }
    }

    /// These parts have waited already before their entry has gone.
    const auto & retired = lists[1].names;
    result.is_finished = retired.empty() && sequences.size() == result.held + is_newest_empty && !(holding.holds_all && result.held);
    if (holding.holds_all)
        result.held += retired.size();
    for (size_t start = holding.holds_all ? retired.size() : 0; start < retired.size(); start += records_in_one_read)
    {
        Strings records;
        Strings references;
        for (size_t i = start; i < std::min(start + records_in_one_read, retired.size()); ++i)
        {
            records.push_back(retiredPath(retired[i]));
            references.push_back(referencesPath(retired[i]));
        }
        auto referrers = keeper.tryGetChildren(references);
        auto responses = keeper.tryGet(records);
        for (size_t i = 0; i < records.size(); ++i)
        {
            if (referrers[i].error != Error::ZNONODE)
                checkRead(referrers[i], references[i]);
            if (responses[i].error == Error::ZNONODE || (referrers[i].error == Error::ZOK && !referrers[i].names.empty()))
                continue;
            checkRead(responses[i], records[i]);
            const auto record = parseRecord<Retired>(responses[i].data);
            if (record.uid != retired[start + i])
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree retired owner at {}", records[i]);
            result.garbage.push_back({{}, {record}, keeper.getClientID()});
        }
    }

    for (const auto & garbage : result.garbage)
        for (const auto & part : garbage.parts)
            checkDependencies(part);
    if (being_deleted.size() > max_uids_in_list)
        std::erase_if(result.garbage, [&](const auto & garbage) { return !is_begun(garbage); });
    else
        std::ranges::stable_partition(result.garbage, is_begun);
    return result;
}

std::optional<SharedMergeTreeKeeper::CleaningPlan> SharedMergeTreeKeeper::beginCleaning(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Garbage & garbage) const
{
    /// Another session can read from a Keeper node that lags. Then a reference that was added before the part was removed could
    /// be missing.
    if (garbage.session_id != keeper.getClientID())
        throw Coordination::Exception(Error::ZSESSIONEXPIRED, "The garbage of the table {} was found in another session", tablePath());

    const auto record_path = garbage.sequence ? logPath(*garbage.sequence) : retiredPath(garbage.parts.at(0).uid);
    while (true)
    {
        CleaningPlan result{.garbage = garbage, .unreferenced = {}, .referenced = {}, .list = {}, .list_version = 0, .has_changed_list = false};
        Coordination::Stat stat;
        result.list = parseRecord<Cleaning>(keeper.get(cleaningPath(), &stat));
        result.list_version = stat.version;
        const auto being_deleted = toSet(result.list.uids);

        /// Nobody can add a reference to a part that is in no table, so what has none now never gets one. The marker is read
        /// together with them: after a drop, missing references would prove nothing.
        Strings paths;
        for (const auto & part : garbage.parts)
            paths.push_back(referencesPath(part.uid));
        paths.push_back(markerPath());
        auto references = keeper.tryGetChildren(paths);
        checkMarkerRead(references[garbage.parts.size()], paths.back(), joined.marker_czxid, tablePath());

        const size_t listed = result.list.uids.size();
        for (size_t i = 0; i < garbage.parts.size(); ++i)
        {
            const auto & part = garbage.parts[i];
            checkDependencies(part);
            if (references[i].error != Error::ZNONODE)
                checkRead(references[i], paths[i]);
            const bool is_listed = being_deleted.contains(part.uid);
            if (references[i].error == Error::ZNONODE || references[i].names.empty())
            {
                result.unreferenced.push_back(part);
                if (!is_listed)
                    result.list.uids.push_back(part.uid);
                continue;
            }
            if (is_listed || !garbage.sequence)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "The part {} at {} has got a reference after it was found to have none", part.uid, record_path);
            result.referenced.push_back(part);
        }
        if (result.list.uids.size() == listed)
            return result;

        /// Without the check of the record, a slow cleaner could add a part that nobody ever removes from the list.
        Requests ops{
            checkMarker(joined),
            zkutil::makeCheckRequest(record_path, -1),
            zkutil::makeSetRequest(cleaningPath(), serializeRecord(result.list), result.list_version)};
        Responses responses;
        const auto code = tryWrite(keeper, ops, responses);
        if (code == Error::ZOK)
        {
            result.list_version = dynamic_cast<const Coordination::SetResponse &>(*responses.back()).stat.version;
            result.has_changed_list = true;
            return result;
        }
        if (code != Error::ZNONODE && code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
        const auto failed = zkutil::getFailedOpIndex(code, responses);
        if (failed == 0)
            throwDropped(tablePath());
        if (failed == 1)
            return {};
        if (code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
        /// Another cleaner has changed the list. A reference can be gone by now, so the division is made again.
    }
}

bool SharedMergeTreeKeeper::finishCleaning(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const CleaningPlan & plan) const
{
    const auto & garbage = plan.garbage;
    Requests ops{
        checkMarker(joined),
        zkutil::makeRemoveRequest(garbage.sequence ? logPath(*garbage.sequence) : retiredPath(garbage.parts.at(0).uid), -1)};
    for (const auto & part : plan.referenced)
        ops.emplace_back(zkutil::makeCreateRequest(retiredPath(part.uid), serializeRecord(Retired{part, {}}), zkutil::CreateMode::Persistent));
    const size_t list_index = ops.size();
    if (!plan.unreferenced.empty())
    {
        UnorderedSetWithMemoryTracking<String> deleted;
        for (const auto & part : plan.unreferenced)
            deleted.insert(part.uid);
        auto list = plan.list;
        std::erase_if(list.uids, [&](const auto & uid) { return deleted.contains(uid); });
        ops.emplace_back(zkutil::makeSetRequest(cleaningPath(), serializeRecord(list), plan.list_version));
    }

    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZOK)
        return true;
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
    const auto failed = zkutil::getFailedOpIndex(code, responses);
    if (failed == 0)
        throwDropped(tablePath());
    /// Somebody else has finished the record.
    if (failed == 1 && code == Error::ZNONODE)
        return true;
    if (failed != list_index || code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
    return false;
}

void SharedMergeTreeKeeper::removeEntries(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const VectorWithMemoryTracking<Int64> & entries) const
{
    for (size_t start = 0; start < entries.size(); start += zkutil::MULTI_BATCH_SIZE)
    {
        VectorWithMemoryTracking<Int64> batch(
            entries.begin() + start, entries.begin() + std::min(start + zkutil::MULTI_BATCH_SIZE, entries.size()));
        while (!batch.empty())
        {
            Requests ops{checkMarker(joined)};
            for (const auto sequence : batch)
                ops.emplace_back(zkutil::makeRemoveRequest(logPath(sequence), -1));
            Responses responses;
            const auto code = tryWrite(keeper, ops, responses);
            if (code == Error::ZOK)
                break;
            if (code != Error::ZNONODE && code != Error::ZBADVERSION)
                zkutil::KeeperMultiException::check(code, ops, responses);
            const auto failed = zkutil::getFailedOpIndex(code, responses);
            if (failed == 0)
                throwDropped(tablePath());
            /// Another cleaner was faster. The number of an entry is never used again.
            batch.erase(batch.begin() + failed - 1);
        }
    }
}

SharedMergeTreeKeeper::VoidRangeCleaning SharedMergeTreeKeeper::removeVoidRanges(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const std::function<void()> & check_cancelled) const
{
    /// The order is the proof: after `sync` the ranges first and the tokens afterwards, all of it in this session. A token that is
    /// created later has a block that nobody had resolved when the ranges were read, so it is in none of them. In the other order,
    /// an insert and a drop of its part could come in between. Then the range would seem to have no token, and without the range
    /// this token suppresses a retry although the rows are gone.
    auto partitions = readAllPartitions(keeper, joined);
    std::erase_if(partitions, [](const auto & item) { return item.second.numbers.void_ranges.empty(); });
    VoidRangeCleaning result;
    if (partitions.empty())
        return result;

    MapWithMemoryTracking<String, VectorWithMemoryTracking<std::optional<TokenNode>>> last_tokens;
    for (const auto & [partition, view] : partitions)
        last_tokens[partition].resize(view.numbers.void_ranges.size());

    if (check_cancelled)
        check_cancelled();
    const auto hashes = keeper.getChildren(tablePath() + "/deduplication_hashes");
    for (size_t start = 0; start < hashes.size(); start += tokens_in_one_read)
    {
        if (check_cancelled)
            check_cancelled();
        Strings paths;
        for (size_t i = start; i < std::min(start + tokens_in_one_read, hashes.size()); ++i)
            paths.push_back(tokenPath(hashes[i]));
        auto reads = keeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (reads[i].error == Error::ZNONODE)
                continue;
            checkRead(reads[i], paths[i]);
            const auto token = parseRecord<Token>(reads[i].data);
            const auto info = MergeTreePartInfo::fromPartName(token.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
            const auto it = partitions.find(info.getPartitionId());
            if (it == partitions.end())
                continue;
            const auto & ranges = it->second.numbers.void_ranges;
            for (size_t range = 0; range < ranges.size(); ++range)
            {
                if (token.block < ranges[range].first || token.block > ranges[range].last)
                    continue;
                auto & last = last_tokens.at(it->first)[range];
                if (!last || last->czxid < reads[i].stat.czxid)
                    last = TokenNode{hashes[start + i], reads[i].stat.czxid, reads[i].stat.ctime};
            }
        }
    }

    for (auto & [partition, view] : partitions)
    {
        const auto & tokens = last_tokens.at(partition);
        auto numbers = view.numbers;
        numbers.void_ranges.clear();
        for (size_t range = 0; range < tokens.size(); ++range)
        {
            if (!tokens[range])
                continue;
            numbers.void_ranges.push_back(view.numbers.void_ranges[range]);
            result.last_tokens.push_back(*tokens[range]);
        }
        if (numbers.void_ranges.size() == tokens.size())
            continue;

        if (check_cancelled)
            check_cancelled();
        const Requests ops{checkMarker(joined), zkutil::makeSetRequest(blockNumbersPath(partition), serializeRecord(numbers), view.version)};
        Responses responses;
        const auto code = tryWrite(keeper, ops, responses);
        if (code == Error::ZOK)
        {
            result.removed += tokens.size() - numbers.void_ranges.size();
            continue;
        }
        if (code != Error::ZNONODE && code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
        if (zkutil::getFailedOpIndex(code, responses) == 0)
            throwDropped(tablePath());
        if (code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
        result.is_finished = false;
    }
    return result;
}

void SharedMergeTreeKeeper::writeLastCleaning(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & replica, Int64 now, std::string_view error) const
{
    const auto path = lastCleaningPath();
    String data;
    Coordination::Stat stat;
    const bool exists = keeper.tryGet(path, data, &stat);

    LastCleaning record;
    record.replica = replica;
    if (error.empty())
        record.finished = now;
    else
    {
        if (exists)
            record.finished = parseRecord<LastCleaning>(data).finished;
        size_t size = std::min(error.size(), LastCleaning::max_error_size);
        /// Not in the middle of a character of UTF-8.
        while (size && size < error.size() && (static_cast<UInt8>(error[size]) & 0xC0) == 0x80)
            --size;
        record.error = String(error.substr(0, size));
    }

    /// With the marker, because the path can belong to another table by now.
    const Requests ops{
        checkMarker(joined),
        exists ? zkutil::makeSetRequest(path, serializeRecord(record), stat.version)
               : zkutil::makeCreateRequest(path, serializeRecord(record), zkutil::CreateMode::Persistent)};
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    /// Another cleaner has just written it.
    if (code == Error::ZOK || code == Error::ZNODEEXISTS)
        return;
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
    if (zkutil::getFailedOpIndex(code, responses) == 0)
        throwDropped(tablePath());
    if (code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
}

}
