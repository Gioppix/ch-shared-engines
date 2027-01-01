#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>
#include <array>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char smt_cleaner_pause_before_announcement[];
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
/// So many can be announced before nothing new is begun. The parts of one entry are never
/// separated, so this keeps the node far below the limit of a request.
constexpr size_t max_uids_in_list = 1000;
/// Each change of the list lets a join that runs at the same time begin again, so it is changed rarely.
constexpr size_t min_proofs_to_compact = zkutil::MULTI_BATCH_SIZE;
/// 400 KB, far below the limit of a request.
constexpr size_t max_epochs_in_list = 10000;

void checkRead(const auto & read, const String & path)
{
    if (read.error == Error::ZNONODE)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", path);
    if (read.error != Error::ZOK)
        throw Coordination::Exception::fromPath(read.error, path);
}

/// One read of a multi-read. After an error, its response has another type.
template <typename Response>
const Response & getRead(const Requests & requests, const Responses & responses, size_t index)
{
    checkRead(*responses.at(index), requests[index]->getPath());
    return dynamic_cast<const Response &>(*responses[index]);
}

[[noreturn]] void throwDropped(const String & table)
{
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} was dropped while it was cleaned", table);
}

[[noreturn]] void throwRecoveredElsewhere(const String & table)
{
    throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The table {} was recovered in another Keeper, so nothing is deleted here", table);
}

/// A path without the marker can belong to another table. An absent node there is no proof of anything.
void checkMarkerRead(const auto & read, const String & path, Int64 czxid, const String & table)
{
    if (read.error != Error::ZOK && read.error != Error::ZNONODE)
        throw Coordination::Exception::fromPath(read.error, path);
    if (read.error == Error::ZNONODE || read.stat.czxid != czxid)
        throwDropped(table);
}

UnorderedSetWithMemoryTracking<String> toSet(const auto & uids)
{
    return {uids.begin(), uids.end()};
}

}

SharedMergeTreeKeeper::CleaningLook SharedMergeTreeKeeper::lookBeforeCleaning(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const Strings & epochs) const
{
    Requests requests{
        zkutil::makeGetRequest(markerPath()),
        zkutil::makeListRequest(tablePath() + "/epochs"),
        zkutil::makeListRequest(logPath()),
        zkutil::makeExistsRequest(tablePath() + "/retired"),
        zkutil::makeGetRequest(recoveryPath()),
        zkutil::makeGetRequest(cleaningPath())};
    const size_t first_epoch = requests.size();
    for (const auto & epoch : epochs)
    {
        requests.push_back(zkutil::makeGetRequest(positionPath(epoch)));
        requests.push_back(zkutil::makeExistsRequest(activePath(epoch)));
    }
    /// The returned code only repeats the first error of a single read. These are checked below.
    Responses responses;
    keeper.tryMulti(requests, responses);
    if (responses.at(0)->error == Error::ZNONODE)
        throwDropped(tablePath());
    auto get = [&]<typename Response>(size_t index, std::type_identity<Response>) -> const Response &
    {
        return getRead<Response>(requests, responses, index);
    };
    constexpr std::type_identity<Coordination::GetResponse> data;
    constexpr std::type_identity<Coordination::ListResponse> list;
    constexpr std::type_identity<Coordination::ExistsResponse> node;

    if (get(0, data).stat.czxid != joined.marker_czxid)
        throwDropped(tablePath());

    CleaningLook res;
    const auto & open_epochs = get(1, list).names;
    res.epochs.assign(open_epochs.begin(), open_epochs.end());
    std::ranges::sort(res.epochs);
    for (const auto & name : get(2, list).names)
        res.log.push_back(parseLogName(name));
    std::ranges::sort(res.log);
    res.retired_pzxid = get(3, node).stat.pzxid;
    res.passed_by_all = std::numeric_limits<Int64>::max();
    if (const auto recovery = parseRecord<Recovery>(get(4, data).data); recovery.state != "off")
        res.passed_by_all = recovery.position;
    res.is_deleting = !parseRecord<Cleaning>(get(5, data).data).uids.empty();
    for (size_t i = 0; i < epochs.size(); ++i)
    {
        /// All of this is one moment, so the nodes of an open epoch are there.
        if (!std::ranges::binary_search(res.epochs, epochs[i]))
            continue;
        const auto position = parseRecord<Position>(get(first_epoch + 2 * i, data).data);
        res.passed_by_all = std::min(res.passed_by_all, position.applied);
        res.in_use.insert(position.in_use.begin(), position.in_use.end());
        const size_t active = first_epoch + 2 * i + 1;
        if (responses.at(active)->error == Error::ZNONODE)
            res.inactive_epochs.push_back(epochs[i]);
        else
            get(active, node);
    }
    return res;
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

    const auto & epochs = lists[2].names;
    Strings paths{markerPath(), recoveryPath(), cleaningPath()};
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
        {
            result.is_complete &= is_used;
            continue;
        }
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
            const Holding::Entry age{responses[i].stat.ctime, hasDroppedParts(entry)};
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
                    result.is_newest_empty = true;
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
    auto & retired = lists[1].names;
    result.is_finished = sequences.size() == result.held + result.is_newest_empty && !(holding.holds_all && result.held + retired.size());
    if (holding.holds_all)
    {
        result.held += retired.size();
        retired.clear();
    }
    else
    {
        const auto existing = toSet(retired);
        std::erase_if(holding.referenced, [&](const auto & uid) { return !existing.contains(uid); });
        std::erase_if(retired, [&](const auto & uid) { return holding.referenced.contains(uid); });
    }
    for (size_t start = 0; start < retired.size(); start += records_in_one_read)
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
            if (responses[i].error == Error::ZNONODE)
                continue;
            if (referrers[i].error == Error::ZOK && !referrers[i].names.empty())
            {
                holding.referenced.insert(retired[start + i]);
                continue;
            }
            checkRead(responses[i], records[i]);
            const auto record = parseRecord<Retired>(responses[i].data);
            if (record.uid != retired[start + i])
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree retired owner at {}", records[i]);
            result.garbage.push_back({{}, {record}, keeper.getClientID()});
        }
    }

    if (being_deleted.size() > max_uids_in_list)
    {
        if (std::erase_if(result.garbage, [&](const auto & garbage) { return !is_begun(garbage); }))
        {
            result.is_finished = false;
            result.is_complete = false;
        }
    }
    else
        std::ranges::stable_partition(result.garbage, is_begun);
    return result;
}

std::optional<String> SharedMergeTreeKeeper::findFeatureWithoutSweep(const Format & format)
{
    /// Each one with the places that can name an object of a table with this feature, beyond the ones that `findOrphans` reads:
    /// - The recovery. The log in the object storage can name a part that this Keeper does not know, so a sweep compares the two
    ///   (`compareBeforeSweep`). And the parts of a table that was recovered in another Keeper use the objects of this one. That shows in
    ///   `T/replaced` and in the object storage (`lookBeforeDeletion`). An uncertain insert that this table has got from a recovery is a
    ///   detached part with its own objects. A copy of one from a server that has lost the race for the recovery belongs to nobody.
    /// - Lightweight updates. No further place: a patch part has a record like every other part, in `T/parts`, in the log and in `T/retired`, and its
    ///   `UPDATE` has an attempt like an insert.
    /// A feature that is not here stops the sweep, also if this server knows it.
    static constexpr std::array features_with_sweep{Format::recovery, Format::lightweight_updates};
    for (const auto & feature : format.features)
        if (!std::ranges::contains(features_with_sweep, feature))
            return feature;
    return {};
}

SharedMergeTreeKeeper::Orphans SharedMergeTreeKeeper::findOrphans(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const UIDs & candidates, const std::function<UIDs()> & get_live) const
{
    /// The order is the proof. The objects were listed first, so the epoch of each of them was there before this function. Then come
    /// the marks: no commit of a uid below them can succeed any more. So whoever owns such a uid has its record by now, and records
    /// only move from the live or detached parts to the log and from there to `retired`. They are read in this order.
    Orphans result;
    result.session_id = keeper.getClientID();
    keeper.sync(tablePath());

    /// An epoch moves from the first list to the second one, and then into the record of the third read, so all are read at once.
    const auto epochs_path = tablePath() + "/epochs";
    const auto closed_path = tablePath() + "/closed_epochs";
    const Requests requests{
        zkutil::makeGetRequest(markerPath()), zkutil::makeListRequest(epochs_path),
        zkutil::makeListRequest(closed_path), zkutil::makeGetRequest(closed_path), zkutil::makeGetRequest(tablePath() + "/format")};
    Responses responses;
    keeper.tryMulti(requests, responses);
    for (size_t i = 0; i < requests.size(); ++i)
    {
        const auto error = responses.at(i)->error;
        if (i == 0 && error == Error::ZNONODE)
            throwDropped(tablePath());
        if (error == Error::ZNONODE)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", requests[i]->getPath());
        if (error != Error::ZOK)
            throw Coordination::Exception::fromPath(error, requests[i]->getPath());
    }
    if (dynamic_cast<const Coordination::GetResponse &>(*responses[0]).stat.czxid != joined.marker_czxid)
        throwDropped(tablePath());
    if (const auto feature = findFeatureWithoutSweep(parseRecord<Format>(dynamic_cast<const Coordination::GetResponse &>(*responses[4]).data)))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot say which objects of the table {} belong to nobody, because it has the feature `{}`", tablePath(), *feature);
    const auto open = toSet(dynamic_cast<const Coordination::ListResponse &>(*responses[1]).names);
    auto closed = toSet(dynamic_cast<const Coordination::ListResponse &>(*responses[2]).names);
    for (const auto & epoch : parseRecord<ClosedEpochs>(dynamic_cast<const Coordination::GetResponse &>(*responses[3]).data).epochs)
        closed.insert(epoch);

    /// Only the epochs that wrote a candidate matter.
    UnorderedSetWithMemoryTracking<String> epochs;
    for (const auto & uid : candidates)
        if (const auto id = AttemptID::parse(uid); open.contains(id.epoch))
            epochs.insert(id.epoch);
    Strings positions;
    Strings position_epochs;
    for (const auto & epoch : epochs)
    {
        if (closed.contains(epoch))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The epoch {} of the table {} is open and closed", epoch, tablePath());
        position_epochs.push_back(epoch);
        positions.push_back(positionPath(epoch));
    }
    auto reads = keeper.tryGet(positions);
    UnorderedMapWithMemoryTracking<String, Resolved> marks;
    for (size_t i = 0; i < positions.size(); ++i)
    {
        /// It was closed just now. The next sweep sees the proof.
        if (reads[i].error == Error::ZNONODE)
            continue;
        checkRead(reads[i], positions[i]);
        marks.emplace(position_epochs[i], parseRecord<Position>(reads[i].data).resolved);
    }

    for (const auto & uid : candidates)
    {
        const auto id = AttemptID::parse(uid);
        if (closed.contains(id.epoch))
            result.uids.insert(uid);
        else if (!open.contains(id.epoch))
            result.unknown.insert(uid);
        else if (const auto mark = marks.find(id.epoch); mark != marks.end() && id.counter < mark->second[SharedMergeTreeAttempts::getIndex(id.kind)])
            result.uids.insert(uid);
    }
    auto erase_owned = [&](const String & uid) { result.uids.erase(uid); };
    if (result.uids.empty())
        return result;

    const auto live = get_live();
    if (keeper.getClientID() != result.session_id)
        throw Coordination::Exception(Error::ZSESSIONEXPIRED, "The orphans of the table {} were searched in several sessions", tablePath());
    std::ranges::for_each(live, erase_owned);
    if (result.uids.empty())
        return result;

    std::ranges::for_each(keeper.getChildren(detachedPath()), erase_owned);

    auto entries = keeper.getChildren(logPath());
    std::ranges::sort(entries);
    for (size_t start = 0; start < entries.size() && !result.uids.empty(); start += entries_in_one_read)
    {
        Strings paths;
        for (size_t i = start; i < std::min(start + entries_in_one_read, entries.size()); ++i)
            paths.push_back(logPath() + "/" + entries[i]);
        auto records = keeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            /// A cleaner has removed it. Its parts are in `retired`, or their objects are gone.
            if (records[i].error == Error::ZNONODE)
                continue;
            checkRead(records[i], paths[i]);
            for (const auto & part : parseRecord<LogEntry>(records[i].data).removed)
                erase_owned(part.uid);
        }
    }
    std::ranges::for_each(keeper.getChildren(tablePath() + "/retired"), erase_owned);
    if (result.uids.empty())
        return result;

    /// Nothing below can be true unless something is damaged. Then each deletion would be one too many.
    Strings parts;
    for (const auto & directory : {partsPath(), detachedPath()})
        for (const auto & name : keeper.getChildren(directory))
            parts.push_back(directory + "/" + name);
    for (size_t start = 0; start < parts.size(); start += records_in_one_read)
    {
        const Strings paths(parts.begin() + start, parts.begin() + std::min(start + records_in_one_read, parts.size()));
        auto records = keeper.tryGet(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (records[i].error == Error::ZNONODE)
                continue;
            checkRead(records[i], paths[i]);
            const auto record = parseRecord<PartRecord>(records[i].data);
            if (result.uids.contains(record.uid)
                || std::ranges::any_of(record.deps, [&](const auto & dep) { return result.uids.contains(dep.uid); }))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The part {} uses objects that seem to belong to nobody", paths[i]);
        }
    }
    const Strings uids(result.uids.begin(), result.uids.end());
    Strings references;
    for (const auto & uid : uids)
        references.push_back(referencesPath(uid));
    auto referrers = keeper.tryGetChildren(references);
    for (size_t i = 0; i < references.size(); ++i)
    {
        if (referrers[i].error == Error::ZNONODE)
            continue;
        checkRead(referrers[i], references[i]);
        if (!referrers[i].names.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "There are references to {}, which has no record", uids[i]);
    }

    /// After a drop, missing records would prove nothing. After a recovery in another Keeper, the parts there use the objects of this table.
    auto last_reads = keeper.tryGet(Strings{markerPath(), replacedPath()});
    checkMarkerRead(last_reads[0], markerPath(), joined.marker_czxid, tablePath());
    if (last_reads[1].error != Error::ZNONODE)
    {
        checkRead(last_reads[1], replacedPath());
        throwRecoveredElsewhere(tablePath());
    }
    return result;
}

String SharedMergeTreeKeeper::recordPath(const Garbage & garbage) const
{
    return garbage.sequence ? logPath(*garbage.sequence) : retiredPath(garbage.parts.at(0).uid);
}

SharedMergeTreeKeeper::CleaningPlan SharedMergeTreeKeeper::beginCleaning(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, std::span<const Garbage> batch) const
{
    UnorderedSetWithMemoryTracking<std::string_view> uids;
    for (const auto & garbage : batch)
    {
        /// Another session can read from a Keeper node that lags. Then a reference that was added before the part was removed could
        /// be missing.
        if (garbage.session_id != keeper.getClientID())
            throw Coordination::Exception(
                Error::ZSESSIONEXPIRED, "The garbage of the table {} was found in another session", tablePath());
        for (const auto & part : garbage.parts)
            if (!uids.insert(part.uid).second)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Two records of removed parts of the table {} name the part {}, one of them is {}",
                    tablePath(), part.uid, recordPath(garbage));
    }

    while (true)
    {
        CleaningPlan result;
        /// All of this is one moment. Nobody can add a reference to a part that is in no table, so what has none now never gets one. The marker
        /// is read together with them: after a drop, missing references would prove nothing.
        Requests requests{
            zkutil::makeExistsRequest(markerPath()),
            /// If all parts are in the list already, no multi checks this.
            zkutil::makeExistsRequest(replacedPath()),
            zkutil::makeGetRequest(cleaningPath())};
        const size_t first_record = requests.size();
        for (const auto & garbage : batch)
        {
            requests.push_back(zkutil::makeExistsRequest(recordPath(garbage)));
            for (const auto & part : garbage.parts)
                requests.push_back(zkutil::makeListRequest(referencesPath(part.uid)));
            for (const auto & part : garbage.parts)
                for (const auto & dep : part.deps)
                    requests.push_back(zkutil::makeExistsRequest(referencePath(dep.uid, part.uid)));
        }
        /// The returned code only repeats the first error of a single read. These are checked below.
        Responses reads;
        keeper.tryMulti(requests, reads);
        if (reads.at(0)->error == Error::ZNONODE || getRead<Coordination::ExistsResponse>(requests, reads, 0).stat.czxid != joined.marker_czxid)
            throwDropped(tablePath());
        if (reads.at(1)->error != Error::ZNONODE)
        {
            checkRead(*reads[1], requests[1]->getPath());
            throwRecoveredElsewhere(tablePath());
        }
        const auto & list = getRead<Coordination::GetResponse>(requests, reads, 2);
        result.list = parseRecord<Cleaning>(list.data);
        result.list_version = list.stat.version;
        const auto being_deleted = toSet(result.list.uids);

        size_t index = first_record;
        for (const auto & garbage : batch)
        {
            const size_t record_index = index;
            const size_t first_reference = record_index + 1;
            const size_t first_own_reference = first_reference + garbage.parts.size();
            index = first_own_reference;
            for (const auto & part : garbage.parts)
                index += part.deps.size();

            if (reads.at(record_index)->error == Error::ZNONODE)
            {
                if (garbage.sequence)
                    result.finished_entries.push_back(*garbage.sequence);
                continue;
            }
            checkRead(*reads[record_index], requests[record_index]->getPath());

            /// They go together with the record of their part. Without one of them, somebody could have deleted objects that were in use.
            for (size_t i = first_own_reference; i < index; ++i)
            {
                if (reads.at(i)->error == Error::ZNONODE)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "Missing reference {} of a part that {} removes", requests[i]->getPath(), recordPath(garbage));
                checkRead(*reads[i], requests[i]->getPath());
            }

            CleaningPlan::Record record{.garbage = garbage, .unreferenced = {}, .referenced = {}, .empty_references = {}};
            Strings new_uids;
            for (size_t i = 0; i < garbage.parts.size(); ++i)
            {
                const auto & part = garbage.parts[i];
                const size_t reference = first_reference + i;
                const bool has_node = reads.at(reference)->error != Error::ZNONODE;
                const bool is_listed = being_deleted.contains(part.uid);
                if (!has_node || getRead<Coordination::ListResponse>(requests, reads, reference).names.empty())
                {
                    record.unreferenced.push_back(part);
                    if (has_node)
                        record.empty_references.push_back(requests[reference]->getPath());
                    if (!is_listed)
                        new_uids.push_back(part.uid);
                    continue;
                }
                if (is_listed || !garbage.sequence)
                    throw Exception(ErrorCodes::CORRUPTED_DATA,
                        "The part {} at {} has got a reference after it was found to have none", part.uid, recordPath(garbage));
                record.referenced.push_back(part);
            }

            /// The first one can be larger than the list should be. It is never split, so it would not go otherwise. And one that was begun
            /// has to be finished, also if a reference to another part of it has gone since.
            const size_t listed = result.list.uids.size();
            const size_t room = max_uids_in_list - std::min(listed, max_uids_in_list);
            const bool is_begun = new_uids.size() < record.unreferenced.size();
            if (!is_begun && new_uids.size() > room && (!result.records.empty() || listed > max_uids_in_list))
                continue;
            result.list.uids.insert(result.list.uids.end(), new_uids.begin(), new_uids.end());
            result.records.push_back(std::move(record));
        }
        if (result.list.uids.size() == being_deleted.size())
            return result;

        FailPointInjection::pauseFailPoint(FailPoints::smt_cleaner_pause_before_announcement);
        /// Without the check of the record, a slow cleaner could add a part that nobody ever removes from the list.
        Requests ops{checkMarker(joined)};
        for (const auto & record : result.records)
            ops.emplace_back(zkutil::makeCheckRequest(recordPath(record.garbage), -1));
        checkNotReplaced(ops);
        ops.emplace_back(zkutil::makeSetRequest(cleaningPath(), serializeRecord(result.list), result.list_version));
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
        const bool is_finished_elsewhere = code == Error::ZNONODE && failed <= result.records.size();
        if (!is_finished_elsewhere && code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, ops, responses);
        /// Another cleaner has changed the list or finished a record. A reference can be gone by now, so the division is made again.
    }
}

bool SharedMergeTreeKeeper::finishCleaning(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const CleaningPlan & plan) const
{
    /// All records come first. If one of them is gone, nothing that belongs to it is there any more.
    Requests ops{checkMarker(joined)};
    for (const auto & record : plan.records)
        ops.emplace_back(zkutil::makeRemoveRequest(recordPath(record.garbage), -1));

    UnorderedSetWithMemoryTracking<std::string_view> deleted;
    for (const auto & record : plan.records)
    {
        for (const auto & part : record.referenced)
            ops.emplace_back(zkutil::makeCreateRequest(retiredPath(part.uid), serializeRecord(Retired{part, {}}), zkutil::CreateMode::Persistent));
        for (const auto & part : record.unreferenced)
            deleted.insert(part.uid);
    }
    const size_t list_index = ops.size();
    if (!deleted.empty())
    {
        auto list = plan.list;
        std::erase_if(list.uids, [&](const auto & uid) { return deleted.contains(uid); });
        ops.emplace_back(zkutil::makeSetRequest(cleaningPath(), serializeRecord(list), plan.list_version));
    }
    for (const auto & record : plan.records)
    {
        /// The objects of these parts are gone, so they do not use the ones of others any more. Afterwards the owners can go, too.
        for (const auto & part : record.unreferenced)
            for (const auto & dep : part.deps)
                ops.emplace_back(zkutil::makeRemoveRequest(referencePath(dep.uid, part.uid), -1));
        for (const auto & path : record.empty_references)
            ops.emplace_back(zkutil::makeRemoveRequest(path, -1));
    }
    checkNotReplaced(ops);

    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZOK)
        return true;
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
    const auto failed = zkutil::getFailedOpIndex(code, responses);
    if (failed == 0)
        throwDropped(tablePath());
    /// Somebody else has finished this record.
    if (code == Error::ZNONODE && failed <= plan.records.size())
        return false;
    if (failed != list_index || code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, responses);
    return false;
}

bool SharedMergeTreeKeeper::InactiveEpoch::isUnusedUntil(const InactiveEpoch & later) const
{
    return epoch == later.epoch && czxid == later.czxid && pzxid == later.pzxid && position_version == later.position_version
        && (is_behind || alive_version == later.alive_version);
}

VectorWithMemoryTracking<SharedMergeTreeKeeper::InactiveEpoch> SharedMergeTreeKeeper::findInactiveEpochs(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, UInt64 max_log_entries) const
{
    Strings epochs;
    if (keeper.tryGetChildren(tablePath() + "/epochs", epochs) == Error::ZNONODE)
        throwDropped(tablePath());
    std::erase(epochs, joined.epoch);
    Strings active_paths;
    for (const auto & epoch : epochs)
        active_paths.push_back(activePath(epoch));
    auto active = keeper.exists(active_paths);
    Strings candidates;
    for (size_t i = 0; i < epochs.size(); ++i)
        if (active[i].error == Error::ZNONODE)
            candidates.push_back(epochs[i]);
    if (candidates.empty())
        return {};

    /// The newest entry and the position have to be of the same moment, and so do `active` and what changes when it is created.
    static constexpr size_t first_epoch = 2;
    static constexpr size_t reads_for_epoch = 4;
    Requests requests{zkutil::makeGetRequest(markerPath()), zkutil::makeListRequest(logPath())};
    for (const auto & epoch : candidates)
    {
        requests.push_back(zkutil::makeGetRequest(epochPath(epoch)));
        requests.push_back(zkutil::makeGetRequest(activePath(epoch)));
        requests.push_back(zkutil::makeGetRequest(alivePath(epoch)));
        requests.push_back(zkutil::makeGetRequest(positionPath(epoch)));
    }
    /// The returned code only repeats the first error of a single read. These are checked below.
    Responses responses;
    keeper.tryMulti(requests, responses);
    auto get = [&](size_t index) -> const Coordination::GetResponse &
    {
        return dynamic_cast<const Coordination::GetResponse &>(*responses.at(index));
    };

    for (size_t i = 0; i < first_epoch; ++i)
    {
        const auto error = responses.at(i)->error;
        if (error == Error::ZNONODE)
            throwDropped(tablePath());
        if (error != Error::ZOK)
            throw Coordination::Exception::fromPath(error, requests[i]->getPath());
    }
    if (get(0).stat.czxid != joined.marker_czxid)
        throwDropped(tablePath());
    Int64 newest = -1;
    for (const auto & name : dynamic_cast<const Coordination::ListResponse &>(*responses[1]).names)
        newest = std::max(newest, parseLogName(name));

    VectorWithMemoryTracking<InactiveEpoch> result;
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        const size_t index = first_epoch + reads_for_epoch * i;
        for (size_t j = 0; j < reads_for_epoch; ++j)
            if (const auto error = responses.at(index + j)->error; error != Error::ZOK && error != Error::ZNONODE)
                throw Coordination::Exception::fromPath(error, requests[index + j]->getPath());
        /// It was closed since the list was read, or the replica is back.
        if (responses[index]->error == Error::ZNONODE || responses[index + 1]->error == Error::ZOK)
            continue;
        for (size_t j = 2; j < reads_for_epoch; ++j)
            if (responses[index + j]->error == Error::ZNONODE)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing SharedMergeTree node {}", requests[index + j]->getPath());

        const auto & node = get(index);
        const auto record = parseRecord<Epoch>(node.data);
        const auto position = parseRecord<Position>(get(index + 3).data);
        InactiveEpoch epoch;
        epoch.epoch = candidates[i];
        epoch.replica = record.replica;
        epoch.session_timeout_ms = record.session_timeout_ms;
        epoch.czxid = node.stat.czxid;
        epoch.pzxid = node.stat.pzxid;
        epoch.alive_version = get(index + 2).stat.version;
        epoch.position_version = get(index + 3).stat.version;
        /// A replica that is still joining has applied nothing and holds back the whole log.
        epoch.is_behind = position.applied < 0 || static_cast<UInt64>(std::max<Int64>(0, newest - position.applied)) > max_log_entries;
        result.push_back(std::move(epoch));
    }
    return result;
}

bool SharedMergeTreeKeeper::closeInactiveEpoch(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const InactiveEpoch & epoch, const LogEntry & close) const
{
    if (close.type != "close epoch" || close.closed != epoch.epoch || close.epoch != joined.epoch || epoch.epoch == joined.epoch)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a log entry of epoch {} that closes epoch {}", joined.epoch, epoch.epoch);

    const auto path = epochPath(epoch.epoch);
    const auto proof = tablePath() + "/closed_epochs/" + epoch.epoch;
    Requests ops{
        checkEpoch(joined),
        /// Not the version of the children: each sign of life changes that one, too.
        zkutil::makeCheckRequest(path, -1, false, Coordination::Stat{
            .czxid = epoch.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = -1,
            .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = epoch.pzxid}),
        zkutil::makeRemoveRequest(alivePath(epoch.epoch), epoch.is_behind ? -1 : epoch.alive_version),
        /// A replica that has written a position since then has caught up, or at least it tries to.
        zkutil::makeRemoveRequest(positionPath(epoch.epoch), epoch.position_version),
        /// Fails if `active` is there.
        zkutil::makeRemoveRequest(path, -1),
        zkutil::makeCreateRequest(proof, serializeRecord(ClosedEpoch{close.created, {}}), zkutil::CreateMode::Persistent),
        zkutil::makeCreateRequest(tablePath() + "/log/log-", serializeRecord(close), zkutil::CreateMode::PersistentSequential)};
    checkNotReplaced(ops);
    Responses responses;
    const auto code = tryWrite(keeper, ops, responses);
    if (code == Error::ZOK)
        return true;
    if (code != Error::ZNONODE && code != Error::ZBADVERSION && code != Error::ZNOTEMPTY)
        zkutil::KeeperMultiException::check(code, ops, responses);
    if (zkutil::getFailedOpIndex(code, responses) == 0)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "The epoch {} of the table {} was closed", joined.epoch, tablePath());
    return false;
}

SharedMergeTreeKeeper::CompactResult SharedMergeTreeKeeper::compactClosedEpochs(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    const auto list_path = tablePath() + "/closed_epochs";
    Coordination::Stat stat;
    if (!keeper.exists(list_path, &stat))
        throwDropped(tablePath());
    if (static_cast<size_t>(stat.numChildren) < min_proofs_to_compact)
        return CompactResult::Nothing;

    const Requests requests{zkutil::makeGetRequest(markerPath()), zkutil::makeGetRequest(list_path), zkutil::makeListRequest(list_path)};
    Responses responses;
    keeper.tryMulti(requests, responses);
    for (size_t i = 0; i < requests.size(); ++i)
    {
        const auto error = responses.at(i)->error;
        if (error == Error::ZNONODE)
            throwDropped(tablePath());
        if (error != Error::ZOK)
            throw Coordination::Exception::fromPath(error, requests[i]->getPath());
    }
    if (dynamic_cast<const Coordination::GetResponse &>(*responses[0]).stat.czxid != joined.marker_czxid)
        throwDropped(tablePath());
    const auto & list = dynamic_cast<const Coordination::GetResponse &>(*responses[1]);
    const auto & nodes = dynamic_cast<const Coordination::ListResponse &>(*responses[2]).names;
    auto closed = parseRecord<ClosedEpochs>(list.data);
    if (closed.epochs.size() >= max_epochs_in_list)
        return CompactResult::Full;

    const size_t moved = std::min({nodes.size(), max_epochs_in_list - closed.epochs.size(), zkutil::MULTI_BATCH_SIZE});
    Requests ops{checkMarker(joined)};
    for (size_t i = 0; i < moved; ++i)
    {
        closed.epochs.push_back(nodes[i]);
        ops.emplace_back(zkutil::makeRemoveRequest(list_path + "/" + nodes[i], -1));
    }
    ops.emplace_back(zkutil::makeSetRequest(list_path, serializeRecord(closed), list.stat.version));
    checkNotReplaced(ops);
    Responses results;
    const auto code = tryWrite(keeper, ops, results);
    if (code == Error::ZOK)
        return CompactResult::Moved;
    if (code != Error::ZNONODE && code != Error::ZBADVERSION)
        zkutil::KeeperMultiException::check(code, ops, results);
    if (zkutil::getFailedOpIndex(code, results) == 0)
        throwDropped(tablePath());
    return CompactResult::Nothing;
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
            checkNotReplaced(ops);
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
        Requests ops{checkMarker(joined), zkutil::makeSetRequest(blockNumbersPath(partition), serializeRecord(numbers), view.version)};
        checkNotReplaced(ops);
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

String SharedMergeTreeKeeper::explainLongLog(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & own_replica, Int64 applied, Int64 newest_entry,
    UInt64 max_log_entries) const
{
    auto is_late = [&](Int64 position)
    {
        return position < 0 || static_cast<UInt64>(std::max<Int64>(0, newest_entry - position)) > max_log_entries;
    };

    /// The replica that asks can be stuck, so it does not know the newest entry. The numbers have no gaps.
    if (const Int64 limit = applied + static_cast<Int64>(max_log_entries) + 1; newest_entry < limit && keeper.exists(logPath(limit)))
        newest_entry = limit;

    const auto epochs = keeper.getChildren(tablePath() + "/epochs");
    Strings paths;
    for (const auto & epoch : epochs)
    {
        if (epoch == joined.epoch)
            continue;
        paths.push_back(epochPath(epoch));
        paths.push_back(positionPath(epoch));
    }
    auto reads = keeper.tryGet(paths);
    Int64 lowest = applied;
    String replica = own_replica;
    for (size_t i = 0; i < paths.size(); i += 2)
    {
        /// The epoch was closed since the list was read.
        if (reads[i].error == Error::ZNONODE || reads[i + 1].error == Error::ZNONODE)
            continue;
        checkRead(reads[i], paths[i]);
        checkRead(reads[i + 1], paths[i + 1]);
        const auto position = parseRecord<Position>(reads[i + 1].data).applied;
        if (position >= lowest)
            continue;
        lowest = position;
        replica = parseRecord<Epoch>(reads[i].data).replica;
    }
    if (lowest < 0)
        return fmt::format("the replica {} has not finished joining the table and needs all of it", replica);
    if (is_late(lowest))
        return fmt::format("the replica {} has applied it only to the entry {} of {}", replica, lowest, newest_entry);

    if (has_recovery)
        if (const auto recovery = parseRecord<Recovery>(keeper.get(recoveryPath())); is_late(recovery.position))
            return fmt::format("the state of the table in the object storage contains it only to the entry {} of {}, and a recovery without "
                "Keeper needs the rest", recovery.position, newest_entry);

    /// No replica is behind, so nobody should remove one.
    String data;
    if (!keeper.tryGet(lastCleaningPath(), data))
        return "its entries wait for the cleaner, and no round of cleaning has ended yet";
    const auto last_cleaning = parseRecord<LastCleaning>(data);
    if (last_cleaning.error)
        return fmt::format("its entries wait for the cleaner, and the last round of cleaning on the replica {} has failed: {}",
            last_cleaning.replica, *last_cleaning.error);
    return "its entries wait for the cleaner, which keeps the parts that they have removed for some time, or as long as somebody uses them";
}

void SharedMergeTreeKeeper::writeLastCleaning(
    zkutil::ZooKeeper & keeper, const JoinedEpoch & joined, const String & replica, Int64 now, std::string_view error,
    const std::optional<Sweep> & sweep) const
{
    auto shorten = [](std::string_view text)
    {
        size_t size = std::min(text.size(), LastCleaning::max_error_size);
        /// Not in the middle of a character of UTF-8.
        while (size && size < text.size() && (static_cast<UInt8>(text[size]) & 0xC0) == 0x80)
            --size;
        return String(text.substr(0, size));
    };

    const auto path = lastCleaningPath();
    String data;
    Coordination::Stat stat;
    const bool exists = keeper.tryGet(path, data, &stat);

    LastCleaning record;
    if (exists)
    {
        try
        {
            record = parseRecord<LastCleaning>(data);
        }
        catch (const Exception & e)
        {
            /// A good round repairs it. The time of the last sweep is lost then, so the next one comes earlier.
            if (!error.empty() || !isDamagedRecord(e))
                throw;
        }
    }
    record.replica = replica;
    record.error.reset();
    if (error.empty())
        record.finished = now;
    else
        record.error = shorten(error);
    if (sweep)
    {
        record.swept = sweep->started;
        record.sweep_error.reset();
        if (!sweep->error.empty())
            record.sweep_error = shorten(sweep->error);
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

SharedMergeTreeKeeper::SweepTimes SharedMergeTreeKeeper::readSweepTimes(zkutil::ZooKeeper & keeper, const JoinedEpoch & joined) const
{
    keeper.sync(tablePath());
    auto lists = keeper.getChildren(Strings{logPath(), tablePath() + "/epochs"});
    const auto newest = std::ranges::max_element(lists[0].names, {}, parseLogName);
    if (newest == lists[0].names.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The log of the table {} is empty", tablePath());

    Strings paths{markerPath(), lastCleaningPath(), tablePath() + "/format", logPath() + "/" + *newest};
    const size_t first_position = paths.size();
    for (const auto & epoch : lists[1].names)
        paths.push_back(positionPath(epoch));
    auto reads = keeper.tryGet(paths);
    checkMarkerRead(reads[0], paths[0], joined.marker_czxid, tablePath());

    SweepTimes result;
    if (reads[1].error != Error::ZNONODE)
    {
        checkRead(reads[1], paths[1]);
        const auto last = parseRecord<LastCleaning>(reads[1].data);
        result.swept = last.swept;
        result.has_error = last.sweep_error.has_value();
    }
    checkRead(reads[2], paths[2]);
    result.feature_without_sweep = findFeatureWithoutSweep(parseRecord<Format>(reads[2].data));
    /// Without entries that wait for cleaning, a replica writes its position only after a discard. An entry or an epoch can be gone
    /// since the lists were read. Then there is another one that is newer.
    for (size_t i = first_position - 1; i < paths.size(); ++i)
    {
        if (reads[i].error == Error::ZNONODE)
            continue;
        checkRead(reads[i], paths[i]);
        result.last_change = std::max(result.last_change, reads[i].stat.mtime / 1000);
    }
    return result;
}

}
