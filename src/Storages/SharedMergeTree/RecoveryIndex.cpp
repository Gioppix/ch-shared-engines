#include <Storages/SharedMergeTree/RecoveryIndex.h>

#include <Storages/SharedMergeTree/RecordValidation.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryRight.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <IO/SharedThreadPools.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>

#include <algorithm>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

namespace
{

std::optional<TableObject> readTable(
    const SharedMergeTreeRecoveryObjects & objects, const String & incarnation, const String & table_path, bool required)
{
    auto table = objects.tryRead<TableObject>("table", /*is_expected=*/ required);
    if (!table && required)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing recovery/{}/table for the table at {}", incarnation, table_path);
    if (table && (table->incarnation != incarnation || table->table_path != table_path))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object recovery/{}/table describes another table than the one at {}", incarnation, table_path);
    return table;
}

/// The incarnations in the index that were not simply dropped. Usually that is one at most, but the index has an entry for each table that
/// was ever dropped at this path. So this reads as little as possible of them, and in parallel. A table that came back after it was dropped
/// is not in the result, but its successor is, because that has an entry of its own.
VectorWithMemoryTracking<String> readUnfinished(
    const String & table_path,
    const SharedMergeTreeRecoveryObjects & index,
    const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects,
    const std::function<void()> & check_cancelled)
{
    struct Listed
    {
        String name;
        std::optional<RecoveryIndexEntry> entry;
        std::optional<IncarnationEnd> end;
    };
    VectorWithMemoryTracking<Listed> listed;
    for (auto & name : index.list())
    {
        RecordIO::checkUUID(name);
        listed.emplace_back(std::move(name));
    }

    ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::REMOTE_FS_READ_THREAD_POOL);
    for (auto & current : listed)
    {
        check_cancelled();
        runner.enqueueAndKeepTrack([&, &one = current]
        {
            one.entry = index.tryRead<RecoveryIndexEntry>(one.name, /*is_expected=*/ true);
            if (!one.entry || one.entry->table_path == table_path)
                one.end = get_objects(one.name).tryRead<IncarnationEnd>("end");
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    const auto hash = getRecoveryIndexName(table_path);
    VectorWithMemoryTracking<String> result;
    for (auto & [name, entry, end] : listed)
    {
        /// The entry of a dropped table can be deleted after the listing. Its end is never deleted.
        if (!entry && end && !end->successor)
            continue;
        if (!entry)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The recovery index entry {} for the path {} has disappeared since the listing. "
                "Another server can have cleaned up after a recovery, so try again", name, table_path);
        if (getRecoveryIndexName(entry->table_path) != hash)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Misplaced recovery index entry {} for the path {}", name, table_path);
        checkKeeperPath(entry->table_path);
        if (entry->table_path == table_path && (!end || end->successor))
            result.emplace_back(std::move(name));
    }
    return result;
}

}

/// An incarnation that has been released can have only the permanent objects left. In particular, its `table` can be gone.
/// A successor always has its complete list of predecessors, including the direct one.
RecoveryIndex readRecoveryIndex(
    const String & table_path,
    const SharedMergeTreeRecoveryObjects & index,
    const std::function<SharedMergeTreeRecoveryObjects(const String &)> & get_objects,
    const std::function<void()> & check_cancelled)
{
    RecoveryIndex result;
    SetWithMemoryTracking<String> real;

    auto follow = [&](String current)
    {
        if (real.contains(current))
            return;

        std::optional<IncarnationDecision> previous_decision;
        std::optional<TableObject> previous_table;
        String previous;
        Predecessors history;
        while (true)
        {
            check_cancelled();
            if (!real.insert(current).second)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Cycle in the successors of the table at {} at incarnation {}", table_path, current);
            const auto objects = get_objects(current);
            auto predecessors = objects.tryRead<Predecessors>("predecessors");
            if (previous_decision)
            {
                if (!predecessors || predecessors->predecessors.size() != history.predecessors.size() + 1
                    || predecessors->predecessors.back().incarnation != previous
                    || !std::equal(history.predecessors.begin(), history.predecessors.end(), predecessors->predecessors.begin()))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong predecessors of the successor {} of {} at {}", current, previous, table_path);
                const auto & direct = predecessors->predecessors.back();
                if (previous_table && (direct.root_id != previous_table->root_id || direct.shards != previous_table->shards))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong root or shard count for predecessor {} of {} at {}", previous, current, table_path);
                history = std::move(*predecessors);
            }
            else if (predecessors)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The first incarnation {} at {} has predecessors", current, table_path);

            auto decision = readDecision(current, objects);
            auto table = readTable(objects, current, table_path, /*required=*/ !decision);
            if (previous_decision && table && table->root_id != previous_decision->root_id)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong root id of the successor {} at {}", current, table_path);
            if (!decision)
            {
                result.current.emplace(current, std::move(*table));
                return;
            }
            if (const auto & dropped_by = decision->dropped_by;
                dropped_by && ((table && *dropped_by != table->root_id) || (previous_decision && *dropped_by != previous_decision->root_id)))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong root id of the dropped table {} at {}", current, table_path);
            /// This version has no statement that brings a dropped table back. But a later one can have done it, and the successor must not be
            /// taken for an attempt that has lost: `CREATE` would make an empty table over it.
            if (!decision->successor)
                return;

            previous_table = std::move(table);
            previous = std::move(current);
            current = *decision->successor;
            previous_decision = std::move(decision);
        }
    };

    for (const auto & name : readUnfinished(table_path, index, get_objects, check_cancelled))
    {
        check_cancelled();
        if (real.contains(name))
            continue;

        /// Walk each history once, from its original `CREATE`. This also covers a listing that contains only the entry
        /// of an attempt that lost. Its own end will never exist, but its predecessor may have been dropped already.
        const auto history = get_objects(name).tryRead<Predecessors>("predecessors");
        follow(history ? history->predecessors.front().incarnation : name);
        if (!real.contains(name))
        {
            if (!history || !real.contains(history->predecessors.back().incarnation))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown predecessor of the recovery attempt {} at {}", name, table_path);
            /// After the decision for another successor, or for a drop, the objects of the attempt can be deleted.
            const bool is_undecided = result.current.contains(history->predecessors.back().incarnation);
            if (auto table = readTable(get_objects(name), name, table_path, /*required=*/ is_undecided))
                result.attempts.emplace(name, std::move(*table));
        }
    }
    return result;
}

}
