#include <Storages/SharedMergeTree/RecoveryIndex.h>

#include <Storages/SharedMergeTree/RecordValidation.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/SetWithMemoryTracking.h>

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
    auto table = objects.tryRead<TableObject>("table");
    if (!table && required)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing recovery/{}/table for the table at {}", incarnation, table_path);
    if (table && (table->incarnation != incarnation || table->table_path != table_path))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object recovery/{}/table describes another table than the one at {}", incarnation, table_path);
    return table;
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

        std::optional<IncarnationEnd> previous_end;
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
            if (previous_end)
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

            auto end = objects.tryRead<IncarnationEnd>("end");
            auto table = readTable(objects, current, table_path, /*required=*/ !end);
            if (previous_end && table && table->root_id != previous_end->root_id)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong root id of the successor {} at {}", current, table_path);
            if (!end)
            {
                result.current.emplace(current, std::move(*table));
                return;
            }
            if (!end->successor)
            {
                if ((table && end->root_id != table->root_id) || (previous_end && end->root_id != previous_end->root_id))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong root id of the dropped table {} at {}", current, table_path);
                return;
            }

            previous_table = std::move(table);
            previous = std::move(current);
            current = *end->successor;
            previous_end = std::move(end);
        }
    };

    const auto hash = getRecoveryIndexName(table_path);
    for (const auto & name : index.list())
    {
        check_cancelled();
        RecordIO::checkUUID(name);
        const auto entry = index.tryRead<RecoveryIndexEntry>(name);
        if (!entry || getRecoveryIndexName(entry->table_path) != hash)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing or misplaced recovery index entry {} for the path {}", name, table_path);
        checkKeeperPath(entry->table_path);
        if (entry->table_path != table_path || real.contains(name))
            continue;

        /// Walk each history once, from its original `CREATE`. This also covers a listing that contains only the entry
        /// of an attempt that lost. Its own end will never exist, but its predecessor may have been dropped already.
        const auto history = get_objects(name).tryRead<Predecessors>("predecessors");
        follow(history ? history->predecessors.front().incarnation : name);
        if (!real.contains(name))
        {
            if (!history || !real.contains(history->predecessors.back().incarnation))
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown predecessor of the recovery attempt {} at {}", name, table_path);
            result.attempts.emplace(name, *readTable(get_objects(name), name, table_path, /*required=*/ true));
        }
    }
    return result;
}

}
