#include <Storages/SharedMergeTree/RecoveryChain.h>

#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>

#include <algorithm>
#include <utility>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

namespace
{

using Names = VectorWithMemoryTracking<String>;

constexpr size_t max_parts_in_segment = 1000;
constexpr size_t min_deltas_to_read_in_parallel = 8;

String randomID()
{
    return getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType());
}

/// The newest base, or the first state if there is none. A base is only written at the end of a delta of this chain, after `T/recovery` has
/// reached it. So nothing has to be compared with the deltas before it. They may be missing, or a delayed request may have written
/// one of them again, with an earlier or a later end than the deleted one had.
StateName parseStateName(const String & name)
{
    try
    {
        return StateName::parse(name);
    }
    catch (Exception & e)
    {
        e.addMessage("The directory of the recovery contains the object {}, which no server has written", name);
        throw;
    }
}

StateName findBeginning(const Names & names, const StateName & first)
{
    StateName result = first;
    for (const auto & name : names)
    {
        if (!name.starts_with("base-"))
            continue;
        auto base = parseStateName(name);
        if (base.generation != first.generation || base.position <= first.position)
            continue;
        /// Two bases at one position have the same content.
        if (result.is_first || base.position > result.position || (base.position == result.position && base.id < result.id))
            result = std::move(base);
    }
    return result;
}

void append(RecoveryChain & chain, Delta && delta)
{
    if (delta.entries.front().number != chain.position + 1 || delta.from_id != chain.id)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The recovery chain that begins with {} has the entry {} at position {}, but the next delta begins after the entry {} at position {}",
            chain.beginning, chain.id, chain.position, delta.from_id, delta.entries.front().number - 1);
    chain.position = delta.entries.back().number;
    chain.id = parseEntryOfDelta(delta.entries.back().text).id;
    chain.deltas.emplace_back(std::move(delta));
}

std::optional<StateName> tryReadFirst(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation)
{
    const auto start = objects.tryRead<GenerationStart>(getGenerationStartName(generation), /*is_expected=*/ true);
    if (!start)
        return {};
    auto first = StateName::parse(start->first);
    if (first.generation != generation)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Generation {} cannot start with {}", generation, start->first);
    return first;
}

enum class Step
{
    /// The chain ends here.
    End,
    /// Another delta has been written meanwhile.
    GoOn,
    /// Meanwhile a new base has replaced the beginning. Then objects that were read can be too old, and others can be missing.
    StartAgain,
};

/// After the last delta was read that begins where the one before ends. Replaces `names` by a new listing.
Step findNextStep(
    const SharedMergeTreeRecoveryObjects & objects, const StateName & first, const StateName & beginning, Int64 position, Names & names)
{
    names = objects.list();
    if (findBeginning(names, first) != beginning)
        return Step::StartAgain;

    const auto next = getDeltaName(first.generation, position);
    const auto prefix = next.substr(0, next.rfind('-') + 1);
    if (std::ranges::contains(names, next))
        return Step::GoOn;
    const auto later = std::ranges::find_if(names, [&](const auto & name) { return name.starts_with(prefix) && name > next; });
    if (later == names.end())
        return Step::End;

    /// A listing with several pages does not show one moment. If the delta was deleted meanwhile, there is a newer base now. It can also have been
    /// written meanwhile, before the later one.
    const auto existing = *later;
    names = objects.list();
    if (findBeginning(names, first) != beginning)
        return Step::StartAgain;
    if (std::ranges::contains(names, next))
        return Step::GoOn;
    throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but {} exists", next, existing);
}

TableState checkState(TableState state, const StateName & name)
{
    if (state.generation != name.generation || state.position != name.position)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "{} contains position {} of generation {}", name.toString(), state.position, state.generation);
    return state;
}

/// Where the deltas begin that the listing has from `position` on, in this order.
VectorWithMemoryTracking<Int64> findDeltas(const Names & names, UInt64 generation, Int64 position)
{
    const auto from = getDeltaName(generation, position);
    const auto prefix = from.substr(0, from.rfind('-') + 1);
    VectorWithMemoryTracking<Int64> result;
    for (const auto & name : names)
    {
        if (!name.starts_with(prefix) || name < from)
            continue;
        Int64 begin = 0;
        if (!tryParse(begin, name.substr(prefix.size())) || getDeltaName(generation, begin) != name)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected recovery object {}", name);
        result.push_back(begin);
    }
    std::ranges::sort(result);
    return result;
}

/// The deltas from `beginning` on that the listing contains, if there are many. One after the other, they would take long. None that begins at `end` or later.
UnorderedMapWithMemoryTracking<String, Delta> readListedDeltas(
    const SharedMergeTreeRecoveryObjects & objects, const Names & names, const StateName & beginning, std::optional<Int64> end)
{
    Names listed;
    for (const auto begin : findDeltas(names, beginning.generation, beginning.position))
        if (!end || begin < *end)
            listed.push_back(getDeltaName(beginning.generation, begin));
    if (listed.size() < min_deltas_to_read_in_parallel)
        return {};

    VectorWithMemoryTracking<std::optional<Delta>> deltas(listed.size());
    ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::REMOTE_FS_READ_THREAD_POOL);
    for (size_t i = 0; i < listed.size(); ++i)
        runner.enqueueAndKeepTrack([&objects, &name = listed[i], &delta = deltas[i]] { delta = objects.tryRead<Delta>(name, /*is_expected=*/ true); });
    runner.waitForAllToFinishAndRethrowFirstError();

    UnorderedMapWithMemoryTracking<String, Delta> result;
    for (size_t i = 0; i < listed.size(); ++i)
        if (deltas[i])
            result.emplace(listed[i], std::move(*deltas[i]));
    return result;
}

}

std::optional<UInt64> findRecoverableGeneration(const SharedMergeTreeRecoveryObjects & objects)
{
    constexpr std::string_view prefix = "start-";
    UInt64 newest = 0;
    for (const auto & name : objects.list())
    {
        if (!name.starts_with(prefix))
            continue;
        UInt64 generation = 0;
        if (!tryParse(generation, name.substr(prefix.size())) || generation == 0 || getGenerationStartName(generation) != name)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected recovery object {}", name);
        newest = std::max(newest, generation);
    }
    if (!newest)
        return {};
    const auto end = objects.tryRead<GenerationEnd>(getGenerationEndName(newest));
    if (end && end->decision == "disabled")
        return {};
    return newest;
}

namespace
{

/// The chain that `names` shows, up to the delta that ends at `end` or after it, or to the real end. Returns nothing if a newer base has replaced the
/// beginning meanwhile. Then `names` has it.
std::optional<RecoveryChain> tryReadChain(
    const SharedMergeTreeRecoveryObjects & objects, const StateName & first, std::optional<Int64> end, Names & names)
{
    RecoveryChain chain;
    const auto beginning = findBeginning(names, first);
    chain.beginning = beginning.toString();
    auto state = objects.tryRead<TableState>(chain.beginning, /*is_expected=*/ true);
    if (!state)
    {
        names = objects.list();
        if (findBeginning(names, first) == beginning)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but the recovery chain begins with it", chain.beginning);
        return {};
    }
    chain.state = checkState(std::move(*state), beginning);
    chain.position = chain.state.position;
    chain.id = chain.state.id;

    auto listed = readListedDeltas(objects, names, beginning, end);
    auto read_next = [&] -> std::optional<Delta>
    {
        if (end && chain.position >= *end)
            return {};
        const auto name = getDeltaName(first.generation, chain.position);
        if (auto node = listed.extract(name))
            return std::move(node.mapped());
        return objects.tryRead<Delta>(name, /*is_expected=*/ std::ranges::contains(names, name));
    };

    while (true)
    {
        while (auto delta = read_next())
            append(chain, std::move(*delta));
        /// Also if the end is known: a newer base can have replaced what was read.
        const auto step = findNextStep(objects, first, beginning, chain.position, names);
        if (step == Step::StartAgain)
            return {};
        if (end && chain.position >= *end)
        {
            chain.deltas_after_end = findDeltas(names, first.generation, chain.position).size();
            return chain;
        }
        if (step == Step::End)
        {
            if (end)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "The object storage has the log of the generation {} only up to the entry {}, although it had everything up to {}",
                    first.generation, chain.position, *end);
            return chain;
        }
    }
}

}

std::optional<RecoveryChain> readRecoveryChain(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, ReadChain until)
{
    const auto first = tryReadFirst(objects, generation);
    if (!first)
        return {};

    auto names = objects.list();
    while (true)
    {
        std::optional<Int64> end;
        if (until == ReadChain::Listed)
        {
            const auto beginning = findBeginning(names, *first);
            const auto deltas = findDeltas(names, generation, beginning.position);
            /// Nobody knows the end of the last one before it is read, but it has at least one entry.
            end = deltas.empty() ? beginning.position : deltas.back() + 1;
        }
        if (auto chain = tryReadChain(objects, *first, end, names))
            return chain;
    }
}

std::optional<RecoveryChain> readRecoveryChainForBase(
    const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, Int64 position, size_t max_deltas,
    const std::function<bool(const BaseCandidate &)> & is_due)
{
    const auto first = tryReadFirst(objects, generation);
    if (!first)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object storage does not have the beginning of the generation {}", generation);

    auto names = objects.list();
    while (true)
    {
        BaseCandidate candidate{.beginning = findBeginning(names, *first).position, .end = position};
        const auto deltas = findDeltas(names, generation, candidate.beginning);
        candidate.deltas = std::ranges::lower_bound(deltas, position) - deltas.begin();
        if (candidate.deltas > max_deltas)
        {
            candidate.deltas = max_deltas;
            candidate.end = deltas[max_deltas];
        }
        candidate.deltas_after_end = deltas.size() - candidate.deltas;
        /// Somebody else can have written a base at this position, or after it.
        if (!is_due(candidate) || candidate.beginning >= candidate.end)
            return {};

        auto chain = tryReadChain(objects, *first, candidate.end, names);
        if (!chain)
            continue;
        if (chain->position != candidate.end)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The recovery chain that begins with {} has a delta that ends at position {}, but none that ends at {}",
                chain->beginning, chain->position, candidate.end);
        return chain;
    }
}

namespace
{

/// Sets `damaged` and returns nothing if the object is there, but damaged.
template <typename T>
std::optional<T> tryReadUnlessDamaged(
    const SharedMergeTreeRecoveryObjects & objects, const String & name, bool is_expected, std::optional<DamagedRecoveryObject> & damaged)
{
    try
    {
        return objects.tryRead<T>(name, is_expected);
    }
    catch (const DamagedRecoveryObjectException & e)
    {
        damaged = {.name = name, .error = e.message()};
        return {};
    }
}

}

std::optional<RecoveryChainEnd> readRecoveryChainEnd(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, Int64 position)
{
    const auto first = tryReadFirst(objects, generation);
    if (!first)
        return {};

    auto names = objects.list();
    while (true)
    {
        const auto beginning = findBeginning(names, *first);
        if (beginning.position > position)
            return RecoveryChainEnd{};

        /// The positions in the names have a fixed length, so the order of the names is the one of the positions.
        const auto next = getDeltaName(generation, position);
        const auto from = getDeltaName(generation, beginning.position);
        String last;
        size_t deltas = 0;
        for (const auto & name : names)
        {
            if (!name.starts_with(from.substr(0, from.rfind('-') + 1)) || name < from)
                continue;
            ++deltas;
            if (name < next && name > last)
                last = name;
        }

        std::optional<Int64> end;
        RecoveryChainEnd result;
        result.beginning = beginning.position;
        result.deltas = deltas;
        if (!last.empty())
        {
            if (const auto delta = tryReadUnlessDamaged<Delta>(objects, last, /*is_expected=*/ true, result.damaged))
            {
                end = delta->entries.back().number;
                result.id = parseEntryOfDelta(delta->entries.back().text).id;
            }
            else if (result.damaged)
            {
                /// Keeper only gets a position at which a delta ends, and the next one begins there. No name lies between, so this one ends there.
                end = position;
            }
        }
        else if (const auto state = tryReadUnlessDamaged<TableState>(objects, beginning.toString(), /*is_expected=*/ true, result.damaged))
        {
            const auto checked = checkState(*state, beginning);
            end = checked.position;
            result.id = checked.id;
        }
        else if (result.damaged)
        {
            end = beginning.position;
        }
        if (!end)
        {
            names = objects.list();
            if (findBeginning(names, *first) == beginning)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but no base has replaced it",
                    last.empty() ? beginning.toString() : last);
            continue;
        }
        if (*end < position)
        {
            /// Keeper gets the position after the delta was written, so this says nothing about Keeper. A base can have replaced the delta meanwhile.
            names = objects.list();
            if (findBeginning(names, *first) == beginning)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The object storage has the log of the generation {} only up to the entry {}, although "
                    "Keeper says that it has everything up to {}", generation, *end, position);
            continue;
        }
        if (*end != position)
            return RecoveryChainEnd{};

        /// Others can write deltas faster than they can be read here, so this does not follow them. Keeper is asked again after this, and whatever is
        /// written after the listing comes from a Keeper that has the entries.
        const auto listed = findDeltas(names, generation, position);
        const Int64 listed_end = listed.empty() ? position : listed.back() + 1;
        String last_id = result.id;
        Int64 last_position = position;
        auto read_next = [&] -> std::optional<Delta>
        {
            if (last_position >= listed_end)
                return {};
            const auto name = getDeltaName(generation, last_position);
            std::optional<DamagedRecoveryObject> damaged;
            auto delta = tryReadUnlessDamaged<Delta>(objects, name, /*is_expected=*/ std::ranges::contains(names, name), damaged);
            if (damaged)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "The object {} is damaged. According to Keeper, the object storage has the log only up to the entry {}, so this object can have "
                    "entries that Keeper has lost, and nobody can tell. If the bucket keeps versions, bring back the last good one. Otherwise, only "
                    "if Keeper was not restored from an older copy, copy the object to another place and delete it: no statement was confirmed with "
                    "it, and the servers write it again. If Keeper was restored, change nothing. See \"An object of the recovery is damaged\" in "
                    "`RUNBOOK.md`", name, position);
            return delta;
        };
        auto step = Step::GoOn;
        while (step == Step::GoOn)
        {
            while (auto delta = read_next())
            {
                /// Only this delta still says which entry the damaged object before it ends with. The caller compares it with Keeper.
                if (result.damaged && result.id.empty())
                    result.id = last_id = delta->from_id;
                if (delta->entries.front().number != last_position + 1 || delta->from_id != last_id)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "{} does not begin after the entry {}",
                        getDeltaName(generation, last_position), last_id);
                last_position = delta->entries.back().number;
                last_id = parseEntryOfDelta(delta->entries.back().text).id;
                result.ends.push_back(last_position);
                for (auto & entry : delta->entries)
                    result.entries.push_back(std::move(entry));
            }
            step = findNextStep(objects, *first, beginning, last_position, names);
            if (step == Step::GoOn && last_position >= listed_end)
                step = Step::End;
        }
        if (step == Step::End)
        {
            result.has_end = std::ranges::contains(names, incarnation_end_name);
            return result;
        }
    }
}

bool moveRecoveryChainEnd(RecoveryChainEnd & chain, const Recovery & before, const Recovery & now)
{
    if (now.state != "on" || now.generation != before.generation || now.position < before.position)
        return false;
    /// The object at the old position can be damaged, or a newer base can lie above it. Both are normal when the position has moved since.
    if (chain.id.empty() || chain.id != *before.id)
        return false;

    const Int64 end = before.position + static_cast<Int64>(chain.entries.size());
    if (now.position > end)
    {
        chain.id = *now.id;
        chain.entries.clear();
        chain.ends.clear();
    }
    else if (now.position > before.position)
    {
        const auto it = std::ranges::find(chain.ends, now.position);
        if (it == chain.ends.end())
            return false;
        chain.ends.erase(chain.ends.begin(), it + 1);
        const auto next = chain.entries.begin() + (now.position - before.position);
        chain.id = parseEntryOfDelta(std::prev(next)->text).id;
        chain.entries.erase(chain.entries.begin(), next);
    }
    return true;
}

namespace
{

/// A record of a part in the state comes from exactly one place. A segment of the base can also have parts that
/// a later entry removed. Keep reading the segments one at a time, so that writing a new base needs only two in memory.
/// Returns false if a newer base has replaced this one.
bool visitRecords(
    const SharedMergeTreeRecoveryObjects & objects, const StateName & beginning, FoldedState & folded,
    const auto & check_cancelled, const auto & visit)
{
    auto & state = folded.state;
    const auto old_segments = std::exchange(state.segments, 0);
    UnorderedMapWithMemoryTracking<std::string_view, TableState::Part *> expected;
    for (auto * parts : {&state.parts, &state.detached})
        for (auto & part : *parts)
            expected.emplace(part.uid, &part);

    auto add = [&](PartRecord && record, UInt64 number)
    {
        const auto it = expected.find(record.uid);
        if (it == expected.end())
            return;
        auto * part = it->second;
        if (!part || part->name != record.name || part->segment != number)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Unexpected record of the part {} with uid {} at position {} of the recovery log of {}",
                record.name, record.uid, state.position, state.incarnation);
        it->second = nullptr;
        visit(*part, std::move(record));
    };

    for (UInt64 number = 0; number < old_segments; ++number)
    {
        check_cancelled();
        const auto name = getSegmentName(beginning, number);
        auto segment = objects.tryRead<Segment>(name, /*is_expected=*/ true);
        if (!segment)
        {
            const auto first = tryReadFirst(objects, beginning.generation);
            if (first && findBeginning(objects.list(), *first) != beginning)
                return false;
            throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but the recovery chain begins with {}", name, beginning.toString());
        }
        for (auto & added : segment->parts)
            add(std::move(added.part), number);
    }
    for (auto & record : folded.records)
        add(std::move(record), TableState::no_segment);
    for (const auto & [uid, part] : expected)
        if (part)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "No record of the part {} with uid {} at position {} of the recovery log of {}",
                part->name, uid, state.position, state.incarnation);
    return true;
}

}

namespace
{

/// Puts the records of a state into segments. After `finish`, the state can be written.
class SegmentWriter
{
public:
    SegmentWriter(const SharedMergeTreeRecoveryObjects & objects_, const StateName & name_, TableState & state_)
        : objects(objects_), name(name_), state(state_) { }

    void add(TableState::Part & part, PartRecord && record)
    {
        part.segment = state.segments;
        segment.parts.push_back({.part = std::move(record), .small_files = {}});
        if (segment.parts.size() == max_parts_in_segment)
            finish();
    }

    void finish()
    {
        if (segment.parts.empty())
            return;
        objects.write(getSegmentName(name, state.segments), segment);
        ++state.segments;
        segment = {};
    }

private:
    const SharedMergeTreeRecoveryObjects & objects;
    const StateName & name;
    TableState & state;
    Segment segment;
};

/// The records of all parts of the state. Returns nothing if a newer base has replaced it.
std::optional<FoldedState> readRecords(
    const SharedMergeTreeRecoveryObjects & objects, const TableObject & table, const StateName & beginning, FoldedState && folded,
    const std::function<void()> & check_cancelled)
{
    VectorWithMemoryTracking<PartRecord> records;
    records.reserve(folded.state.parts.size() + folded.state.detached.size());
    auto add = [&](TableState::Part & part, PartRecord && record)
    {
        record.checkOwnKeys(table.incarnation, table.shards);
        part.segment = TableState::no_segment;
        records.emplace_back(std::move(record));
    };
    if (!visitRecords(objects, beginning, folded, check_cancelled, add))
        return {};
    folded.records = std::move(records);
    return std::move(folded);
}

void checkIncarnation(const TableState & state, const String & name, const TableObject & table)
{
    if (state.incarnation != table.incarnation)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The state {} of {} belongs to {}", name, table.incarnation, state.incarnation);
}

}

FoldedState readRecoveryState(
    const SharedMergeTreeRecoveryObjects & objects, const TableObject & table, UInt64 generation, ReadChain until,
    const std::function<void()> & check_cancelled)
{
    while (true)
    {
        check_cancelled();
        auto chain = readRecoveryChain(objects, generation, until);
        if (!chain)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing start of generation {} of {}", generation, table.incarnation);
        checkIncarnation(chain->state, chain->beginning, table);

        const auto beginning = StateName::parse(chain->beginning);
        const auto token_window = chain->state.token_window;
        if (auto result = readRecords(objects, table, beginning, std::move(*chain).fold(token_window), check_cancelled))
            return std::move(*result);
    }
}

std::optional<FirstState> readFirstState(
    const SharedMergeTreeRecoveryObjects & objects, const TableObject & table, UInt64 generation, const std::function<void()> & check_cancelled)
{
    const auto name = tryReadFirst(objects, generation);
    if (!name)
        return {};
    auto state = objects.tryRead<TableState>(name->toString(), /*is_expected=*/ true);
    if (!state)
    {
        if (findBeginning(objects.list(), *name) != *name)
            return {};
        throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but {} names it", name->toString(), getGenerationStartName(generation));
    }
    checkIncarnation(*state, name->toString(), table);
    auto folded = readRecords(objects, table, *name, {.state = checkState(std::move(*state), *name), .records = {}}, check_cancelled);
    if (!folded)
        return {};
    return FirstState{*name, std::move(*folded)};
}

StateName writeFirstState(const SharedMergeTreeRecoveryObjects & objects, FoldedState && folded)
{
    auto & state = folded.state;
    StateName name{.is_first = true, .generation = state.generation, .position = state.position, .id = randomID()};
    SegmentWriter writer(objects, name, state);
    visitRecords(objects, name, folded, [] {}, [&](auto & part, auto && record) { writer.add(part, std::move(record)); });
    writer.finish();
    /// Everything that it names is there.
    objects.write(name.toString(), state);
    return name;
}

std::optional<StateName> writeRecoveryBase(
    const SharedMergeTreeRecoveryObjects & objects, RecoveryChain && chain, const Recovery & recovery, UInt64 token_window,
    const String & definition)
{
    const auto beginning = StateName::parse(chain.beginning);
    const StateName name{.is_first = false, .generation = beginning.generation, .position = chain.position, .id = randomID()};
    /// Others go on only from the end of a delta.
    if (chain.deltas.empty() || chain.deltas.back().entries.back().number != name.position)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The position {} is not the end of a delta, so it cannot get a base", name.position);
    /// Otherwise the next delta could begin below the base, and nobody would ever continue the chain from the base.
    if (recovery.state != "on" || recovery.generation != name.generation || recovery.position < name.position)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A base cannot be written at position {} of generation {}, because Keeper has only {} of {} ({})",
            name.position, name.generation, recovery.position, recovery.generation, recovery.state);

    auto folded = std::move(chain).fold(token_window);
    auto & state = folded.state;
    state.definition = definition;

    SegmentWriter writer(objects, name, state);
    if (!visitRecords(objects, beginning, folded, [] {}, [&](auto & part, auto && record) { writer.add(part, std::move(record)); }))
        return {};
    writer.finish();

    /// Everything that it names is there.
    objects.write(name.toString(), state);
    return name;
}

bool isNeededAndDamaged(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, const String & name)
{
    const auto first = tryReadFirst(objects, generation);
    if (!first)
        return true;

    std::optional<DamagedRecoveryObject> damaged;
    if (name == "table")
        return !tryReadUnlessDamaged<TableObject>(objects, name, /*is_expected=*/ true, damaged);
    const auto beginning = findBeginning(objects.list(), *first);
    if (name.starts_with("delta-"))
        return name >= getDeltaName(generation, beginning.position) && !tryReadUnlessDamaged<Delta>(objects, name, /*is_expected=*/ true, damaged);

    /// Only one state counts, with its segments. If somebody has taken a damaged one away, that is the state before it. The name of a segment
    /// contains the one of its state, except for the kind.
    const auto state = beginning.toString();
    if (!name.substr(name.find('-')).starts_with(state.substr(state.find('-'))))
        return false;
    if (name.starts_with("segment-"))
        return !tryReadUnlessDamaged<Segment>(objects, name, /*is_expected=*/ true, damaged);
    return !tryReadUnlessDamaged<TableState>(objects, name, /*is_expected=*/ true, damaged);
}

void removeReplacedRecoveryObjects(
    const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, Int64 own_beginning, const std::function<void()> & look)
{
    const auto first = tryReadFirst(objects, generation);
    if (!first)
        return;
    const auto names = objects.list();
    const auto beginning = findBeginning(names, *first);
    if (beginning.is_first)
        return;

    /// The state before it stays, with everything since then. If somebody has to take the newest one away because it is damaged, these give the same table.
    std::optional<Int64> kept;
    for (const auto & name : names)
    {
        if (name != first->toString() && !name.starts_with("base-"))
            continue;
        const auto state = parseStateName(name);
        if (state.generation == generation && state.position < beginning.position && (!kept || state.position > *kept))
            kept = state.position;
    }
    if (!kept)
        return;

    /// After the kind, all of these names go on with the generation and the position, both with a fixed length.
    constexpr std::string_view delta_kind = "delta-";
    const auto limit = getDeltaName(generation, std::min(*kept, own_beginning)).substr(delta_kind.size());
    const auto prefix = limit.substr(0, limit.rfind('-') + 1);
    Names replaced;
    for (const auto & name : names)
        for (std::string_view kind : {delta_kind, std::string_view("base-"), std::string_view("first-"), std::string_view("segment-")})
            if (name.starts_with(kind))
            {
                const auto place = std::string_view(name).substr(kind.size(), limit.size());
                if (place.starts_with(prefix) && place < limit)
                    replaced.push_back(name);
            }
    if (replaced.empty())
        return;

    /// The chain has to go on from a state that can be read.
    if (!objects.tryRead<TableState>(beginning.toString(), /*is_expected=*/ true))
        return;
    look();
    objects.remove(replaced);
}

FoldedState RecoveryChain::fold(UInt64 token_window) &&
{
    StateFold result(std::move(state), token_window);
    for (auto & next : deltas)
    {
        /// Free it as soon as it is applied, because the records in the result need as much memory again.
        const auto delta = std::move(next);
        for (const auto & entry : delta.entries)
            result.apply(entry.number, parseEntryOfDelta(entry.text));
    }
    return std::move(result).finish();
}

}
