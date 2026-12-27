#include <Storages/SharedMergeTree/RecoveryChain.h>

#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

namespace
{

using Names = VectorWithMemoryTracking<String>;

/// The newest base, or the first state if there is none. A base is only written at the end of a delta of this chain, after `T/recovery` has
/// reached it. So nothing has to be compared with the deltas before it. They may be missing, or a delayed request may have written
/// one of them again, with an earlier or a later end than the deleted one had.
StateName findBeginning(const Names & names, const StateName & first)
{
    StateName result = first;
    for (const auto & name : names)
    {
        if (!name.starts_with("base-"))
            continue;
        auto base = StateName::parse(name);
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
    chain.id = parseRecord<LogEntry>(delta.entries.back().text).id;
    chain.deltas.emplace_back(std::move(delta));
}

std::optional<StateName> tryReadFirst(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation)
{
    const auto start = objects.tryRead<GenerationStart>(getGenerationStartName(generation));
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

    /// A listing with several pages does not show one moment. If the delta was deleted meanwhile, there is a newer base now.
    const auto existing = *later;
    names = objects.list();
    if (findBeginning(names, first) != beginning)
        return Step::StartAgain;
    throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but {} exists", next, existing);
}

TableState checkState(TableState state, const StateName & name)
{
    if (state.generation != name.generation || state.position != name.position)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "{} contains position {} of generation {}", name.toString(), state.position, state.generation);
    return state;
}

}

std::optional<RecoveryChain> readRecoveryChain(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation)
{
    const auto read_first = tryReadFirst(objects, generation);
    if (!read_first)
        return {};
    const auto & first = *read_first;

    auto names = objects.list();
    while (true)
    {
        RecoveryChain chain;
        const auto beginning = findBeginning(names, first);
        chain.beginning = beginning.toString();
        if (auto state = objects.tryRead<TableState>(chain.beginning))
        {
            chain.state = checkState(std::move(*state), beginning);
            chain.position = chain.state.position;
            chain.id = chain.state.id;
        }
        else
        {
            names = objects.list();
            if (findBeginning(names, first) == beginning)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but the recovery chain begins with it", chain.beginning);
            continue;
        }

        auto step = Step::GoOn;
        while (step == Step::GoOn)
        {
            while (auto delta = objects.tryRead<Delta>(getDeltaName(generation, chain.position)))
                append(chain, std::move(*delta));
            step = findNextStep(objects, first, beginning, chain.position, names);
        }
        if (step == Step::End)
            return chain;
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
        for (const auto & name : names)
            if (name >= from && name < next && name > last)
                last = name;

        std::optional<Int64> end;
        RecoveryChainEnd result;
        if (!last.empty())
        {
            if (const auto delta = objects.tryRead<Delta>(last))
            {
                end = delta->entries.back().number;
                result.id = parseRecord<LogEntry>(delta->entries.back().text).id;
            }
        }
        else if (const auto state = objects.tryRead<TableState>(beginning.toString()))
        {
            const auto checked = checkState(*state, beginning);
            end = checked.position;
            result.id = checked.id;
        }
        if (!end)
        {
            names = objects.list();
            if (findBeginning(names, *first) == beginning)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but no base has replaced it",
                    last.empty() ? beginning.toString() : last);
            continue;
        }
        if (*end != position)
            return RecoveryChainEnd{};

        String last_id = result.id;
        Int64 last_position = position;
        auto step = Step::GoOn;
        while (step == Step::GoOn)
        {
            while (auto delta = objects.tryRead<Delta>(getDeltaName(generation, last_position)))
            {
                if (delta->entries.front().number != last_position + 1 || delta->from_id != last_id)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "{} does not begin after the entry {}",
                        getDeltaName(generation, last_position), last_id);
                last_position = delta->entries.back().number;
                last_id = parseRecord<LogEntry>(delta->entries.back().text).id;
                for (auto & entry : delta->entries)
                    result.entries.push_back(std::move(entry));
            }
            step = findNextStep(objects, *first, beginning, last_position, names);
        }
        if (step == Step::End)
            return result;
    }
}

FoldedState RecoveryChain::fold(UInt64 token_window) &&
{
    StateFold result(std::move(state), token_window);
    for (const auto & delta : deltas)
        for (const auto & entry : delta.entries)
            result.apply(entry.number, parseRecord<LogEntry>(entry.text));
    return std::move(result).finish();
}

}
