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

}

std::optional<RecoveryChain> readRecoveryChain(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation)
{
    const auto start = objects.tryRead<GenerationStart>(getGenerationStartName(generation));
    if (!start)
        return {};
    const auto first = StateName::parse(start->first);
    if (first.generation != generation)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Generation {} cannot start with {}", generation, start->first);

    auto names = objects.list();
    while (true)
    {
        RecoveryChain chain;
        const auto beginning = findBeginning(names, first);
        chain.beginning = beginning.toString();
        if (auto state = objects.tryRead<TableState>(chain.beginning))
        {
            if (state->generation != generation || state->position != beginning.position)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "{} contains position {} of generation {}", chain.beginning, state->position, state->generation);
            chain.position = state->position;
            chain.id = state->id;
            chain.state = std::move(*state);
        }

        while (true)
        {
            if (!chain.id.empty())
                while (auto delta = objects.tryRead<Delta>(getDeltaName(generation, chain.position)))
                    append(chain, std::move(*delta));

            /// Meanwhile a new base can have replaced the beginning. Then objects that were read can be too old, and others can be missing.
            names = objects.list();
            if (findBeginning(names, first) != beginning)
                break;
            if (chain.id.empty())
                throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but the recovery chain begins with it", chain.beginning);

            const auto next = getDeltaName(generation, chain.position);
            const auto prefix = next.substr(0, next.rfind('-') + 1);
            if (std::ranges::contains(names, next))
                continue;
            const auto later = std::ranges::find_if(names, [&](const auto & name) { return name.starts_with(prefix) && name > next; });
            if (later == names.end())
                return chain;

            /// A listing with several pages does not show one moment. If the delta was deleted meanwhile, there is a newer base now.
            const auto existing = *later;
            names = objects.list();
            if (findBeginning(names, first) != beginning)
                break;
            throw Exception(ErrorCodes::CORRUPTED_DATA, "{} is missing, but {} exists", next, existing);
        }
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
