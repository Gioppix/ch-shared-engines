#include <Storages/SharedMergeTree/RecoveryRight.h>

#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>

#include <fmt/format.h>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

std::optional<IncarnationDecision> readDecision(const String & incarnation, const SharedMergeTreeRecoveryObjects & objects)
{
    const auto end = objects.tryRead<IncarnationEnd>(incarnation_end_name);
    if (!end)
        return {};
    if (end->successor)
        return IncarnationDecision{.root_id = end->root_id, .successor = end->successor, .dropped_by = {}};
    if (const auto after = objects.tryRead<AfterDrop>(after_drop_name))
    {
        if (!after->successor && after->root_id != end->root_id)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The table {} was dropped under the root with the id {}, but {} has decided to delete it",
                incarnation, end->root_id, after->root_id);
        return IncarnationDecision{
            .root_id = after->root_id, .successor = after->successor, .dropped_by = end->root_id, .is_deleted = !after->successor};
    }
    return IncarnationDecision{.root_id = end->root_id, .successor = {}, .dropped_by = end->root_id};
}

namespace
{

using GetObjects = std::function<SharedMergeTreeRecoveryObjects(const String &)>;

/// Only for an incarnation without a decision: the one that it was made from.
struct Predecessor
{
    String incarnation;
    std::optional<IncarnationDecision> decision;
};

std::optional<Predecessor> readPredecessor(const String & incarnation, const GetObjects & get_objects)
{
    const auto record = get_objects(incarnation).tryRead<Predecessors>("predecessors");
    if (!record)
        return {};
    const auto & direct = record->predecessors.back().incarnation;
    return Predecessor{direct, readDecision(direct, get_objects(direct))};
}

/// Whether the one that it was made from has decided for something else.
bool hasLost(const String & incarnation, const Predecessor & predecessor)
{
    return predecessor.decision && predecessor.decision->isFinal() && predecessor.decision->successor != incarnation;
}

}

RecoveryRight findRecoveryRight(const String & incarnation, const String & root_id, const GetObjects & get_objects)
{
    RecoveryRight result;
    auto current = incarnation;
    auto decision = readDecision(current, get_objects(current));
    if (!decision)
    {
        auto predecessor = readPredecessor(incarnation, get_objects);
        if (!predecessor)
        {
            result.obstacle = fmt::format("The dropped table {} has no object `{}` that says that it was dropped", incarnation, incarnation_end_name);
            return result;
        }
        if (!hasLost(incarnation, *predecessor))
        {
            result.obstacle = fmt::format("The incarnation {} is a table, or it can become one: it was made from {}, and nothing says that it was "
                "dropped or has lost", incarnation, predecessor->incarnation);
            return result;
        }
        result.is_lost_attempt = true;
        current = std::move(predecessor->incarnation);
        decision = std::move(predecessor->decision);
    }
    else
    {
        result.successor = decision->successor;
        result.is_deleted = decision->is_deleted;
    }

    /// The side that has made the last incarnation has the right, or that has dropped it.
    auto & owner = result.owner;
    SetWithMemoryTracking<String> seen{current};
    while (decision)
    {
        owner = decision->root_id;
        if (!decision->successor)
            break;
        current = *decision->successor;
        if (!seen.insert(current).second)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The successors of the table {} lead back to {}", incarnation, current);
        decision = readDecision(current, get_objects(current));
        if (decision && !decision->successor && decision->root_id != owner)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The table {} was made under the root with the id {}, but dropped under {}", current, owner, decision->root_id);
    }

    result.is_last_dropped = decision.has_value();
    /// Nobody can need an object of these incarnations any more, so it does not matter who deletes it. Otherwise the objects would stay for ever
    /// if the Keeper of the owner is lost.
    if (decision && decision->is_deleted)
        return result;

    result.is_dropped_by_another_root = decision && current == incarnation && owner != root_id;
    if (owner != root_id)
        result.obstacle = current == incarnation
            ? fmt::format("The table {} was dropped under the root with the id {}, but this one has {}", incarnation, owner, root_id)
            : fmt::format("The dropped table {} was recovered as {} under the root with the id {}, but this one has {}",
                incarnation, current, owner, root_id);
    else if (!decision)
    {
        /// The last one is a table that is in use. If somebody has begun to recover it, this root is about to lose the right.
        const auto objects = get_objects(current);
        const auto generation = findRecoverableGeneration(objects);
        if (!generation)
            result.obstacle = fmt::format("The successor {} of the table {} cannot be recovered", current, incarnation);
        else if (const auto end = objects.tryRead<GenerationEnd>(getGenerationEndName(*generation)); end && end->decision == "closed")
            result.obstacle = fmt::format("Somebody has begun to recover {}, the successor of the table {}", current, incarnation);
    }
    if (result.obstacle.empty())
        result.last_incarnation = current;
    return result;
}

bool hasGivenUpReferences(const String & incarnation, bool is_registered, const GetObjects & get_objects)
{
    const auto decision = readDecision(incarnation, get_objects(incarnation));
    if (decision && decision->is_deleted)
        return true;
    if (!decision || !decision->successor)
    {
        /// It is a table, or it can still come back, or it can become one.
        if (decision)
            return false;
        const auto predecessor = readPredecessor(incarnation, get_objects);
        if (!predecessor || !hasLost(incarnation, *predecessor))
            return false;
    }
    /// Its successor has references of its own since before the decision. But only whoever has released it has looked that this one is
    /// complete. The object `table` goes at the end of the cleanup, when it is not registered any more.
    return is_registered || !get_objects(incarnation).tryRead<TableObject>("table");
}

}
