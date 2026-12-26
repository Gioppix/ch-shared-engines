#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>

#include <Common/Exception.h>

#include <algorithm>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

size_t SharedMergeTreeAttempts::getIndex(char kind)
{
    /// Inserted parts, patch parts, merged and mutated parts, copied parts. The order is a part of the format of the records.
    constexpr std::string_view letters = "iumc";
    static_assert(letters.size() == std::tuple_size_v<Resolved>);

    const auto index = letters.find(kind);
    if (index == std::string_view::npos)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown kind of a part: '{}'", kind);
    return index;
}

UInt64 SharedMergeTreeAttempts::open(char kind)
{
    const auto index = getIndex(kind);
    std::lock_guard lock(mutex);
    auto & state = kinds[index];
    state.unfinished.insert(state.next);
    return state.next++;
}

void SharedMergeTreeAttempts::commit(char kind, UInt64 counter)
{
    const auto index = getIndex(kind);
    std::lock_guard lock(mutex);
    kinds[index].unfinished.erase(counter);
}

void SharedMergeTreeAttempts::discard(char kind, UInt64 counter)
{
    const auto index = getIndex(kind);
    std::lock_guard lock(mutex);
    auto & state = kinds[index];
    state.unfinished.erase(counter);
    state.last_discarded = std::max(state.last_discarded.value_or(0), counter);
}

SharedMergeTreeAttempts::Resolved SharedMergeTreeAttempts::getResolved() const
{
    std::lock_guard lock(mutex);
    Resolved res{};
    for (size_t i = 0; i < kinds.size(); ++i)
        res[i] = kinds[i].getResolved();
    return res;
}

bool SharedMergeTreeAttempts::isWorthPublishing(const Resolved & published) const
{
    std::lock_guard lock(mutex);
    for (size_t i = 0; i < kinds.size(); ++i)
        if (kinds[i].last_discarded && *kinds[i].last_discarded >= published[i] && kinds[i].getResolved() > published[i])
            return true;
    return false;
}

}
