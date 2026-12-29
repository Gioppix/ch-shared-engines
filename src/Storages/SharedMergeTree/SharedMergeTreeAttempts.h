#pragma once

#include <Storages/SharedMergeTree/Records.h>
#include <Common/SetWithMemoryTracking.h>

#include <array>
#include <mutex>
#include <optional>


namespace DB
{

/// The numbers of the parts that one epoch writes, separately for each kind of part. The numbers of all unfinished attempts are
/// above the published marks, so the objects of a lower number that no record names belong to nobody.
class SharedMergeTreeAttempts
{
public:
    using Resolved = SharedMergeTree::Resolved;

    /// The place of the mark for this letter in a uid.
    static size_t getIndex(char kind);

    /// `kind` is the letter in the uid. The attempt is unfinished from the moment it has its number.
    UInt64 open(char kind);
    void commit(char kind, UInt64 counter);
    void discard(char kind, UInt64 counter);

    /// For each kind the lowest number that is neither committed nor discarded.
    Resolved getResolved() const;
    /// True if an attempt was discarded that is not below the marks in `published`, and new marks bring it closer to that.
    bool isWorthPublishing(const Resolved & published) const;

private:
    struct Kind
    {
        UInt64 next = 0;
        SetWithMemoryTracking<UInt64> unfinished;
        std::optional<UInt64> last_discarded;

        UInt64 getResolved() const { return unfinished.empty() ? next : *unfinished.begin(); }
    };

    mutable std::mutex mutex;
    std::array<Kind, std::tuple_size_v<Resolved>> kinds;
};

}
