#pragma once

#include <Storages/SharedMergeTree/RecoveryState.h>


namespace DB
{
class SharedMergeTreeRecoveryObjects;
}

namespace DB::SharedMergeTree
{

/// What the object storage knows about one generation: a state, and the deltas that follow it.
struct RecoveryChain
{
    /// The name of the object with `state`.
    String beginning;
    TableState state;
    /// Each one continues exactly where the one before ends.
    VectorWithMemoryTracking<Delta> deltas;

    /// The last position, and the `id` of the entry there.
    Int64 position = 0;
    String id;

    FoldedState fold(UInt64 token_window) &&;
};

/// The only function that decides which objects count. Recovery, new bases, the comparison with Keeper and audits have to agree on it, see
/// "There is only one chain" in `RECOVERY.md`. Returns nothing if the generation has not started. Throws if something is missing or
/// does not fit.
std::optional<RecoveryChain> readRecoveryChain(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation);

}
