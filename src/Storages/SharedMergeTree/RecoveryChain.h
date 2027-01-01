#pragma once

#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryState.h>

#include <functional>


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
    /// How many deltas the last listing has from there on. Only if the reader stops before the real end.
    size_t deltas_after_end = 0;

    FoldedState fold(UInt64 token_window) &&;
};

/// While the table is in use, others can write deltas faster than one reader can follow them, and then there is always a next one. So only a recovery,
/// which has closed the generation before, goes on to the real end. Everybody else stops where the first listing ends.
enum class ReadChain : uint8_t
{
    Listed,
    UntilEnd,
};

/// The generation from which the table can be recovered: the newest one that has started, unless the table has turned its recovery off.
/// A generation that has only candidates for its first state was never on. A closed one is being recovered, or this was given up.
std::optional<UInt64> findRecoverableGeneration(const SharedMergeTreeRecoveryObjects & objects);

/// The only function that decides which objects count. Recovery, new bases, the comparison with Keeper and audits have to agree on it, see
/// "There is only one chain" in `RECOVERY.md`. Returns nothing if the generation has not started. Throws if something is missing or
/// does not fit.
std::optional<RecoveryChain> readRecoveryChain(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, ReadChain until);

/// A base that could be written, from the names of the objects alone.
struct BaseCandidate
{
    /// The position of the newest state.
    Int64 beginning = 0;
    /// The position of the new base, and how many deltas lie before it and after it.
    Int64 end = 0;
    size_t deltas = 0;
    size_t deltas_after_end = 0;
};

/// The chain for a new base. It ends at `position`, which Keeper has to have shown before this call: then it is the end of a delta, and the first listing
/// has everything up to it. With more than `max_deltas` before that, it ends after so many, because all of them are in memory. Reads nothing but the names
/// and returns nothing if `is_due` says that no base is needed. It is asked again if somebody else writes a newer base meanwhile.
std::optional<RecoveryChain> readRecoveryChainForBase(
    const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, Int64 position, size_t max_deltas,
    const std::function<bool(const BaseCandidate &)> & is_due);

/// Read a generation that has started, including the records of all live and detached parts. The result has no segments:
/// every record is in `records`. Does not write any object, also if a newer base replaces the one that is being read.
FoldedState readRecoveryState(
    const SharedMergeTreeRecoveryObjects & objects, const TableObject & table, UInt64 generation, ReadChain until,
    const std::function<void()> & check_cancelled);

struct DamagedRecoveryObject
{
    String name;
    String error;
};

/// What Keeper has to show to prove that it has not lost anything that the object storage contains.
struct RecoveryChainEnd
{
    /// The position of the first or newest state, and how many deltas follow it.
    Int64 beginning = 0;
    size_t deltas = 0;
    /// Of the entry at `position`. Empty if no object of the chain ends there, for example because it begins later.
    String id;
    /// All entries of the chain after `position`, up to the end of the first listing, and where the deltas with them end.
    VectorWithMemoryTracking<Delta::Entry> entries;
    VectorWithMemoryTracking<Int64> ends;
    /// Whether the table was dropped or recovered.
    bool has_end = false;
    /// The object that ends at `position`, if it is damaged. Its name is enough to know that it ends there. Then `id` is the one that the
    /// next delta names, or empty if there is no next one.
    std::optional<DamagedRecoveryObject> damaged;
};

/// The same as `readRecoveryChain`, but it reads only what is needed from `position` on. If nothing is wrong, this is one object.
/// Throws if a delta is damaged that begins at `position` or later: it can have entries that Keeper has lost.
std::optional<RecoveryChainEnd> readRecoveryChainEnd(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, Int64 position);

/// The chain was read from `before` on, and meanwhile others have moved the position in Keeper to `now`. Each of them has compared a delta with the log of this
/// Keeper before, so only what comes after `now` still has to be compared. Changes `chain` as if it was read from there on. Returns false if that is not
/// known, for example because a newer base has replaced what was read. This says nothing about Keeper, and everything has to be read again.
bool moveRecoveryChainEnd(RecoveryChainEnd & chain, const Recovery & before, const Recovery & now);

/// Whether a recovery needs this object, `table`, a state, a segment or a delta, and cannot read it. Not if a newer base has replaced it.
bool isNeededAndDamaged(const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, const String & name);

/// Writes the state at the end of the chain as a new base, so that nobody needs the objects before it any more. `recovery` is `T/recovery`,
/// and has to be read after the chain. The base has all records in segments of its own. If it used one of an older base, somebody else could
/// delete that one before this base is written, and nobody would notice it. Returns nothing if somebody else has just written a newer base.
std::optional<StateName> writeRecoveryBase(
    const SharedMergeTreeRecoveryObjects & objects, RecoveryChain && chain, const Recovery & recovery, UInt64 token_window,
    const String & definition);

/// Writes the complete state of a table that begins with it, as a candidate for `start-<generation>`.
StateName writeFirstState(const SharedMergeTreeRecoveryObjects & objects, FoldedState && folded);

struct FirstState
{
    StateName name;
    /// With all records and without segments.
    FoldedState folded;
};
/// The state that `start-<generation>` names, without the deltas after it. Returns nothing if there is no such object, or if the table is in
/// use already and a base has replaced this state.
std::optional<FirstState> readFirstState(
    const SharedMergeTreeRecoveryObjects & objects, const TableObject & table, UInt64 generation, const std::function<void()> & check_cancelled);

/// Deletes all states, segments and deltas below the newest state but one. Only the newest one counts, also if an older one arrives later. The one
/// before it is a second copy, in case that the newest one is damaged. Nothing at the same position is deleted: of two bases there, the one with the
/// smaller id counts, and it can be the later one. `look` is called before the deletion, and throws if somebody has begun to recover the table.
/// Whoever begins later finds the new base. Nothing above `own_beginning` is deleted either, the position of the state that the caller has replaced: if Keeper
/// starts with an older copy, and newer bases of others arrive after that, the delta at the position of this copy has to stay. It shows what was lost.
void removeReplacedRecoveryObjects(
    const SharedMergeTreeRecoveryObjects & objects, UInt64 generation, Int64 own_beginning, const std::function<void()> & look);

}
