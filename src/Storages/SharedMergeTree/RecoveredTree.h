#pragma once

#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryState.h>


namespace DB::SharedMergeTree
{

/// What the worker that writes the first state of a recovered table adds to it. All others take it from the state.
struct RecoveryWriter
{
    /// The new uids belong to it. It is closed from the beginning, see `SharedMergeTreeKeeper::registerRecoveryEpoch`.
    String epoch;
    /// Another fresh epoch, the author of entry 0 of the new log. It never joins and writes nothing else.
    String author;
    Int64 created = 0;
    String replica;
};

/// The first state of the new table: every part of the lost one keeps its name and gets a new uid with a reference to the old one, whose
/// objects stay where they are. `lost` has all records and no segments, see `readRecoveryState`, and so has the result.
///
/// `unconfirmed` are the copies of uncertain inserts, in the order in which they were written. They become detached parts. Only the partition
/// in their names is right: the block number is given here, above all that the lost table has shown, so no other part ever had such a name.
/// The counters in their uids begin with the number of parts, live and detached, of `lost`.
FoldedState makeRecoveredState(
    FoldedState && lost, const Recovering & reservation, const RecoveryWriter & writer, VectorWithMemoryTracking<PartRecord> && unconfirmed);

/// Everything below the path of the new table except its marker.
///
/// It is made only of the state that `start-1` names and of the reservation. So all workers write the same bytes, whoever is faster, and a
/// node that is there already has to have this content.
struct RecoveredTree
{
    struct Reference
    {
        /// `<root>/refs/<owner>/<uid of the part>`.
        String owner;
        String uid;
        /// The table that the owner belongs to.
        String incarnation;
        String data;
    };
    struct Node
    {
        /// Relative to the path of the table.
        String path;
        String data;
        /// They are created and removed together with the node.
        VectorWithMemoryTracking<Reference> references;
        /// Created in the same transaction as the node before it.
        bool is_with_previous = false;
    };
    /// The reservation has written `format` before anybody knew the state. The table gets this one when it is published.
    String format;
    /// Each one after its parent.
    VectorWithMemoryTracking<Node> nodes;
    /// `log` and its entry 0 are created together, because Keeper gives the number.
    String first_entry;
    /// The version that the node `metadata` has to get.
    Int32 metadata_version = 0;
    /// These have to be in `closed_epochs`, but a worker has created them before the state was written, so their content is not known. Only
    /// if one is missing, it gets `content_of_epochs`.
    VectorWithMemoryTracking<String> epochs;
    String content_of_epochs;
};

RecoveredTree makeRecoveredTree(
    const Recovering & reservation, const String & table_path, const StateName & first, const FoldedState & state);

}
