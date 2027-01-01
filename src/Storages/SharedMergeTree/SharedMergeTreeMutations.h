#pragma once

#include <Storages/MergeTree/ReplicatedMergeTreeMutationEntry.h>
#include <Storages/SharedMergeTree/LogEntry.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <map>
#include <memory>
#include <optional>
#include <unordered_map>


namespace DB
{

struct MergeTreePartInfo;

/// The mutations of a table after one entry of its log. A published object never changes, the next entry gets a copy.
///
/// Mutations have the same order in every partition: one with a higher id has a higher block number, which is its version there.
/// `SharedMergeTreeKeeper::allocateMutation` guarantees it. So whoever knows a mutation knows all earlier ones that were not
/// forgotten, and a part with the version of a mutation has all of them behind it.
class SharedMergeTreeMutations
{
public:
    using EntryPtr = ReplicatedMergeTreeMutationEntryPtr;
    using ByID = MapWithMemoryTracking<String, EntryPtr>;
    /// The types of `ReplicatedMergeTreeQueue::MutationsSnapshot`.
    using ByVersion = std::map<Int64, EntryPtr>;
    using ByPartition = std::unordered_map<String, ByVersion>;

    /// The partitions of commands with `IN PARTITION` are not resolved yet, see `SharedMergeTreePartsUpdater::parseMutation`.
    static std::shared_ptr<ReplicatedMergeTreeMutationEntry> parse(const SharedMergeTree::Mutation & mutation);

    /// Throws if the order above would be violated.
    void add(EntryPtr entry);
    /// Throws if it is not there.
    void forget(const String & id);

    bool empty() const { return by_id.empty(); }
    const ByID & getEntries() const { return by_id; }
    const ByPartition & getByPartition() const { return by_partition; }
    /// Of the ones that belong to an `ALTER`.
    bool hasAlterMutations() const { return alter_mutations != 0; }
    /// `CLEAR` in one partition: it does not belong to an `ALTER` of the structure, but readers have to know it.
    bool hasClearMutations() const { return clear_mutations != 0; }
    /// The metadata version of the last `ALTER` that had a mutation, also if the mutation was forgotten. 0 if there was none. A part that
    /// was written with a lower one and is not in the table yet can never be added: no mutation would convert it.
    Int32 getAltered() const { return altered; }
    /// For the first reading of the table, before the mutations that are still there are added. Nobody knows which ones were forgotten before.
    void setAltered(Int32 altered_) { altered = forgotten_alter = altered_; }

    /// The commands of all `ALTER`s after the metadata version `after`, up to `until`, in their order. Nothing if one of their mutations can have
    /// been forgotten. An `ALTER` without a mutation is not here, and nobody can tell it from a forgotten one.
    std::optional<MutationCommands> getCommandsOfAlters(Int32 after, Int32 until) const;

    /// The last mutation that a part with this data version has behind it, and the first one that it has not. 0 if there is none.
    /// The names are those that `DistributedMergePredicate` needs.
    Int64 getCurrentMutationVersion(const String & partition, Int64 data_version) const;
    Int64 getNextMutationVersion(const String & partition, Int64 data_version) const;

    /// What has to be known besides the mutations to choose the version of a part. See section 9 of the design.
    struct Limits
    {
        /// The mutations that were known before the open blocks were read. An update with a number below a later one could be
        /// neither in the list of open blocks nor in the set of parts.
        const SharedMergeTreeMutations & before;
        /// The number of the first open block after the part that can become a patch for it. The result must not be above it:
        /// a patch is only applied to parts with a lower version, so it would be lost.
        std::optional<Int64> first_open_update;
        /// The versions of the patches of this partition. One job never has mutations on both sides of one, because patches are
        /// applied before all of its commands.
        SetWithMemoryTracking<Int64> patches;
        size_t max_mutations = 0;
    };

    /// The version that a part gets next, or nothing if there is no mutation for it, or if it has to wait.
    std::optional<Int64> chooseVersion(const MergeTreePartInfo & part, const Limits & limits) const;

    /// The first `ALTER` above `version` that is part of the structure `metadata_version`, but not of the one that the part was written
    /// with. A job that ends at `version` would not know what has happened to the columns. Null if there is none, as it should be: an
    /// `ALTER` with a mutation is only committed when all earlier mutations are done.
    EntryPtr findPassedOverAlter(const MergeTreePartInfo & part, Int32 part_metadata_version, Int64 version, Int32 metadata_version) const;

    /// The mutation of an `ALTER` that is behind the part by its block number, although the part has the structure from before the `ALTER`: its
    /// insert got a later block, and was committed first. No mutation reaches such a part, and one that knows nothing about the `ALTER` would
    /// lose the values of a renamed column. So a merge of this part alone has to come first. Null if there is none.
    EntryPtr findMissedAlter(const MergeTreePartInfo & part, Int32 part_metadata_version) const;

    /// The entries between the version of the part and `version`.
    VectorWithMemoryTracking<EntryPtr> getEntriesFor(const MergeTreePartInfo & part, Int64 version) const;

private:
    ByID by_id;
    ByPartition by_partition;
    size_t alter_mutations = 0;
    size_t clear_mutations = 0;
    Int32 altered = 0;
    /// No `ALTER` after this one was forgotten.
    Int32 forgotten_alter = 0;
};

using SharedMergeTreeMutationsPtr = std::shared_ptr<const SharedMergeTreeMutations>;

}
