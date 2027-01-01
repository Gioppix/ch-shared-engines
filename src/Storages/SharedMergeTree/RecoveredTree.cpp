#include <Storages/SharedMergeTree/RecoveredTree.h>

#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/PartRecord.h>
#include <Storages/SharedMergeTree/RecordValidation.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

FoldedState makeRecoveredState(
    FoldedState && lost, const Recovering & reservation, const RecoveryWriter & writer, VectorWithMemoryTracking<PartRecord> && unconfirmed)
{
    if (lost.state.incarnation != reservation.source || lost.state.segments)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected the complete state of the table {}", reservation.source);

    FoldedState result = std::move(lost);
    auto & state = result.state;

    UnorderedMapWithMemoryTracking<String, PartRecord *> records;
    for (auto & record : result.records)
        records.emplace(record.uid, &record);
    /// These uids belong to an epoch that is closed already. Everywhere else, a sweep takes the uids of a closed epoch that Keeper does not
    /// name as garbage, and nothing may commit one later. That is safe here, and only here: no cleaner and no sweep of this incarnation
    /// runs before `table-<incarnation>` exists, and then the tree is complete.
    UInt64 counter = 0;
    for (auto * parts : {&state.parts, &state.detached})
    {
        for (auto & part : *parts)
        {
            auto & record = *records.at(part.uid);
            record.uid = AttemptID{writer.epoch, 'c', counter++}.toString();
            if (record.own_blobs)
                record.deps.push_back({part.uid, reservation.source, record.own_blobs, record.own_bytes});
            record.own_blobs = 0;
            record.own_bytes = 0;
            part.uid = record.uid;
        }
    }

    for (auto & record : unconfirmed)
    {
        auto info = RecordIO::parsePartName(record.name);
        auto partition = std::ranges::find(state.partitions, info.getPartitionId(), &TableState::Partition::id);
        if (partition == state.partitions.end())
            partition = state.partitions.insert(partition, {info.getPartitionId(), -1});
        info.min_block = info.max_block = ++partition->last_block;
        record.name = info.getPartNameV1();
        state.detached.push_back({record.name, record.uid, TableState::no_segment});
        result.records.push_back(std::move(record));
    }
    std::ranges::sort(state.partitions, {}, &TableState::Partition::id);

    state.incarnation = reservation.incarnation;
    state.generation = 1;
    state.position = 0;
    state.id = AttemptID{writer.author, 'f', 0}.toString();
    state.created = writer.created;
    state.replica = writer.replica;
    /// They belong to the state of the lost table.
    state.extensions.clear();
    /// Nothing below the new incarnation belongs to an epoch of the lost one.
    state.epochs.clear();
    state.committed.clear();
    for (const auto & epoch : {writer.author, writer.epoch})
        state.epochs.push_back({.epoch = epoch, .state = "closed", .mark = 0});
    std::ranges::sort(state.epochs, {}, &TableState::EpochState::epoch);
    return result;
}

RecoveredTree makeRecoveredTree(
    const Recovering & reservation, const String & table_path, const StateName & first, const FoldedState & folded)
{
    const auto & state = folded.state;
    if (state.incarnation != reservation.incarnation || !state.created || !state.replica || !first.is_first || first.generation != 1 || first.position != 0
        || folded.records.size() != state.parts.size() + state.detached.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected the complete first state of the table {}", reservation.incarnation);

    RecoveredTree tree;
    auto add = [&](String path, String data = {}) -> RecoveredTree::Node &
    {
        return tree.nodes.emplace_back(std::move(path), std::move(data));
    };

    Format format;
    format.features = state.features;
    tree.format = serializeRecord(format);
    add("metadata", state.metadata);
    tree.metadata_version = state.metadata_version;
    add("columns", state.columns);
    /// The same as in `SharedMergeTreeKeeper::prepareCreate`.
    for (const auto * directory : {"parts", "block_numbers", "jobs", "attempts", "deduplication_hashes", "members", "epochs", "detached", "retired"})
        add(directory);
    /// The same as in `SharedMergeTreeKeeper::enableLightweightUpdates`, which does nothing if the table has the feature.
    if (format.has(Format::lightweight_updates))
    {
        add("lightweight_updates");
        add("lightweight_updates/in_progress");
    }
    /// A server that does not know the feature would read the rows without their updates.
    else if (std::ranges::any_of(state.parts, [](const auto & part)
        { return MergeTreePartInfo::fromPartName(part.name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING).isPatch(); }))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The first state of the table {} has patch parts, but not the feature '{}'",
            reservation.incarnation, Format::lightweight_updates);
    add("cleaning", serializeRecord(Cleaning{}));
    add("recovery", serializeRecord(Recovery{.generation = 1, .state = "on", .position = 0, .id = state.id, .extensions = {}}));

    const auto author = AttemptID::parse(state.id).epoch;
    const auto closed = serializeRecord(ClosedEpoch{*state.created, {}});
    add("closed_epochs", serializeRecord(ClosedEpochs{}));
    add("closed_epochs/" + author, closed);
    tree.content_of_epochs = closed;
    for (const auto & epoch : state.epochs)
        if (epoch.epoch != author)
            tree.epochs.push_back(epoch.epoch);

    for (const auto & partition : state.partitions)
    {
        /// Keeper counts from 0 again. The numbers of the unfinished mutations are below, too.
        add("block_numbers/" + partition.id, serializeRecord(BlockNumbers{.base = partition.last_block + 1, .void_ranges = {}, .extensions = {}}));
        add("jobs/" + partition.id).is_with_previous = true;
    }
    add("mutations", serializeRecord(Mutations{.next = state.next_mutation, .altered = state.altered, .extensions = {}}));
    for (const auto & mutation : state.mutations)
        add("mutations/" + mutation.id, mutation.text);
    for (const auto & token : state.tokens)
        add("deduplication_hashes/" + token.hash, serializeRecord(Token{token.name, token.uid, token.block, {}}));

    UnorderedMapWithMemoryTracking<std::string_view, const PartRecord *> records;
    for (const auto & record : folded.records)
        records.emplace(record.uid, &record);
    auto add_part = [&](const TableState::Part & part, String path)
    {
        const auto & record = *records.at(part.uid);
        record.checkOwnKeys(reservation.incarnation, reservation.shards);
        auto & node = add(std::move(path), serializeRecord(record));
        for (const auto & dep : record.deps)
            node.references.push_back({
                .owner = dep.uid, .uid = record.uid, .incarnation = dep.incarnation,
                .data = serializeRecord(Reference{reservation.incarnation, table_path, dep.own_blobs, dep.own_bytes, {}})});
    };
    for (const auto & part : state.parts)
        add_part(part, "parts/" + part.name);
    for (const auto & part : state.detached)
        add_part(part, "detached/" + part.uid);

    LogEntry entry;
    entry.type = "recovered";
    entry.epoch = author;
    entry.id = state.id;
    entry.replica = *state.replica;
    entry.created = *state.created;
    entry.metadata = state.metadata;
    entry.columns = state.columns;
    entry.metadata_version = state.metadata_version;
    entry.first = first.toString();
    tree.first_entry = serializeRecord(entry);
    return tree;
}

}
