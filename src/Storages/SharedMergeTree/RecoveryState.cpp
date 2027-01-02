#include <Storages/SharedMergeTree/PartRecordIO.h>
#include <Storages/SharedMergeTree/RecoveryState.h>

#include <IO/ReadHelpers.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/ReplicatedMergeTreeMutationEntry.h>


namespace DB::SharedMergeTree
{

using namespace RecordIO;

namespace
{

void checkMutationID(const String & id)
{
    require(id.size() == 10 && std::ranges::all_of(id, isNumericASCII), "mutation id");
}

void checkDelta(const Delta & delta)
{
    AttemptID::parse(delta.from_id);
    require(!delta.entries.empty(), "entry");
    for (size_t i = 0; i < delta.entries.size(); ++i)
        require(delta.entries[i].number == delta.entries.front().number + static_cast<Int64>(i), "entry");
}

void checkToken(const TableState::DeduplicationToken & token)
{
    checkName(token.hash);
    /// A token of the kind `c` belongs to an unconfirmed part of an earlier recovery that was attached.
    const auto kind = AttemptID::parse(token.uid).kind;
    require(kind == 'i' || kind == 'c', "token owner");
    const auto info = parsePartName(token.name);
    require(!info.isPatch() && info.min_block == token.block && info.max_block == token.block && info.level <= 1 && !info.mutation, "token block");
}

void checkState(const TableState & state)
{
    checkUUID(state.incarnation);
    require(std::ranges::contains(state.features, Format::recovery), "feature");
    require(state.generation != 0, "generation");
    require(state.position >= 0, "position");
    AttemptID::parse(state.id);
    require(state.metadata_version >= 0, "metadata version");
    require(!state.altered || (*state.altered > 0 && *state.altered <= state.metadata_version), "altered");
    require(state.created.has_value() == state.replica.has_value(), "created");
    if (state.replica)
    {
        require(state.generation == 1 && state.position == 0, "replica");
        checkName(*state.replica);
        const auto id = AttemptID::parse(state.id);
        require(id.isFence() && std::ranges::any_of(state.epochs, [&](const auto & epoch)
        {
            return epoch.epoch == id.epoch && epoch.state == "closed";
        }), "author");
    }

    std::string_view previous;
    for (const auto & mutation : state.mutations)
    {
        checkMutationID(mutation.id);
        require(mutation.id > previous && parse<UInt64>(mutation.id) < state.next_mutation, "mutation id");
        previous = mutation.id;
    }

    UnorderedMapWithMemoryTracking<std::string_view, Int64> last_blocks;
    for (const auto & partition : state.partitions)
    {
        require(isValidPartitionID(partition.id), "partition");
        require(last_blocks.emplace(partition.id, partition.last_block).second, "duplicate partition");
    }

    UnorderedSetWithMemoryTracking<std::string_view> names;
    UnorderedSetWithMemoryTracking<std::string_view> uids;
    auto check_part = [&](const TableState::Part & part)
    {
        const auto info = parsePartName(part.name);
        const auto it = last_blocks.find(info.getPartitionId());
        require(it != last_blocks.end() && info.max_block <= it->second, "block of a part");
        require(uids.emplace(part.uid).second, "duplicate uid");
        require(part.segment < state.segments, "segment of a part");
    };
    for (const auto & part : state.parts)
    {
        check_part(part);
        require(!AttemptID::parse(part.uid).isFence(), "part uid");
        require(names.emplace(part.name).second, "duplicate part");
    }
    for (const auto & part : state.detached)
    {
        check_part(part);
        require(AttemptID::parse(part.uid).kind == 'c', "detached uid");
        require(!parsePartName(part.name).isPatch(), "detached patch part");
    }

    require(state.tokens.size() <= state.token_window, "token window");
    UnorderedSetWithMemoryTracking<std::string_view> hashes;
    for (const auto & token : state.tokens)
    {
        checkToken(token);
        require(hashes.emplace(token.hash).second, "duplicate token");
    }

    UnorderedMapWithMemoryTracking<std::string_view, UInt64> marks;
    for (const auto & epoch : state.epochs)
    {
        checkUUID(epoch.epoch);
        require(epoch.state == "open" || epoch.state == "closed", "epoch state");
        require(marks.emplace(epoch.epoch, epoch.mark).second, "duplicate epoch");
    }
    checkUnique(state.committed, "duplicate committed uid");
    for (const auto & uid : state.committed)
    {
        const auto id = AttemptID::parse(uid);
        const auto it = marks.find(id.epoch);
        require(id.kind == 'i' && it != marks.end() && id.counter >= it->second, "committed");
    }
}

}

template <> Delta parseRecord<Delta>(std::string_view text)
{
    Delta result;
    checkChecksum(text, Checksum::Required);
    Reader reader(text, Reader::Kind::Payload);
    reader.field("from id", result.from_id);
    Int64 to = 0;
    reader.field("to", to);
    reader.each("entry", result.entries, [&](Columns & row, Delta::Entry & entry)
    {
        UInt64 size = 0;
        row(entry.number, size);
        require(size <= reader.payload.size(), "entry size");
        entry.text = reader.payload.substr(0, size);
        reader.payload.remove_prefix(size);
    });
    require(reader.payload.empty(), "delta payload");
    reader.finish(result.extensions);
    checkDelta(result);
    require(result.entries.back().number == to, "to");
    return result;
}

template <> String serializeRecord<Delta>(const Delta & record)
{
    return RecordIO::serialize<Delta>([&](WriteBuffer & out)
    {
        checkDelta(record);
        out << "format version: 1\n";
        Writer writer(out);
        writer.field("from id", record.from_id);
        writer.field("to", record.entries.back().number);
        writer.each("entry", record.entries, [](Row & row, const Delta::Entry & entry) { row(entry.number, entry.text.size()); });
        writer.finish(record.extensions);
        out << '\n';
        for (const auto & entry : record.entries)
            out << entry.text;
    }, Checksum::Required);
}

namespace
{

void nestedParts(Reader & reader, Segment & segment)
{
    for (auto & line : reader.lines)
    {
        if (line.key != "part")
            continue;
        auto & added = segment.parts.emplace_back();
        readNested(line.nested, added.part, &added.small_files);
        require(unescape(line.value) == added.part.uid, "part");
        line.key = {};
    }
}

void nestedParts(Writer & writer, const Segment & segment)
{
    for (const auto & added : segment.parts)
    {
        writer.field("part", added.part.uid);
        writeNested(writer.out, added.part, &added.small_files);
    }
}

}

template <> struct Codec<Segment>
{
    static constexpr auto checksum = Checksum::Required;
    static constexpr bool has_end_mark = true;

    void operator()(auto & io, auto & r) const
    {
        nestedParts(io, r);
        require(!r.parts.empty(), "part");
        UnorderedSetWithMemoryTracking<std::string_view> uids;
        for (const auto & added : r.parts)
            require(uids.emplace(added.part.uid).second, "duplicate uid");
    }
};

template <> Segment parseRecord<Segment>(std::string_view text)
{
    return read<Segment>(text, Codec<Segment>{}, Reader::Kind::Segment);
}

template <> struct Codec<TableState>
{
    static constexpr auto checksum = Checksum::Required;
    static constexpr bool has_end_mark = true;

    void operator()(auto & io, auto & r) const
    {
        io.field("incarnation", r.incarnation);
        /// Before everything else, because a feature can change the rest.
        io.list("feature", r.features);
        checkKnownFeatures(r.features);
        io.field("generation", r.generation);
        io.field("position", r.position);
        io.field("id", r.id);
        io.field("metadata version", r.metadata_version);
        io.field("metadata", r.metadata);
        io.field("columns", r.columns);
        io.optional("definition", r.definition);
        io.optional("created", r.created);
        io.optional("replica", r.replica);
        io.field("next", r.next_mutation);
        io.optional("altered", r.altered);
        io.field("token window", r.token_window);
        /// Without a part, there is none.
        std::optional<UInt64> segments;
        if (r.segments)
            segments = r.segments;
        io.optional("segments", segments);
        require(segments != 0, "segments");
        if constexpr (!std::is_const_v<std::remove_reference_t<decltype(r)>>)
            r.segments = segments.value_or(0);
        io.each("mutation", r.mutations, [](auto & row, auto & mutation) { row(mutation.id, mutation.text); });
        io.each("partition", r.partitions, [](auto & row, auto & partition) { row(partition.id, partition.last_block); });
        io.each("part", r.parts, [](auto & row, auto & part) { row(part.name, part.uid, part.segment); });
        io.each("detached", r.detached, [](auto & row, auto & part) { row(part.uid, part.name, part.segment); });
        io.each("token", r.tokens, [](auto & row, auto & token) { row(token.hash, token.name, token.uid, token.block); });
        io.each("epoch", r.epochs, [](auto & row, auto & epoch) { row(epoch.epoch, epoch.state, epoch.mark); });
        io.list("committed", r.committed);
        checkState(r);
    }
};

template String serializeRecord<Segment>(const Segment &);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(TableState);

StateFold::StateFold(TableState state_, UInt64 token_window)
    : state(std::move(state_))
{
    state.token_window = token_window;

    for (auto & part : state.parts)
    {
        checkCanApplyPart(part.name);
        parts.emplace(std::move(part.name), Location{std::move(part.uid), part.segment});
    }
    for (auto & part : state.detached)
        detached.emplace(std::move(part.uid), Location{std::move(part.name), part.segment});
    for (auto & token : state.tokens)
        addToken(std::move(token));
    for (auto & epoch : state.epochs)
        epochs.emplace(std::move(epoch.epoch), EpochInfo{epoch.state == "closed", epoch.mark, {}});
    for (const auto & uid : state.committed)
    {
        const auto id = AttemptID::parse(uid);
        epochs.at(id.epoch).committed.emplace(id.counter);
    }
    for (auto & partition : state.partitions)
        partitions.emplace(std::move(partition.id), partition.last_block);
    for (auto & mutation : state.mutations)
        mutations.emplace(std::move(mutation.id), std::move(mutation.text));

    state.parts.clear();
    state.detached.clear();
    state.tokens.clear();
    state.epochs.clear();
    state.committed.clear();
    state.partitions.clear();
    state.mutations.clear();
}

void StateFold::apply(Int64 number, const LogEntry & entry)
{
    require(number == state.position + 1, "log number");
    /// `recovered` does not list the parts with which its table begins. Whoever began with it would come to an empty table.
    require((number == 0) == (entry.type == "create") && entry.type != "recovered", "log type");
    checkCanApply(entry);

    applyEpochs(entry);
    applyParts(entry);
    applyTokens(entry);
    applySchema(entry);
    applyBlocks(entry);

    state.position = number;
    state.id = entry.id;
    state.created.reset();
    state.replica.reset();
    /// They can say something about the state at the earlier position, and this version does not know what.
    state.extensions.clear();
}

void StateFold::applyEpochs(const LogEntry & entry)
{
    auto & author = epochs[entry.epoch];
    require(!author.closed, "log epoch");

    const auto id = AttemptID::parse(entry.id);
    if (id.kind == 'i')
    {
        /// Otherwise an earlier entry has said that this insert would never be committed.
        require(id.counter >= author.mark && author.committed.emplace(id.counter).second, "log id");
    }
    author.mark = std::max(author.mark, entry.resolved[0]);
    author.committed.erase(author.committed.begin(), author.committed.lower_bound(author.mark));
    /// The commit has closed the epoch of its author, which never joins. The author of a `close epoch` entry can be of this kind too, but the
    /// entry does not show it. Such an epoch stays open here, which does no harm: it has never inserted anything.
    if (entry.type == "create")
        author.closed = true;

    /// Its committed uids stay for ever, also if nothing can be added to them any more. A recovery offers all inserts at or above the mark
    /// that are not among them, so without them, it would offer parts that are in the table.
    if (entry.closed)
    {
        auto & closed = epochs[*entry.closed].closed;
        require(!closed, "closed");
        closed = true;
    }
}

void StateFold::applyParts(const LogEntry & entry)
{
    for (const auto & part : entry.removed)
    {
        const bool is_detached = entry.isDetachedRemoval(part);
        auto & from = is_detached ? detached : parts;
        const auto it = from.find(is_detached ? part.uid : part.name);
        require(it != from.end() && it->second.other == (is_detached ? part.name : part.uid), "removed part");
        from.erase(it);
        records.erase(part.uid);
    }

    auto add = [&](auto & to, const PartRecord & part, const String & key, const String & other)
    {
        require(to.emplace(key, Location{other}).second && records.emplace(part.uid, part).second, "added part");
    };
    for (const auto & part : entry.detached)
        add(detached, part, part.uid, part.name);
    for (const auto & added : entry.added)
        add(parts, added.part, added.part.name, added.part.uid);
}

void StateFold::addToken(TableState::DeduplicationToken token)
{
    const auto order = next_token_order++;
    /// The older one was too old for the time limit, which is not known here.
    if (auto [it, inserted] = token_orders.try_emplace(token.hash, order); !inserted)
    {
        tokens.erase(it->second);
        it->second = order;
    }
    auto partition = parsePartName(token.name).getPartitionId();
    tokens.emplace(order, LiveToken{std::move(token), std::move(partition)});
}

void StateFold::applyTokens(const LogEntry & entry)
{
    /// Otherwise a repeated insert would be taken for a duplicate although its rows are gone.
    if (!entry.void_ranges.empty())
    {
        std::erase_if(tokens, [&](const auto & item)
        {
            const auto & [token, partition] = item.second;
            const bool is_void = std::ranges::any_of(entry.void_ranges, [&](const auto & range)
            {
                return range.partition == partition && range.first <= token.block && token.block <= range.last;
            });
            if (is_void)
                token_orders.erase(token.hash);
            return is_void;
        });
    }

    for (const auto & hash : entry.tokens)
    {
        const auto & part = entry.added.front().part;
        addToken({hash, part.name, part.uid, parsePartName(part.name).min_block});
    }

    while (tokens.size() > state.token_window)
    {
        token_orders.erase(tokens.begin()->second.token.hash);
        tokens.erase(tokens.begin());
    }
}

void StateFold::applySchema(const LogEntry & entry)
{
    if (entry.metadata)
    {
        require(entry.type == "create" || *entry.metadata_version > state.metadata_version, "metadata version");
        state.metadata = *entry.metadata;
        state.columns = *entry.columns;
        state.metadata_version = *entry.metadata_version;
    }

    if (entry.mutation)
    {
        const auto id = parse<UInt64>(entry.mutation->id);
        require(id >= state.next_mutation, "mutation id");
        mutations.emplace(entry.mutation->id, entry.mutation->text);
        state.next_mutation = id + 1;
        if (entry.metadata_version)
            state.altered = entry.metadata_version;
    }

    for (const auto & id : entry.forget_mutations)
        require(mutations.erase(id) == 1, "forgotten mutation");
}

void StateFold::raiseBlock(const String & partition, Int64 block)
{
    auto & last = partitions[partition];
    last = std::max(last, block);
}

void StateFold::applyBlocks(const LogEntry & entry)
{
    for (const auto & added : entry.added)
    {
        const auto info = parsePartName(added.part.name);
        raiseBlock(info.getPartitionId(), info.max_block);
        /// The version of a part, and of a patch part too, is a block number of the original partition.
        raiseBlock(info.getOriginalPartitionId(), info.mutation);
    }
    for (const auto & range : entry.void_ranges)
        raiseBlock(range.partition, range.last);
    if (entry.mutation)
        for (const auto & [partition, block] : ReplicatedMergeTreeMutationEntry::parse(entry.mutation->text, entry.mutation->id).block_numbers)
            raiseBlock(partition, block);
}

FoldedState StateFold::finish() &&
{
    FoldedState result;

    auto move_part = [&](String name, String uid, UInt64 segment) -> TableState::Part
    {
        if (segment == TableState::no_segment)
            result.records.emplace_back(std::move(records.at(uid)));
        return {std::move(name), std::move(uid), segment};
    };
    for (auto & [name, location] : parts)
        state.parts.emplace_back(move_part(name, std::move(location.other), location.segment));
    for (auto & [uid, location] : detached)
        state.detached.emplace_back(move_part(std::move(location.other), uid, location.segment));

    for (auto & [_, live] : tokens)
        state.tokens.emplace_back(std::move(live.token));
    for (const auto & [epoch, info] : epochs)
    {
        state.epochs.emplace_back(epoch, info.closed ? "closed" : "open", info.mark);
        for (auto counter : info.committed)
            state.committed.emplace_back(AttemptID{epoch, 'i', counter}.toString());
    }
    for (const auto & [partition, last_block] : partitions)
        state.partitions.emplace_back(partition, last_block);
    for (auto & [id, text] : mutations)
        state.mutations.emplace_back(id, std::move(text));

    result.state = std::move(state);
    return result;
}

StateSize getSizeOfActiveParts(const FoldedState & state)
{
    UnorderedSetWithMemoryTracking<String> detached;
    for (const auto & part : state.state.detached)
        detached.emplace(part.uid);
    StateSize size;
    for (const auto & record : state.records)
    {
        if (detached.contains(record.uid))
            continue;
        size.rows += record.rows;
        size.bytes += record.bytes;
    }
    return size;
}

}
