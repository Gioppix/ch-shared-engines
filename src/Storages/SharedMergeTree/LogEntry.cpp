#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/PartRecordIO.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <algorithm>
#include <functional>


namespace DB::ErrorCodes
{
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::SharedMergeTree
{

using namespace RecordIO;

namespace
{

bool isKnownType(std::string_view type)
{
    static constexpr std::string_view types[] =
    {
        "create", "recovered", "insert", "update", "attach", "merge", "mutate", "drop", "detach", "replace",
        "move out", "move in", "alter", "mutation", "forget mutation", "close epoch", "empty",
    };
    return std::ranges::contains(types, type);
}

void checkType(std::string_view type)
{
    require(isKnownType(type), "log type");
}

/// The cleaner uses just a removal to enumerate objects. A dependency on the
/// same owner anywhere in this entry must give exactly the same inventory.
void checkInventory(const LogEntry & entry)
{
    /// A single record already checked all of its dependencies.
    if (entry.added.size() + entry.detached.size() + entry.removed.size() < 2)
        return;

    struct Owner
    {
        UInt64 blobs;
        UInt64 bytes;
        std::string_view incarnation;
        bool seen_part;
    };

    UnorderedMapWithMemoryTracking<std::string_view, Owner> owners;
    auto account = [&](const auto & record, std::string_view incarnation, bool is_part)
    {
        auto [it, inserted] = owners.try_emplace(record.uid, Owner{record.own_blobs, record.own_bytes, incarnation, is_part});
        if (inserted)
            return;

        auto & owner = it->second;
        require(!(is_part && owner.seen_part), "duplicate part uid");
        owner.seen_part = owner.seen_part || is_part;
        require(owner.blobs == record.own_blobs && owner.bytes == record.own_bytes, "inconsistent owner inventory");
        if (owner.incarnation.empty())
            owner.incarnation = incarnation;
        require(incarnation.empty() || owner.incarnation == incarnation, "inconsistent owner incarnation");
    };
    auto visit = [&](const RemovedPart & part, std::string_view incarnation)
    {
        account(part, incarnation, true);
        for (const auto & dep : part.deps)
            account(dep, dep.incarnation, false);
    };
    for (const auto & part : entry.removed)
        visit(part, {});
    for (const auto & part : entry.detached)
        visit(part, ownIncarnation(part));
    for (const auto & added : entry.added)
        visit(added.part, ownIncarnation(added.part));
}

/// A merge that leaves no rows only removes its inputs. The blocks between them are resolved, like after `DROP PART`.
void checkMergeWithoutResult(const auto & inputs)
{
    require(!inputs.empty(), "missing inputs");
    std::optional<MergeTreePartInfo> previous;
    for (const auto & source : inputs)
    {
        const auto input = parsePartName(source.name);
        require(!previous || input.getPartitionId() == previous->getPartitionId(), "input partition");
        require(!previous || input.min_block > previous->max_block, "input order");
        previous = input;
    }
}

/// Both the assignment and the log describe exactly the inputs removed by
/// the commit. Gaps are allowed, for example after dropping an earlier part.
void checkMerge(std::string_view type, const String & target_name, const auto & inputs, auto get_name)
{
    require(!inputs.empty(), "missing inputs");
    const auto target = parsePartName(target_name);
    Int64 previous = -1;
    for (const auto & source : inputs)
    {
        const auto input = parsePartName(get_name(source));
        require(input.getPartitionId() == target.getPartitionId(), "input partition");
        require(input.min_block > previous, "input order");
        if (previous == -1)
            require(input.min_block == target.min_block, "first block of target");
        if (type == "merge")
            require(input.level < target.level && input.mutation <= target.mutation, "merge target");
        else
            require(inputs.size() == 1 && input.level == target.level && input.mutation < target.mutation, "mutation target");
        previous = input.max_block;
    }
    require(previous == target.max_block, "last block of target");
}

void checkVoidRanges(const LogEntry & entry)
{
    if (entry.type == "drop" && entry.void_ranges.empty())
    {
        const bool detached = entry.isDetachedRemoval(entry.removed.front());
        for (const auto & part : entry.removed)
        {
            require(entry.isDetachedRemoval(part) == detached, "mixed live and detached removals");
            if (detached)
                require(AttemptID::parse(part.uid).kind == 'c', "detached uid");
        }
        return;
    }

    /// Ranges may overlap. For each start keep the farthest end of any
    /// range starting at or before it, within the same partition.
    MapWithMemoryTracking<std::pair<std::string_view, Int64>, Int64> ends;
    for (const auto & range : entry.void_ranges)
    {
        auto & end = ends[{range.partition, range.first}];
        end = std::max(end, range.last);
    }
    std::string_view partition;
    Int64 farthest = 0;
    for (auto & [key, end] : ends)
    {
        if (key.first != partition)
        {
            partition = key.first;
            farthest = 0;
        }
        farthest = std::max(farthest, end);
        end = farthest;
    }
    for (const auto & part : entry.removed)
    {
        auto input = parsePartName(part.name);
        if (input.isPatch())
        {
            require(entry.type != "detach", "detached patch part");
            continue;
        }
        auto it = ends.upper_bound({input.getPartitionId(), input.min_block});
        require(it != ends.begin(), "missing void range");
        --it;
        require(it->first.first == input.getPartitionId() && it->second >= input.max_block, "uncovered removal");
    }
}

void checkEntry(const LogEntry & entry)
{
    const auto & type = entry.type;
    checkType(type);
    checkUnique(entry.tokens, "duplicate token");
    checkUnique(entry.forget_mutations, "duplicate forgotten mutation");
    auto id = AttemptID::parse(entry.id);
    require(id.epoch == entry.epoch, "log epoch");
    bool schema = type == "create" || type == "recovered" || type == "alter";
    require(entry.metadata.has_value() == schema && entry.columns.has_value() == schema && entry.metadata_version.has_value() == schema, "schema");
    require(entry.first.has_value() == (type == "recovered"), "first");
    if (entry.first)
    {
        const auto first = StateName::parse(*entry.first);
        require(first.is_first && first.generation == 1 && first.position == 0, "first");
        require(entry.resolved == Resolved{}, "resolved");
    }
    require(type == "alter" || entry.mutation.has_value() == (type == "mutation"), "mutation");
    if (entry.mutation)
        checkMutationID(entry.mutation->id);
    require(!entry.forget_mutations.empty() == (type == "forget mutation"), "forget mutation");
    for (const auto & mutation : entry.forget_mutations)
        checkMutationID(mutation);
    require(entry.closed.has_value() == (type == "close epoch"), "closed");
    if (entry.closed)
        checkUUID(*entry.closed);
    require(entry.cross.has_value() == (type == "move in" || type == "move out"), "cross");
    if (entry.cross)
    {
        checkUUID(entry.cross->incarnation);
        require(AttemptID::parse(entry.cross->fence).isFence(), "cross");
    }

    for (const auto & added : entry.added)
        require(!added.part.unconfirmed, "unconfirmed part");
    for (const auto & part : entry.detached)
        require(!part.unconfirmed, "unconfirmed part");

    /// With `attach` for an insert from before a recovery that nobody knew to be confirmed.
    require(entry.tokens.empty() || type == "insert" || type == "attach", "token");
    for (const auto & token : entry.tokens)
        checkName(token);
    require(entry.void_ranges.empty() || type == "drop" || type == "detach" || type == "replace" || type == "move out", "void");
    for (const auto & range : entry.void_ranges)
    {
        require(isValidPartitionID(range.partition) && !range.partition.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX), "void partition");
        require(range.first <= range.last, "void");
    }

    if (type == "insert" || type == "attach" || type == "merge" || type == "mutate")
    {
        const bool adds_nothing = type == "merge" && entry.added.empty();
        require(adds_nothing || (entry.added.size() == 1 && entry.added.front().part.uid == entry.id), "add");
        if (type == "insert")
            require(id.kind == 'i', "insert uid");
        if (type == "merge" || type == "mutate")
            require(id.kind == 'm', "merge or mutation uid");
    }
    else
    {
        require(id.isFence(), "fence id");
        require(entry.added.empty() || type == "update" || type == "replace" || type == "move in", "add");
    }
    if (type == "update")
    {
        require(!entry.added.empty() && entry.added.size() <= max_parts_of_update, "add");
        for (const auto & added : entry.added)
        {
            const auto uid = AttemptID::parse(added.part.uid);
            require(uid.kind == 'u' && uid.epoch == entry.epoch, "update uid");
        }
    }

    if (type == "merge" && entry.added.empty())
        checkMergeWithoutResult(entry.removed);
    else if (type == "merge" || type == "mutate")
        checkMerge(type, entry.added.front().part.name, entry.removed, [](const auto & part) -> const String & { return part.name; });
    else if (type == "attach")
    {
        require(entry.removed.size() <= 1, "attach source");
        if (!entry.removed.empty())
        {
            const auto & source = entry.removed.front();
            require(entry.isDetachedRemoval(source) && AttemptID::parse(source.uid).kind == 'c', "detached uid");
        }
    }
    else if (type == "drop")
        require(!entry.removed.empty() || !entry.void_ranges.empty(), "drop");
    else if (type != "detach" && type != "replace" && type != "move out")
        require(entry.removed.empty(), "remove");

    if (type == "detach")
        require(!entry.detached.empty() && entry.detached.size() == entry.removed.size() && !entry.void_ranges.empty(), "detach");
    else
        require(entry.detached.empty(), "detach");

    if (type == "drop" || type == "detach" || type == "replace" || type == "move out")
        checkVoidRanges(entry);

    /// The commit only proves that the author's epoch is still open.
    auto check_clone = [&](const PartRecord & part)
    {
        const auto clone = AttemptID::parse(part.uid);
        require(clone.kind == 'c' && clone.epoch == entry.epoch, "clone uid");
    };
    if (type == "detach")
    {
        UnorderedSetWithMemoryTracking<std::string_view> originals;
        for (const auto & part : entry.removed)
            require(originals.emplace(part.name).second, "duplicate detach source");
        for (size_t i = 0; i < entry.detached.size(); ++i)
        {
            const auto & part = entry.detached[i];
            check_clone(part);
            require(part.name == entry.removed[i].name, "detach source name");
        }
    }
    UnorderedSetWithMemoryTracking<std::string_view> names;
    for (const auto & added : entry.added)
    {
        if (type == "attach" || type == "replace" || type == "move in")
        {
            check_clone(added.part);
            const auto info = parsePartName(added.part.name);
            require(!info.isPatch() && info.min_block == info.max_block && !info.mutation, "single block");
        }
        if (entry.added.size() > 1)
            require(names.emplace(added.part.name).second, "duplicate added name");
    }
    checkInventory(entry);
}

void removal(Columns & row, RemovedPart & part)
{
    row(part.name, part.uid, part.own_blobs, part.own_bytes);
    while (!row.done())
        dependency(row, part.deps.emplace_back());
    checkRemovedPart(part);
}

void removal(Row & row, const RemovedPart & part)
{
    checkRemovedPart(part);
    row(part.name, part.uid, part.own_blobs, part.own_bytes);
    for (const auto & dep : part.deps)
        dependency(row, dep);
}

void nestedRecords(Reader & reader, LogEntry & entry)
{
    for (auto & line : reader.lines)
    {
        if (line.key == "add")
        {
            auto & added = entry.added.emplace_back();
            readNested(line.nested, added.part, &added.small_files);
            require(unescape(line.value) == added.part.name, "add");
        }
        else if (line.key == "detach")
        {
            auto & part = entry.detached.emplace_back();
            readNested(line.nested, part, nullptr);
            require(unescape(line.value) == part.uid, "detach");
        }
        else
            continue;
        line.key = {};
    }
}

void nestedRecords(Writer & writer, const LogEntry & entry)
{
    for (const auto & part : entry.detached)
    {
        writer.field("detach", part.uid);
        writeNested(writer.out, part, nullptr);
    }
    for (const auto & added : entry.added)
    {
        writer.field("add", added.part.name);
        writeNested(writer.out, added.part, &added.small_files);
    }
}

}

template <> struct Codec<Attempt>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("type", r.type);
        io.field("created", r.created);
        checkType(r.type);
    }
};

bool LogEntry::isDetachedRemoval(const RemovedPart & part) const
{
    if (part.name.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
        return false;
    return type == "attach" || (type == "drop" && void_ranges.empty());
}

void Job::checkNode(std::string_view partition, std::string_view fence_id) const
{
    const auto fence = AttemptID::parse(fence_id);
    require(fence.isFence() && fence.epoch == AttemptID::parse(uid).epoch, "job fence");
    require(parsePartName(target).getPartitionId() == partition, "job partition");
}

template <> struct Codec<Job>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("type", r.type);
        io.field("uid", r.uid);
        io.field("target", r.target);
        io.list("input", r.inputs);
        io.field("created", r.created);
        require(r.type == "merge" || r.type == "mutate", "job type");
        require(AttemptID::parse(r.uid).kind == 'm', "job uid");
        checkMerge(r.type, r.target, r.inputs, std::identity{});
    }
};

template <> struct Codec<LogEntry>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("type", r.type);
        io.field("epoch", r.epoch);
        io.field("id", r.id);
        io.field("resolved", r.resolved[0], r.resolved[1], r.resolved[2], r.resolved[3]);
        io.field("replica", r.replica);
        checkName(r.replica, io.userInputError());
        io.field("created", r.created);
        io.list("token", r.tokens);
        io.each("void", r.void_ranges, [](auto & row, auto & range) { row(range.partition, range.first, range.last); });
        io.optionalRow("cross", r.cross, [](auto & row, auto & cross) { row(cross.fence, cross.incarnation); });
        io.optional("metadata", r.metadata);
        io.optional("columns", r.columns);
        io.optional("metadata version", r.metadata_version);
        io.optional("first", r.first);
        io.optionalRow("mutation", r.mutation, [](auto & row, auto & mutation) { row(mutation.id, mutation.text); });
        io.list("forget mutation", r.forget_mutations);
        io.optional("closed", r.closed);
        io.each("remove", r.removed, [](auto & row, auto & part) { removal(row, part); });
        nestedRecords(io, r);
        checkEntry(r);
    }
};

template <> LogEntry parseRecord<LogEntry>(std::string_view text)
{
    return read<LogEntry>(text, Codec<LogEntry>{}, Reader::Kind::Log);
}

LogEntry parseEntryOfDelta(std::string_view text)
{
    /// It is the first key, and no value contains a line break.
    static constexpr std::string_view key = "\ntype: ";
    if (const auto begin = text.find(key); begin != std::string_view::npos)
    {
        const auto type = text.substr(begin + key.size(), text.find('\n', begin + key.size()) - begin - key.size());
        if (!isKnownType(type))
            throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
                "The log in the object storage has an entry of the type '{}', which this version of SharedMergeTree does not know",
                type.substr(0, 64));
    }
    return parseRecord<LogEntry>(text);
}

template String serializeRecord<LogEntry>(const LogEntry &);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Attempt);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Job);

bool hasDroppedParts(const LogEntry & entry)
{
    /// The second step of a deletion (`DROP DETACHED PARTITION`) and patch parts that nobody needs any more have no void range.
    return entry.type == "replace" || (entry.type == "drop" && !entry.void_ranges.empty());
}

void checkCanApplyPart(std::string_view part_name)
{
    if (part_name.starts_with(MergeTreePartInfo::PATCH_PART_PREFIX))
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "The table has the patch part {} of a lightweight UPDATE, which this version of SharedMergeTree does not support", part_name);
}

void checkCanApply(const LogEntry & entry)
{
    if (entry.type == "update")
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "The log has the lightweight UPDATE {}, which this version of SharedMergeTree does not support", entry.id);
    for (const auto & added : entry.added)
        checkCanApplyPart(added.part.name);
    for (const auto & removed : entry.removed)
        checkCanApplyPart(removed.name);
}

}
