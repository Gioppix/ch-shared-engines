#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/PartRecordIO.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <algorithm>


namespace DB::SharedMergeTree
{

using namespace RecordIO;

namespace
{

void checkType(std::string_view type)
{
    static constexpr std::string_view types[] =
    {
        "create", "insert", "update", "attach", "merge", "mutate", "drop", "detach", "replace",
        "move out", "move in", "alter", "mutation", "forget mutation", "close epoch", "empty",
    };
    require(std::ranges::contains(types, type), "log type");
}

void checkMutationID(std::string_view id)
{
    require(id.size() == 10 && id.find_first_not_of("0123456789") == std::string_view::npos, "mutation id");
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

void checkEntry(const LogEntry & entry)
{
    const auto & type = entry.type;
    checkType(type);
    checkUnique(entry.tokens, "duplicate token");
    checkUnique(entry.forget_mutations, "duplicate forgotten mutation");
    auto id = AttemptID::parse(entry.id);
    require(id.epoch == entry.epoch, "log epoch");
    bool schema = type == "create" || type == "alter";
    require(entry.metadata.has_value() == schema && entry.columns.has_value() == schema && entry.metadata_version.has_value() == schema, "schema");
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

    require(entry.tokens.empty() || type == "insert", "token");
    for (const auto & token : entry.tokens)
        checkName(token);
    require(entry.void_ranges.empty() || type == "drop" || type == "detach" || type == "replace" || type == "move out", "void");
    for (const auto & range : entry.void_ranges)
    {
        require(isValidPartitionID(range.partition), "void partition");
        require(range.first <= range.last, "void");
    }

    if (type == "insert" || type == "update" || type == "attach" || type == "merge" || type == "mutate")
    {
        require(entry.added.size() == 1 && entry.added.front().part.uid == entry.id, "add");
        if (type == "insert")
            require(id.kind == 'i', "insert uid");
        if (type == "update")
            require(id.kind == 'u', "update uid");
        if (type == "attach")
            require(id.kind == 'c', "attach uid");
        if (type == "merge" || type == "mutate")
            require(id.kind == 'm', "merge or mutation uid");
    }
    else
    {
        require(id.isFence(), "fence id");
        require(entry.added.empty() || type == "replace" || type == "move in", "add");
    }

    if (type == "merge")
        require(!entry.removed.empty(), "merge sources");
    else if (type == "mutate")
        require(entry.removed.size() == 1, "mutation source");
    else if (type == "attach")
        require(entry.removed.size() <= 1, "attach source");
    else if (type == "drop")
        require(!entry.removed.empty() || !entry.void_ranges.empty(), "drop");
    else if (type != "detach" && type != "replace" && type != "move out")
        require(entry.removed.empty(), "remove");

    if (type == "detach")
        require(!entry.detached.empty() && entry.detached.size() == entry.removed.size() && !entry.void_ranges.empty(), "detach");
    else
        require(entry.detached.empty(), "detach");

    if (type == "detach")
    {
        UnorderedSetWithMemoryTracking<std::string_view> originals;
        for (const auto & part : entry.removed)
            require(originals.emplace(part.name).second, "duplicate detach source");
        for (const auto & part : entry.detached)
        {
            require(AttemptID::parse(part.uid).kind == 'c', "detach uid");
            require(originals.erase(part.name) == 1, "detach source name");
        }
    }
    UnorderedSetWithMemoryTracking<std::string_view> names;
    for (const auto & added : entry.added)
    {
        if (type == "replace" || type == "move in")
            require(AttemptID::parse(added.part.uid).kind == 'c', "clone uid");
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
        checkPartName(r.target);
        checkUnique(r.inputs, "duplicate job input");
        require(!r.inputs.empty() && (r.type == "merge" || r.inputs.size() == 1), "job inputs");
        for (const auto & input : r.inputs)
            checkPartName(input);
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

template String serializeRecord<LogEntry>(const LogEntry &);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Attempt);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Job);

}
