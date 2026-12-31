#include <Storages/SharedMergeTree/RecordIO.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/quoteString.h>
#include <IO/Deflate/Checksums.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <limits>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::SharedMergeTree
{

using namespace RecordIO;

namespace
{

void checkID(std::string_view epoch, char kind)
{
    checkUUID(epoch);
    require(std::string_view("iumcf").contains(kind), "attempt kind");
}

void checkShards(UInt64 shards)
{
    require(shards >= 1 && shards <= 256, "shards");
}

void checkPath(std::string_view path, int error_code)
{
    if (!path.starts_with('/') || path.ends_with('/'))
        throw Exception(error_code, "Invalid SharedMergeTree Keeper path");
    while (!path.empty())
    {
        path.remove_prefix(1);
        auto end = path.find('/');
        checkName(path.substr(0, end), error_code);
        if (end == std::string_view::npos)
            break;
        path.remove_prefix(end);
    }
}

}

bool isDamagedRecord(const Exception & e)
{
    return e.code() == ErrorCodes::CORRUPTED_DATA || e.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION;
}

void checkKnownFeatures(const VectorWithMemoryTracking<String> & features)
{
    for (const auto & feature : features)
        if (!std::ranges::contains(Format::known_features, std::string_view(feature)))
            throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown required SharedMergeTree feature {}",
                quoteString(std::string_view(feature).substr(0, 64)));
    checkUnique(features, "duplicate feature");
}

void checkKeeperPath(std::string_view path)
{
    checkPath(path, ErrorCodes::BAD_ARGUMENTS);
}

AttemptID AttemptID::parse(std::string_view text)
{
    require(text.size() >= 35 && text[32] == '-', "attempt id");
    checkID(text.substr(0, 32), text[33]);
    return {String(text.substr(0, 32)), text[33], number<UInt64>(text.substr(34))};
}

String AttemptID::toString() const
{
    checkID(epoch, kind);
    return fmt::format("{}-{}{}", epoch, kind, counter);
}

String AttemptID::blobKey(std::string_view incarnation, UInt64 shards, UInt64 number_) const
{
    checkUUID(incarnation);
    checkShards(shards);
    require(!isFence(), "blob owner");
    auto uid = toString();
    auto shard = Deflate::crc32(0, uid.data(), uid.size()) % shards;
    return fmt::format("{:02x}/{}/{}/{}{}/{}", shard, incarnation, epoch, kind, counter, number_);
}

std::optional<AttemptID> AttemptID::tryParseBlobKey(std::string_view key, std::string_view incarnation, UInt64 shards)
{
    auto rest = key;
    std::array<std::string_view, 5> components;
    for (auto & component : components)
    {
        const auto end = std::min(rest.find('/'), rest.size());
        component = rest.substr(0, end);
        rest.remove_prefix(std::min(end + 1, rest.size()));
    }
    const auto epoch_text = components[2];
    const auto kind_and_counter = components[3];
    if (epoch_text.size() != 32 || epoch_text.find_first_not_of("0123456789abcdef") != std::string_view::npos
        || kind_and_counter.empty() || !std::string_view("iumc").contains(kind_and_counter.front()))
        return {};

    auto try_parse = [](std::string_view text) -> std::optional<UInt64>
    {
        UInt64 value = 0;
        const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
        if (error != std::errc{} || end != text.data() + text.size())
            return {};
        return value;
    };
    const auto counter_value = try_parse(kind_and_counter.substr(1));
    const auto number_value = try_parse(components[4]);
    if (!counter_value || !number_value)
        return {};

    /// This also compares the shard and the incarnation, and refuses other spellings of a number and further components.
    AttemptID result{String(epoch_text), kind_and_counter.front(), *counter_value};
    if (result.blobKey(incarnation, shards, *number_value) != key)
        return {};
    return result;
}

template <> struct Codec<RootID>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("root id", r.root_id);
        checkUUID(r.root_id);
    }
};

template <> struct Codec<TableMarker>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("incarnation", r.incarnation);
        io.field("root", r.root);
        io.field("root id", r.root_id);
        io.field("shards", r.shards);
        checkUUID(r.incarnation);
        checkPath(r.root, io.userInputError());
        checkUUID(r.root_id);
        checkShards(r.shards);
        io.optionalRow("x-database entry", r.database_entry, [](auto & row, auto & value) { row(value.zookeeper_path, value.czxid, value.number); });
        if (r.database_entry)
            checkPath(r.database_entry->zookeeper_path, io.userInputError());
    }
};

template <> struct Codec<Recovering>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("source", r.source);
        io.field("incarnation", r.incarnation);
        io.field("root", r.root);
        io.field("root id", r.root_id);
        io.field("shards", r.shards);
        checkUUID(r.source);
        checkUUID(r.incarnation);
        require(r.source != r.incarnation, "source");
        checkPath(r.root, io.userInputError());
        checkUUID(r.root_id);
        checkShards(r.shards);
    }
};

template <> struct Codec<RegistryEntry>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("T", r.table_path);
        io.field("incarnation", r.incarnation);
        io.field("root id", r.root_id);
        io.field("object storage", r.object_storage);
        io.field("endpoint", r.endpoint);
        io.field("bucket", r.bucket);
        io.field("prefix", r.prefix);
        io.field("shards", r.shards);
        io.optional("foreign", r.foreign);
        io.optional("returnable", r.returnable);
        require(r.foreign.value_or(1) == 1 && r.returnable.value_or(1) == 1 && !(r.foreign && r.returnable), "registration of a dropped table");
        checkPath(r.table_path, io.userInputError());
        checkUUID(r.incarnation);
        checkUUID(r.root_id);
        checkShards(r.shards);
        require(!r.object_storage.empty(), "object storage");
    }
};

template <> struct Codec<TableObject>
{
    static constexpr auto checksum = RecordIO::Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("incarnation", r.incarnation);
        io.field("T", r.table_path);
        io.field("root", r.root);
        io.field("root id", r.root_id);
        io.field("shards", r.shards);
        io.field("created", r.created);
        checkUUID(r.incarnation);
        checkPath(r.table_path, io.userInputError());
        checkPath(r.root, io.userInputError());
        checkUUID(r.root_id);
        checkShards(r.shards);
    }
};

template <> struct Codec<Format>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("layout version", r.layout_version);
        io.list("feature", r.features);
        if (r.layout_version != 1)
            throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown SharedMergeTree layout version {}", r.layout_version);
        checkKnownFeatures(r.features);
    }
};

template <> struct Codec<Recovery>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("generation", r.generation);
        io.field("state", r.state);
        io.field("position", r.position);
        io.optional("id", r.id);
        if (r.state == "starting" || r.state == "on")
        {
            require(r.generation != 0, "generation");
            require(r.id.has_value(), "id");
            AttemptID::parse(*r.id);
        }
        /// A table whose recovery was turned off.
        else if (r.state != "off" || r.generation != 0 || r.position != 0 || r.id)
            throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
                "Unsupported SharedMergeTree recovery state {} at generation {} and position {}",
                quoteString(std::string_view(r.state).substr(0, 64)), r.generation, r.position);
    }
};

template <> struct Codec<Epoch>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("replica", r.replica);
        io.field("server", r.server);
        io.field("host", r.host);
        io.field("supported layout", r.supported_layout);
        io.list("supported feature", r.supported_features);
        checkUnique(r.supported_features, "duplicate supported feature");
        io.field("created", r.created);
        io.field("session timeout", r.session_timeout_ms);
        io.optional("data directory", r.data_directory);
        checkName(r.replica, io.userInputError());
        checkUUID(r.server);
        require(r.supported_layout >= 1, "supported layout");
        require(r.session_timeout_ms > 0 && r.session_timeout_ms <= std::numeric_limits<Int32>::max(), "session timeout");
        if (r.data_directory)
        {
            checkUUID(*r.data_directory);
            require(*r.data_directory != "00000000000000000000000000000000", "data directory");
        }
    }
};

template <> struct Codec<Replica>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("epoch", r.epoch);
        io.field("server", r.server);
        io.field("table uuid", r.table_uuid);
        checkUUID(r.epoch);
        checkUUID(r.server);
        checkUUID(r.table_uuid);
        require(r.table_uuid != "00000000000000000000000000000000", "table uuid");
        io.optionalRow("database replica", r.database_replica, [](auto & row, auto & value) { row(value.path, value.shard, value.replica); });
        if (r.database_replica)
        {
            checkPath(r.database_replica->path, io.userInputError());
            require(!r.database_replica->shard.empty() && !r.database_replica->replica.empty(), "database replica");
        }
    }
};

template <> struct Codec<Active>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("server", r.server);
        checkUUID(r.server);
    }
};

template <> struct Codec<Cleaner>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("epoch", r.epoch);
        checkUUID(r.epoch);
    }
};

template <> struct Codec<ClosedEpochs>
{
    void operator()(auto & io, auto & r) const
    {
        io.list("epoch", r.epochs);
        checkUnique(r.epochs, "duplicate epoch");
        for (const auto & epoch : r.epochs)
            checkUUID(epoch);
    }
};

template <> struct Codec<ClosedEpoch>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("created", r.created);
    }
};

template <> struct Codec<Replaced>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("generation", r.generation);
        require(r.generation != 0, "generation");
    }
};

template <> struct Codec<Position>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("writes", r.writes);
        io.applied(r.applied);
        io.list("in use", r.in_use);
        checkUnique(r.in_use, "duplicate in use");
        io.field("resolved", r.resolved[0], r.resolved[1], r.resolved[2], r.resolved[3]);
    }
};

template <> struct Codec<Token>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("name", r.name);
        io.field("uid", r.uid);
        io.field("block", r.block);
        /// A merge leaves the deduplication token of the original insert intact. A token of the kind `c` belongs to an insert that a
        /// recovery has found, and that was attached after that.
        const auto info = parsePartName(r.name);
        const auto kind = AttemptID::parse(r.uid).kind;
        require((kind == 'i' || kind == 'c') && !info.isPatch(), "token owner");
        require(info.min_block == r.block && info.max_block == r.block && info.level <= 1 && !info.mutation, "token block");
    }
};

template <> struct Codec<BlockNumbers>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("base", r.base);
        io.each("void", r.void_ranges, [](auto & row, auto & range)
        {
            row(range.first, range.last);
            require(range.first <= range.last, "void");
        });
    }
};

template <> struct Codec<Mutations>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("next", r.next);
        require(r.next < 10'000'000'000ULL, "next");
        io.optional("altered", r.altered);
        require(!r.altered || *r.altered > 0, "altered");
    }
};

template <> struct Codec<Reference>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("incarnation", r.incarnation);
        io.field("T", r.table_path);
        io.field("own blobs", r.own_blobs);
        io.field("own bytes", r.own_bytes);
        checkUUID(r.incarnation);
        checkPath(r.table_path, io.userInputError());
        require(r.own_blobs != 0, "own blobs");
    }
};

template <> struct Codec<Cleaning>
{
    void operator()(auto & io, auto & r) const
    {
        io.list("uid", r.uids);
        checkUnique(r.uids, "duplicate uid");
        for (const auto & uid : r.uids)
            require(!AttemptID::parse(uid).isFence(), "uid");
    }
};

template <> struct Codec<InsertTokens>
{
    void operator()(auto & io, auto & r) const
    {
        io.list("token", r.tokens);
        checkUnique(r.tokens, "duplicate token");
        for (const auto & token : r.tokens)
            checkName(token);
    }
};

template <> struct Codec<LastCleaning>
{
    void operator()(auto & io, auto & r) const
    {
        io.optional("finished", r.finished);
        io.field("replica", r.replica);
        io.optional("error", r.error);
        io.optional("swept", r.swept);
        io.optional("sweep error", r.sweep_error);
        require(!r.replica.empty(), "replica");
        for (const auto & error : {r.error, r.sweep_error})
            require(!error || (!error->empty() && error->size() <= LastCleaning::max_error_size), "error");
        require(r.swept || !r.sweep_error, "sweep error");
    }
};

INSTANTIATE_SHARED_MERGE_TREE_RECORD(RootID);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(TableMarker);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Recovering);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(RegistryEntry);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(TableObject);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Format);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Recovery);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Replaced);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Epoch);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Replica);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Active);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Cleaner);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(ClosedEpochs);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(ClosedEpoch);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Position);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Token);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(BlockNumbers);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Mutations);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Reference);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Cleaning);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(InsertTokens);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(LastCleaning);

}
