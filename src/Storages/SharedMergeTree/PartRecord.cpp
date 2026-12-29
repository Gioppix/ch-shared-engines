#include <Storages/SharedMergeTree/PartRecordIO.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/Hex.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>


namespace DB::SharedMergeTree
{

using namespace RecordIO;

namespace
{

constexpr std::string_view projection_archive_suffix = ".proj/data.packed";
constexpr std::string_view invalidated_columns_file = "invalidated_system_columns.txt";

bool isLowerHex(std::string_view text)
{
    return text.find_first_not_of("0123456789abcdef") == std::string_view::npos;
}

void checkHash(std::string_view hash, const char * what)
{
    require(hash.size() == 32 && isLowerHex(hash), what);
}

void checkMetadataHash(std::string_view hash)
{
    checkHash(hash, "metadata hash");
}

String decodeHex(std::string_view text)
{
    require(text.size() % 2 == 0 && isLowerHex(text), "binary data");
    String bytes(text.size() / 2, '\0');
    for (size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<char>(unhex2(text.data() + 2 * i));
    return bytes;
}

void binaryField(Columns & columns, String & bytes)
{
    bytes = decodeHex(columns.next());
}

void binaryField(Row & row, const String & bytes)
{
    row(hexString(bytes.data(), bytes.size()));
}

void checkFilePath(std::string_view path)
{
    while (true)
    {
        auto slash = path.find('/');
        checkName(path.substr(0, slash));
        if (slash == std::string_view::npos)
            break;
        path.remove_prefix(slash + 1);
    }
}

struct BlobKey
{
    std::string_view incarnation;
    String uid;
    UInt64 number;
};

BlobKey parseKey(std::string_view key)
{
    auto component = [&]()
    {
        auto slash = key.find('/');
        require(slash != std::string_view::npos, "blob key");
        auto result = key.substr(0, slash);
        key.remove_prefix(slash + 1);
        return result;
    };
    auto shard = component();
    require(shard.size() == 2 && isLowerHex(shard), "blob shard");
    auto incarnation = component();
    checkUUID(incarnation);
    auto epoch = component();
    checkUUID(epoch);
    auto suffix = component();
    auto uid = fmt::format("{}-{}", epoch, suffix);
    require(!AttemptID::parse(uid).isFence(), "blob uid");
    return {incarnation, std::move(uid), number<UInt64>(key)};
}

void checkFiles(const VectorWithMemoryTracking<Blob> & blobs, const VectorWithMemoryTracking<File> & small_files)
{
    UnorderedSetWithMemoryTracking<std::string_view> paths;
    for (const auto & blob : blobs)
    {
        checkFilePath(blob.path);
        require(paths.emplace(blob.path).second, "duplicate blob path");
        /// It is needed whenever the part is opened, and would cost a request of its own.
        require(blob.path != invalidated_columns_file, "object of invalidated columns");
    }
    for (const auto & file : small_files)
    {
        checkFilePath(file.path);
        require(paths.emplace(file.path).second, "duplicate small file path");
    }
}

/// A file written twice leaves the earlier blob outside the manifest. Only the inventory
/// can prove that every number exists. Never allocate by a count read from the record.
void checkOwners(const PartRecord & part, const VectorWithMemoryTracking<Blob> * blobs)
{
    struct Owner
    {
        std::string_view incarnation;
        UInt64 count;
        UInt64 bytes;
        UnorderedSetWithMemoryTracking<UInt64> numbers;
    };

    UnorderedMapWithMemoryTracking<std::string_view, Owner> owners;
    owners.emplace(part.uid, Owner{{}, part.own_blobs, part.own_bytes, {}});
    for (const auto & dep : part.deps)
        owners.emplace(dep.uid, Owner{dep.incarnation, dep.own_blobs, dep.own_bytes, {}});

    auto account = [&](const BlobKey & key, UInt64 size, bool is_manifest)
    {
        auto it = owners.find(key.uid);
        require(it != owners.end(), "unknown blob owner");
        auto & owner = it->second;
        if (owner.incarnation.empty())
            owner.incarnation = key.incarnation;
        require(owner.incarnation == key.incarnation && key.number < owner.count && owner.numbers.insert(key.number).second, "blob number");
        require(!is_manifest || key.number == owner.count - 1, "manifest number");
        require(size <= owner.bytes, "blob size");
        owner.bytes -= size;
    };

    if (part.manifest)
    {
        auto key = parseKey(part.manifest->key);
        require(key.uid == part.uid || part.own_blobs == 0, "borrowed manifest");
        account(key, part.manifest->size, true);
    }
    if (!blobs)
        return;

    UnorderedMapWithMemoryTracking<std::string_view, UInt64> projections;
    for (const auto & projection : part.projections)
        projections.emplace(projection.name, projection.metadata_end);
    bool has_packed = false;
    size_t projection_archives = 0;
    for (const auto & blob : *blobs)
    {
        account(parseKey(blob.key), blob.size, false);
        if (blob.path == "data.packed")
        {
            require(part.index_end <= blob.size, "head");
            has_packed = true;
        }
        else if (std::string_view path = blob.path; part.storage == "packed" && path.ends_with(projection_archive_suffix))
        {
            path.remove_suffix(projection_archive_suffix.size());
            const auto it = projections.find(path);
            require(it != projections.end() && it->second <= blob.size, "projection");
            ++projection_archives;
        }
    }
    require(part.storage != "packed" || has_packed, "data.packed");
    require(projection_archives == projections.size(), "projection without an archive");
    for (const auto & [_, owner] : owners)
        require(owner.numbers.size() < owner.count || owner.bytes == 0, "own bytes");
    for (const auto & dep : part.deps)
        require(!owners.at(dep.uid).numbers.empty(), "unused dependency");
}

void blobFields(auto & io, auto & blobs)
{
    io.each("blob", blobs, [](auto & row, auto & blob) { row(blob.key, blob.size, blob.path); });
}

void partitionField(Reader & reader, std::optional<String> & partition)
{
    reader.one("partition", [&](Columns & row) { binaryField(row, partition.emplace()); }, false);
}

void partitionField(Writer & writer, const std::optional<String> & partition)
{
    if (partition)
        writer.one("partition", [&](Row & row) { binaryField(row, *partition); });
}

void checkSmallFiles(const PartRecord & part, const std::optional<String> & small_files)
{
    if (!small_files)
        return;
    require(part.isMetadata(*small_files), "small files");
    if (part.storage == "full")
        part.checkManifest(parseRecord<Manifest>(*small_files));
}

}

std::string_view RecordIO::ownIncarnation(const PartRecord & part)
{
    if (part.own_blobs == 0)
        return {};
    if (part.manifest)
        return parseKey(part.manifest->key).incarnation;
    for (const auto & blob : part.blobs)
    {
        auto key = parseKey(blob.key);
        if (key.uid == part.uid)
            return key.incarnation;
    }
    return {};
}

void RecordIO::checkRemovedPart(const RemovedPart & part)
{
    const auto info = parsePartName(part.name);
    auto id = AttemptID::parse(part.uid);
    require(!id.isFence(), "part uid");
    if (id.kind == 'i')
        require(!info.isPatch() && info.min_block == info.max_block && info.level <= 1 && !info.mutation, "insert part");
    /// The version is the block of this update in the original partition.
    if (id.kind == 'u')
        require(info.isPatch() && info.min_block == info.max_block && info.level == 0 && info.mutation > 0, "patch part");
    /// A patch part of the kind `c` was cloned by a recovery. No log entry adds one.
    if (part.own_blobs == 0)
        require((id.kind == 'm' || id.kind == 'c') && part.own_bytes == 0, "own blobs");
    UnorderedSetWithMemoryTracking<std::string_view> owners;
    for (const auto & dep : part.deps)
    {
        checkUUID(dep.incarnation);
        require(!AttemptID::parse(dep.uid).isFence() && dep.own_blobs > 0, "dep");
        require(dep.uid != part.uid && owners.emplace(dep.uid).second, "duplicate dependency");
    }
}

template <> struct Codec<Retired>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("uid", r.uid);
        io.field("name", r.name);
        io.field("own blobs", r.own_blobs);
        io.field("own bytes", r.own_bytes);
        io.each("dep", r.deps, [](auto & row, auto & dep) { dependency(row, dep); });
        checkRemovedPart(r);
    }
};

template <> struct Codec<PartRecord>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("uid", r.uid);
        io.field("name", r.name);
        io.field("rows", r.rows);
        io.field("bytes", r.bytes);
        io.field("uncompressed bytes", r.uncompressed_bytes);
        io.field("metadata version", r.metadata_version);
        io.optional("ttl hash", r.ttl_hash);
        io.optional("column ttl hash", r.column_ttl_hash);
        partitionField(io, r.partition);
        io.each("minmax", r.minmax, [](auto & row, auto & file)
        {
            row(file.path);
            binaryField(row, file.data);
            checkName(file.path);
            require(file.path.starts_with("minmax_") && file.path.ends_with(".idx"), "minmax");
        });
        io.field("checksum", r.checksum);
        io.optional("invalidated columns", r.invalidated_columns);
        io.field("created", r.created);
        io.field("storage", r.storage);
        io.field("head", r.metadata_end, r.index_end);
        io.field("metadata hash", r.metadata_hash);
        io.each("projection", r.projections, [](auto & row, auto & projection)
        {
            row(projection.name, projection.metadata_end, projection.metadata_hash);
        });
        io.field("own blobs", r.own_blobs);
        blobFields(io, r.blobs);
        io.optionalRow("manifest", r.manifest, [](auto & row, auto & location) { row(location.key, location.size); });
        io.field("own bytes", r.own_bytes);
        io.each("dep", r.deps, [](auto & row, auto & dep) { dependency(row, dep); });
        io.optionalRow("unconfirmed", r.unconfirmed, [](auto & row, auto & value)
        {
            row(value.status, value.written);
            optionalColumn(row, value.recovered_version);
        });

        checkRemovedPart(r);
        if (r.unconfirmed)
        {
            const auto info = parsePartName(r.name);
            const auto & status = r.unconfirmed->status;
            require(status == "open" || status == "closed" || status == "duplicate", "unconfirmed");
            require(AttemptID::parse(r.uid).kind == 'c' && !info.isPatch() && info.min_block == info.max_block && !info.level && !info.mutation,
                "unconfirmed part");
            require(!r.unconfirmed->recovered_version || (*r.unconfirmed->recovered_version >= 0 && *r.unconfirmed->recovered_version < r.metadata_version),
                "version of an unconfirmed part");
            /// The recovery that has found it has copied its objects. Later ones refer to the copy.
            require(r.own_blobs ? r.deps.empty() : r.deps.size() == 1, "objects of an unconfirmed part");
        }
        require(r.partition || r.minmax.empty(), "partition");
        UnorderedSetWithMemoryTracking<std::string_view> minmax_paths;
        for (const auto & file : r.minmax)
            require(minmax_paths.emplace(file.path).second, "duplicate minmax");
        require(r.checksum.size() == 32 && r.checksum.find_first_not_of("0123456789ABCDEF") == String::npos, "checksum");
        require(r.storage == "full" || r.storage == "packed", "storage");
        require(r.metadata_end <= r.index_end && (r.storage == "packed" || r.index_end == 0), "head");
        require(r.blobs.empty() == r.manifest.has_value(), "blob or manifest");
        require(r.storage == "packed" || (r.manifest && r.projections.empty() && !r.invalidated_columns), "full part");
        /// The block numbers in a patch part are its content, so they always count.
        require(!r.invalidated_columns || (!r.invalidated_columns->empty() && !parsePartName(r.name).isPatch()), "invalidated columns");
        checkMetadataHash(r.metadata_hash);
        if (r.ttl_hash)
            checkHash(*r.ttl_hash, "ttl hash");
        if (r.column_ttl_hash)
            checkHash(*r.column_ttl_hash, "column ttl hash");
        UnorderedSetWithMemoryTracking<std::string_view> projection_names;
        for (const auto & projection : r.projections)
        {
            checkName(projection.name);
            require(projection.metadata_end > 0 && projection_names.emplace(projection.name).second, "projection");
            checkMetadataHash(projection.metadata_hash);
        }
        checkFiles(r.blobs, {});
        checkOwners(r, r.manifest ? nullptr : &r.blobs);
    }
};

void AddedPart::checkSmallFiles() const
{
    SharedMergeTree::checkSmallFiles(part, small_files);
}

bool PartRecord::isMetadata(std::string_view data) const
{
    /// A packed part can have a manifest too, but its metadata is always in the archive.
    return data.size() == (storage == "packed" ? metadata_end : manifest->size) && sipHash128String(data.data(), data.size()) == metadata_hash;
}

void PartRecord::checkManifest(const Manifest & contents) const
{
    require(manifest && contents.uid == parseKey(manifest->key).uid, "manifest owner");
    if (parsePartName(name).isPatch())
        for (const auto & file : contents.files)
            require(file.path != invalidated_columns_file, "invalidated columns");
    checkOwners(*this, &contents.blobs);
}

void PartRecord::removeUnusedOwners(const Manifest & contents)
{
    UnorderedSetWithMemoryTracking<String> used;
    for (const auto & blob : contents.blobs)
        used.emplace(parseKey(blob.key).uid);
    std::erase_if(deps, [&](const auto & dep) { return !used.contains(dep.uid); });
}

void PartRecord::checkOwnKeys(std::string_view incarnation, UInt64 shards, const Manifest * contents) const
{
    auto id = AttemptID::parse(uid);
    auto check = [&](std::string_view key)
    {
        auto parsed = parseKey(key);
        if (parsed.uid == uid)
            require(key == id.blobKey(incarnation, shards, parsed.number), "blob location");
    };
    if (manifest)
        check(manifest->key);
    for (const auto & blob : contents ? contents->blobs : blobs)
        check(blob.key);
}

void RecordIO::readNested(std::string_view text, PartRecord & part, std::optional<String> * small_files)
{
    Reader reader(text, Reader::Kind::Nested);
    Codec<PartRecord>{}(reader, part);
    if (small_files)
        reader.optional("small files", *small_files);
    reader.finish(part.extensions);
}

void RecordIO::writeNested(WriteBuffer & out, const PartRecord & part, const std::optional<String> * small_files)
{
    Writer writer(out);
    Codec<PartRecord>{}(writer, part);
    if (small_files)
    {
        checkSmallFiles(part, *small_files);
        writer.optional("small files", *small_files);
    }
    writer.finish(part.extensions);
    out << '\n';
}

namespace
{

void checkManifestFields(const Manifest & contents)
{
    require(!AttemptID::parse(contents.uid).isFence(), "manifest uid");
    checkFiles(contents.blobs, contents.files);
    for (const auto & blob : contents.blobs)
        parseKey(blob.key);
}

}

template <> Manifest parseRecord<Manifest>(std::string_view text)
{
    Manifest result;
    Reader reader(text, Reader::Kind::Payload);
    reader.field("uid", result.uid);
    blobFields(reader, result.blobs);
    reader.each("file", result.files, [&](Columns & row, File & file)
    {
        UInt64 size = 0;
        row(file.path, size);
        require(size <= reader.payload.size(), "small file size");
        file.data = reader.payload.substr(0, size);
        reader.payload.remove_prefix(size);
    });
    require(reader.payload.empty(), "manifest payload");
    reader.finish(result.extensions);
    checkManifestFields(result);
    return result;
}

template <> String serializeRecord<Manifest>(const Manifest & record)
{
    return RecordIO::serialize<Manifest>([&](WriteBuffer & out)
    {
        checkManifestFields(record);
        out << "format version: 1\n";
        Writer writer(out);
        writer.field("uid", record.uid);
        blobFields(writer, record.blobs);
        writer.each("file", record.files, [](Row & row, const File & file) { row(file.path, file.data.size()); });
        writer.finish(record.extensions);
        out << '\n';
        for (const auto & file : record.files)
            out << file.data;
    });
}

INSTANTIATE_SHARED_MERGE_TREE_RECORD(PartRecord);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Retired);

}
