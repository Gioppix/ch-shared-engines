#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>

#include <Core/SettingsEnums.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Formats/FormatSettings.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromString.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Storages/Statistics/Statistics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/threadPoolCallbackRunner.h>

#include <algorithm>
#include <filesystem>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char smt_new_part_differs_from_files[];
    extern const char smt_new_part_has_other_size_in_files[];
    extern const char smt_new_part_loses_columns_substreams[];
    extern const char smt_new_part_loses_stream[];
    extern const char smt_write_manifest_fail[];
}

using namespace SharedMergeTree;

namespace
{

constexpr auto partition_file = "partition.dat";
/// For one log entry, whatever the setting allows for a part. An entry of an insert or a merge adds one part. Every replica reads it.
constexpr UInt64 max_bytes_of_small_files_in_entry = 256 * 1024;

/// If an archive has at most this many bytes after the files that are read to open the part, the log entry gets the whole archive.
constexpr UInt64 max_bytes_after_metadata_of_tiny_part = 4 * 1024;

bool isMetadataFile(std::string_view name)
{
    return std::ranges::contains(IMergeTreeDataPart::getCommonMetadataFiles(), name) || (name.starts_with("minmax_") && name.ends_with(".idx"))
        || name == "invalidated_system_columns.txt";
}

/// Collects the files of a part and of its projections: the ones with an object, and the small ones without.
void collectFiles(const IMetadataStorage & metadata, const std::string & directory, const String & prefix, size_t key_prefix_size, Manifest & res)
{
    for (auto it = metadata.iterateDirectory(directory); it->isValid(); it->next())
    {
        const auto name = it->name();
        const auto path = std::filesystem::path(directory) / name;
        if (metadata.existsDirectory(path))
        {
            collectFiles(metadata, path, prefix + name + "/", key_prefix_size, res);
            continue;
        }

        const auto objects = metadata.getStorageObjects(path);
        if (objects.size() > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The file {} of a new part has {} objects instead of one", path.string(), objects.size());
        if (objects.empty())
            res.files.push_back({prefix + name, metadata.readInlineDataToString(path)});
        else
            res.blobs.push_back({objects.front().remote_path.substr(key_prefix_size), objects.front().bytes_size, prefix + name});
    }
}

/// The archive begins with its index and the files that are read to open the part. They are followed by the other marks and the
/// primary index, and then by the data. Returns the ends of the first two groups.
/// A copy can have its files in any order, for example if the other table has rewritten the archive. Then it takes more requests to
/// open the part until it is merged.
/// The head of a tiny part is its whole archive, so that other replicas can also read its data without a request to object storage. The
/// archive must not be larger than `max_bytes_of_tiny_archive`.
std::pair<UInt64, UInt64> getEndsOfHead(const PackedFilesIO::Index & index, bool is_copy, UInt64 max_bytes_of_tiny_archive)
{
    struct File
    {
        std::string_view name;
        UInt64 offset;
        UInt64 size;
    };
    VectorWithMemoryTracking<File> files;
    for (const auto & [name, location] : index)
        files.push_back({name, location.offset, location.size});
    /// An empty file has the same offset as the next one.
    std::ranges::sort(files, {}, [](const auto & file) { return std::pair(file.offset, file.size); });

    auto is_marks = [](std::string_view name)
    {
        const auto dot = name.rfind('.');
        return dot != std::string_view::npos && MarkType::isMarkFileExtension(name.substr(dot));
    };

    auto it = files.begin();
    if (it == files.end() || (!is_copy && !isMetadataFile(it->name)))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The archive of a new part does not begin with its metadata files");
    /// The end of the index.
    UInt64 metadata_end = it->offset;
    for (; it != files.end() && isMetadataFile(it->name); ++it)
        metadata_end = it->offset + it->size;

    /// Those of the first column, which `loadIndexGranularity` reads when a part is opened. The other marks are read by queries.
    if (it != files.end() && is_marks(it->name))
    {
        metadata_end = it->offset + it->size;
        ++it;
    }

    UInt64 index_end = metadata_end;
    for (; it != files.end() && (it->name.starts_with("primary.") || is_marks(it->name) || it->name.ends_with(STATS_FILE_SUFFIX)); ++it)
        index_end = it->offset + it->size;

    /// Nothing follows the last file.
    const UInt64 archive_end = files.back().offset + files.back().size;
    if (archive_end <= max_bytes_of_tiny_archive && archive_end - metadata_end <= max_bytes_after_metadata_of_tiny_part)
        return {archive_end, archive_end};
    return {metadata_end, index_end};
}

PackedFilesIO::Index getArchiveIndex(const DataPartStorageOnDiskPacked & storage)
{
    PackedFilesIO::Index res;
    for (auto it = storage.iterate(); it->isValid(); it->next())
        /// A projection is a directory with an archive of its own. Some files are next to the archive.
        if (it->isFile() && !DataPartStorageOnDiskPacked::files_written_separately.contains(it->name()))
            res.emplace(it->name(), storage.getFileOffsetAndSize(it->name()));
    return res;
}

String readHead(const DataPartStorageOnDiskPacked & storage, const IDisk & disk, UInt64 metadata_end)
{
    const auto path = std::filesystem::path(storage.getRelativePath()) / DataPartStorageOnDiskPacked::DATA_FILE_NAME;
    auto in = disk.readFile(path, getReadSettings().adjustBufferSize(metadata_end), metadata_end);
    in->setReadUntilPosition(metadata_end);
    String metadata(metadata_end, '\0');
    in->readStrict(metadata.data(), metadata_end);
    return metadata;
}

/// The bytes at the beginning of the archive that are read to open the part, and the end of its index. The bytes are those that were
/// written. They are not read again, because then the hash would fit whatever has changed them on the way.
std::pair<String, UInt64> takeHead(IMergeTreeDataPart & part, const IDisk & disk, bool is_copy, UInt64 max_bytes_of_tiny_archive)
{
    auto & storage = assert_cast<DataPartStorageOnDiskPacked &>(part.getDataPartStorage());
    const auto [metadata_end, index_end] = getEndsOfHead(getArchiveIndex(storage), is_copy, max_bytes_of_tiny_archive);
    String metadata;
    if (!is_copy)
        metadata = storage.takeWrittenHead();
    /// The object storage has copied the archive, so its bytes were never here. And a mutation that deletes all rows does not write the
    /// part itself. It gets an empty one that is finished already, so nobody could say before that its beginning is needed. Only here it
    /// is read, and there is no data that could be wrong.
    if (is_copy || (metadata.empty() && part.isEmpty()))
        metadata = readHead(storage, disk, metadata_end);
    if (metadata.size() != metadata_end)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Kept {} bytes of the archive of the new part {} instead of {}",
            metadata.size(), part.name, metadata_end);
    return {std::move(metadata), index_end};
}

/// The record repeats some files, so that parts can be pruned before they are opened. They are written again instead of being
/// read, because they are in object storage by now. The checksum proves that the bytes are the same.
String getFileContents(const IMergeTreeDataPart & part, const String & name, const std::function<void(WriteBuffer &)> & write)
{
    WriteBufferFromOwnString out;
    {
        HashingWriteBuffer hashing_out(out);
        write(hashing_out);
        hashing_out.finalize();

        const auto & checksum = part.checksums.files.at(name);
        if (hashing_out.count() == checksum.file_size && hashing_out.getHash() == checksum.file_hash)
        {
            out.finalize();
            return out.str();
        }
    }

    /// The value in memory can be written in another way than the one in the file.
    String contents;
    auto in = part.getDataPartStorage().readFile(name, getReadSettings(), std::nullopt);
    readStringUntilEOF(contents, *in);
    return contents;
}

void fillPartition(const IMergeTreeDataPart & part, PartRecord & record)
{
    const auto metadata = part.getMetadataSnapshot();
    if (!metadata->hasPartitionKey())
        return;

    const auto partition_key = MergeTreePartition::adjustPartitionKey(metadata, part.storage.getContext());
    record.partition = getFileContents(part, partition_file, [&](WriteBuffer & out)
    {
        for (size_t i = 0; i < part.partition.value.size(); ++i)
            partition_key.sample_block.getByPosition(i).type->getDefaultSerialization()->serializeBinary(part.partition.value[i], out, {});
    });

    const auto index = part.getMinMaxIndex();
    size_t i = 0;
    /// Without `_block_number` and `_block_offset`. They change if the part gets another block number, and the files keep the old ones.
    for (const auto & [column, type] : MergeTreeData::getMinMaxColumns(
        *metadata, part.storage.getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY))
    {
        String name = "minmax_" + escapeForFileName(column) + ".idx";
        if (!part.checksums.has(name))
            name = "minmax_" + sipHash128String(escapeForFileName(column)) + ".idx";
        if (part.checksums.has(name) && i < index->hyperrectangle.size())
            record.minmax.push_back({name, getFileContents(part, name, [&](WriteBuffer & out)
            {
                MergeTreePartMinMaxIndex::writeRange(index->hyperrectangle[i], *type, out);
            })});
        ++i;
    }
}

/// Everything that does not depend on the objects of the part.
PartRecord describePart(const IMergeTreeDataPart & part)
{
    PartRecord record;
    record.name = part.name;
    record.rows = part.rows_count;
    record.bytes = part.getBytesOnDisk();
    record.uncompressed_bytes = part.getBytesUncompressedOnDisk();
    record.metadata_version = part.getMetadataVersion();
    if (const auto & hash = part.getTTLHashes().rows; !hash.empty())
        record.ttl_hash = hash;
    if (const auto & hash = part.getTTLHashes().columns; !hash.empty())
        record.column_ttl_hash = hash;
    record.checksum = part.checksums.getTotalChecksumHex();
    record.created = time(nullptr);
    record.storage = part.getDataPartStorage().getType() == MergeTreeDataPartStorageType::Packed ? "packed" : "full";
    fillPartition(part, record);
    return record;
}

}

PartRecord describeCopiedPart(IMergeTreeDataPart & part, const IDisk & disk)
{
    auto record = describePart(part);
    if (record.storage != "packed")
        return record;

    const auto [metadata, index_end] = takeHead(part, disk, /*is_copy=*/ true, /*max_bytes_of_tiny_archive=*/ 0);
    record.metadata_end = metadata.size();
    record.index_end = index_end;
    record.metadata_hash = sipHash128String(metadata);
    /// All that it was written with. `getProjectionParts` has only those that the table knows, and it can have lost the `ALTER` that has added
    /// one, or have dropped one since.
    const auto & storage = part.getDataPartStorage();
    for (auto it = storage.iterate(); it->isValid(); it->next())
    {
        const std::filesystem::path directory = it->name();
        if (it->isFile() || directory.extension() != ".proj")
            continue;
        const auto projection = storage.getProjection(directory);
        const auto & archive = assert_cast<const DataPartStorageOnDiskPacked &>(*projection);
        const auto projection_metadata = readHead(archive, disk, getEndsOfHead(getArchiveIndex(archive), /*is_copy=*/ true, /*max_bytes_of_tiny_archive=*/ 0).first);
        record.projections.push_back({directory.stem(), projection_metadata.size(), sipHash128String(projection_metadata)});
    }
    return record;
}

SharedMergeTreePartDirectories::SharedMergeTreePartDirectories(String table_directory_, String key_prefix_)
    : table_directory(std::filesystem::path(table_directory_) / ""), key_prefix(std::move(key_prefix_))
{
}

ObjectStorageKey SharedMergeTreePartDirectories::createKey(const std::string & path)
{
    if (path.starts_with(table_directory))
    {
        const auto end = path.find('/', table_directory.size());
        if (end != std::string::npos)
        {
            std::lock_guard lock(mutex);
            if (auto it = writers.find(path.substr(table_directory.size(), end - table_directory.size())); it != writers.end())
            {
                return ObjectStorageKey::createAsAbsolute(createKeyUnlocked(*it->second));
            }
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "SharedMergeTree cannot write the file {}, because it does not belong to a new part", path);
}

String SharedMergeTreePartDirectories::createKey(Writer & writer)
{
    std::lock_guard lock(mutex);
    return createKeyUnlocked(writer);
}

String SharedMergeTreePartDirectories::createKeyUnlocked(Writer & writer)
{
    auto key = key_prefix + writer.id.blobKey(writer.incarnation, writer.shards, writer.keys.size());
    writer.keys.push_back(key);
    return key;
}

size_t SharedMergeTreePartDirectories::getMaxInlineBytes(const std::string & path)
{
    const auto slash = path.rfind('/');
    const auto name = std::string_view(path).substr(slash == std::string::npos ? 0 : slash + 1);
    /// An empty file has no object either. Without the 1 its key would be taken before anything is written.
    return isMetadataFile(name) || name == InsertTokens::file_name ? std::numeric_limits<size_t>::max() : 1;
}

bool SharedMergeTreePartDirectories::tryAdd(const Strings & directories, const WriterPtr & writer)
{
    std::lock_guard lock(mutex);
    if (std::ranges::any_of(directories, [&](const auto & directory) { return writers.contains(directory); }))
        return false;
    writers.reserve(writers.size() + directories.size());
    size_t added = 0;
    scope_guard remove_added([&]
    {
        for (const auto & directory : directories | std::views::take(added))
            writers.erase(directory);
    });
    for (; added < directories.size(); ++added)
        writers.emplace(directories[added], writer);
    remove_added.release();
    return true;
}

void SharedMergeTreePartDirectories::remove(const Strings & directories, const WriterPtr & writer)
{
    std::lock_guard lock(mutex);
    for (const auto & directory : directories)
        if (auto it = writers.find(directory); it != writers.end() && it->second == writer)
            writers.erase(it);
}

VectorWithMemoryTracking<String> SharedMergeTreePartDirectories::getKeys(const Writer & writer) const
{
    std::lock_guard lock(mutex);
    return writer.keys;
}

std::unique_ptr<SharedMergeTreePartAttempt> SharedMergeTreePartAttempt::tryStart(
    const std::shared_ptr<SharedMergeTreePartDirectories> & part_directories, DiskObjectStoragePtr disk,
    SharedMergeTreeSession::JoinedPtr joined, char kind, const Strings & directories, std::function<void()> on_discard, LoggerPtr log)
{
    auto writer = std::make_shared<SharedMergeTreePartDirectories::Writer>();
    if (!part_directories->tryAdd(directories, writer))
        return nullptr;

    /// If the entries stayed, this server could not merge the same parts again. So the guard allocates nothing, and `writer` is copied below.
    SCOPE_FAIL({ part_directories->remove(directories, writer); });
    return std::unique_ptr<SharedMergeTreePartAttempt>(new SharedMergeTreePartAttempt(
        part_directories, std::move(disk), std::move(joined), kind, directories, std::move(on_discard), std::move(log), writer));
}

SharedMergeTreePartAttempt::SharedMergeTreePartAttempt(
    std::shared_ptr<SharedMergeTreePartDirectories> directories_, DiskObjectStoragePtr disk_,
    SharedMergeTreeSession::JoinedPtr joined_, char kind, const Strings & writing_directories_, std::function<void()> on_discard_, LoggerPtr log_,
    SharedMergeTreePartDirectories::WriterPtr writer_)
    : directories(std::move(directories_))
    , disk(std::move(disk_))
    , joined(std::move(joined_))
    , writing_directories(writing_directories_)
    , on_discard(std::move(on_discard_))
    , log(std::move(log_))
    , writer(std::move(writer_))
{
    const auto & marker = joined->table->getMarker();
    writer->id.epoch = joined->epoch.epoch;
    writer->id.kind = kind;
    writer->incarnation = marker.incarnation;
    writer->shards = marker.shards;
    writer->id.counter = joined->attempts->open(kind);
    try
    {
        id_string = writer->id.toString();
    }
    catch (...)
    {
        joined->attempts->discard(kind, writer->id.counter);
        throw;
    }
}

SharedMergeTreePartAttempt::~SharedMergeTreePartAttempt()
{
    if (state == State::Writing)
        discard();
    /// If the outcome of the commit stayed unknown, only the objects are kept.
    directories->remove(writing_directories, writer);
}

void SharedMergeTreePartAttempt::copySharedObjects(IMergeTreeDataPart & part)
{
    const auto metadata = disk->getMetadataStorage();
    const std::filesystem::path directory = part.getDataPartStorage().getRelativePath();
    Manifest files;
    collectFiles(*metadata, directory, "", directories->key_prefix.size(), files);

    struct Copy
    {
        std::string path;
        StoredObject from;
        StoredObject to;
    };
    VectorWithMemoryTracking<Copy> copies;
    const auto own_keys = directories->getKeys(*writer);
    const UnorderedSetWithMemoryTracking<std::string_view> own(own_keys.begin(), own_keys.end());
    for (const auto & blob : files.blobs)
    {
        if (own.contains(directories->key_prefix + blob.key))
            continue;
        const auto path = directory / blob.path;
        /// Known before the first request, so `discard` deletes a copy even if its reply is lost.
        copies.push_back({
            path, StoredObject(directories->key_prefix + blob.key, path, blob.size),
            StoredObject(directories->createKey(*writer), path, blob.size)});
        copied_files.insert(blob.path);
    }
    if (copies.empty())
        return;

    {
        const auto object_storage = disk->getObjectStorage();
        ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::MERGE_MUTATE);
        for (const auto & copy : copies)
            runner.enqueueAndKeepTrack([object_storage, from = copy.from, to = copy.to]
            {
                object_storage->copyObject(from, to, getReadSettings(), getWriteSettings());
            });
        runner.waitForAllToFinishAndRethrowFirstError();
    }

    auto tx = metadata->createTransaction();
    for (const auto & copy : copies)
        tx->createMetadataFile(copy.path, {copy.to});
    tx->commit(NoCommitOptions{});
}

PartRecord SharedMergeTreePartAttempt::makeRecord(
    IMergeTreeDataPart & part, const PartRecord * source, Int32 min_metadata_version, bool is_copy)
{
    auto record = describePart(part);
    record.uid = id_string;
    /// If a mutation has only calculated a TTL, the part has the version of its source, although all parts have to get the one of an `ALTER`.
    record.metadata_version = std::max({record.metadata_version, source ? source->metadata_version : 0, min_metadata_version});
    part.setMetadataVersion(record.metadata_version);
    const bool is_packed = record.storage == "packed";
    if (is_packed)
    {
        /// The archives of a part are written or copied as a whole. This server has not seen the beginning of a copied one.
        if (copied_files.contains(DataPartStorageOnDiskPacked::DATA_FILE_NAME))
        {
            if (!source || source->storage != "packed")
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The new part {} is a copy, but the record of its source is missing", part.name);
            record.metadata_end = source->metadata_end;
            record.index_end = source->index_end;
            record.metadata_hash = source->metadata_hash;
        }
        else
        {
            std::tie(small_files, record.index_end) = takeHead(part, *disk, is_copy, is_copy ? 0 : max_bytes_of_small_files);
            record.metadata_end = small_files.size();
            record.metadata_hash = sipHash128String(small_files);
        }
        for (const auto & [name, projection] : part.getProjectionParts())
        {
            if (copied_files.contains(name + ".proj/" + DataPartStorageOnDiskPacked::DATA_FILE_NAME))
            {
                if (!source)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The projection {} of the part {} is a copy, but the record of its source is missing", name, part.name);
                const auto it = std::ranges::find(source->projections, name, &PackedProjection::name);
                if (it == source->projections.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The source of the part {} has no projection {}", part.name, name);
                record.projections.push_back(*it);
                continue;
            }
            const auto [metadata, _] = takeHead(*projection, *disk, is_copy, is_copy ? 0 : max_bytes_of_small_files);
            record.projections.push_back({name, metadata.size(), sipHash128String(metadata)});
        }
    }

    Manifest manifest;
    manifest.uid = id_string;
    collectFiles(*disk->getMetadataStorage(), part.getDataPartStorage().getRelativePath(), "", directories->key_prefix.size(), manifest);
    std::ranges::sort(manifest.blobs, {}, &Blob::path);
    std::ranges::sort(manifest.files, {}, &File::path);

    UnorderedMapWithMemoryTracking<std::string_view, UInt64> sizes;
    for (const auto & blob : manifest.blobs)
        sizes.emplace(blob.key, blob.size);

    const auto keys = directories->getKeys(*writer);
    record.own_blobs = keys.size();
    for (const auto & key : keys)
    {
        const auto relative = std::string_view(key).substr(directories->key_prefix.size());
        if (auto it = sizes.find(relative); it != sizes.end())
        {
            record.own_bytes += it->second;
            continue;
        }

        /// A file was written twice, and no file has the first object any more. Whoever deletes the part goes through all
        /// numbers, so a number without an object would look like lost data.
        const auto object = disk->getObjectStorage()->tryGetObjectMetadata(key, /*with_tags=*/ false);
        if (!object)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {} of the new part {} was not written", key, part.name);
        record.own_bytes += object->size_bytes;
    }

    if (is_packed)
    {
        const auto invalidated = std::ranges::find(manifest.files, IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, &File::path);
        if (invalidated != manifest.files.end())
        {
            record.invalidated_columns = std::move(invalidated->data);
            manifest.files.erase(invalidated);
        }
        /// A copy also has it in the directory of each projection, where nobody reads it.
        for (const auto & [name, _] : part.getProjectionParts())
            std::erase_if(manifest.files, [&](const auto & file)
            {
                return file.path == fmt::format("{}.proj/{}", name, IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME);
            });
        if (!manifest.files.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The file {} of the new packed part {} has no object", manifest.files.front().path, part.name);
        /// If Keeper is lost before the state of the table contains the insert, the keys alone do not tell which object is which
        /// file, or whether one is missing. The record does not name the manifest, because it has all of this itself.
        if (writer->id.kind == 'i' && joined->table->hasRecovery() && record.own_blobs > 1)
            writeManifest(manifest, record);
        record.blobs = std::move(manifest.blobs);
        record.checkOwnKeys(writer->incarnation, writer->shards);
    }
    else
        small_files = writeManifest(manifest, record);
    return record;
}

void SharedMergeTreePartAttempt::checkPart(IMergeTreeDataPart & part) const
{
    [[maybe_unused]] auto lose_stream = [&]
    {
        auto it = std::ranges::find_if(part.checksums.files, [](const auto & file) { return file.first.ends_with(".bin"); });
        part.checksums.files.erase(it);
    };
    fiu_do_on(FailPoints::smt_new_part_loses_stream, { lose_stream(); });

    /// Every column has its streams in the checksums, and every file of the checksums exists and has its size.
    part.checkConsistency(/*require_part_metadata=*/ true);

    fiu_do_on(FailPoints::smt_new_part_differs_from_files, { lose_stream(); });

    /// This was about the part in memory. Others see only the files.
    UnorderedMapWithMemoryTracking<String, String> files;
    if (part.getDataPartStorage().getType() == MergeTreeDataPartStorageType::Packed)
    {
        /// The archive of the source was copied, and nothing was written.
        if (copied_files.contains(DataPartStorageOnDiskPacked::DATA_FILE_NAME))
            return;
        for (const auto & [name, location] : getArchiveIndex(assert_cast<const DataPartStorageOnDiskPacked &>(part.getDataPartStorage())))
            if (location.offset + location.size <= small_files.size())
                files.emplace(name, small_files.substr(location.offset, location.size));
    }
    else
    {
        for (auto & file : parseRecord<Manifest>(small_files).files)
            files.emplace(std::move(file.path), std::move(file.data));
    }

    fiu_do_on(FailPoints::smt_new_part_has_other_size_in_files,
    {
        auto checksums = part.checksums;
        ++checksums.files.begin()->second.file_size;
        files["checksums.txt"] = checksums.getSerializedString();
    });
    fiu_do_on(FailPoints::smt_new_part_loses_columns_substreams, { files.erase(IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME); });

    auto check = [&](const String & name, bool is_same)
    {
        if (!is_same)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "The file {} of the new part {} ({}) does not describe the part that was written",
                name, part.name, id_string);
    };
    check("columns.txt", files["columns.txt"] == part.getColumns().toString());
    /// With the sizes: a reader compares them with the files. The total checksum does not contain them.
    check("checksums.txt", files["checksums.txt"] == part.checksums.getSerializedString());

    const auto & substreams = part.getColumnsSubstreams();
    const auto it = files.find(IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME);
    /// Then no server can open the part without the file.
    const bool needs_substreams = !substreams.empty()
        || (part.getType() == MergeTreeDataPartType::Compact && part.index_granularity_info.mark_type.with_substreams);
    check(IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME, it == files.end() ? !needs_substreams : it->second == substreams.toString());
}

PartRecord SharedMergeTreePartAttempt::makeClone(const PartRecord & source) const
{
    PartRecord record = source;
    record.uid = id_string;
    record.created = time(nullptr);
    if (source.own_blobs)
        record.deps.push_back({source.uid, writer->incarnation, source.own_blobs, source.own_bytes});
    record.own_blobs = 0;
    record.own_bytes = 0;
    return record;
}

PartRecord SharedMergeTreePartAttempt::makeAttached(const PartRecord & source, const String & name, Manifest manifest)
{
    auto record = makeClone(source);
    record.name = name;
    record.unconfirmed.reset();

    WriteBufferFromOwnString invalidated;
    IMergeTreeDataPart::writeInvalidatedSystemColumns(invalidated, IMergeTreeDataPart::getSystemColumnsToInvalidate(
        MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)));
    if (!record.manifest)
    {
        record.invalidated_columns = invalidated.str();
        return record;
    }

    manifest.uid = id_string;
    std::erase_if(manifest.files, [](const auto & file) { return file.path == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME; });
    manifest.files.push_back({IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME, invalidated.str()});
    std::ranges::sort(manifest.files, {}, &File::path);
    record.removeUnusedOwners(manifest);
    writeManifest(manifest, record);
    return record;
}

String SharedMergeTreePartAttempt::writeManifest(const Manifest & manifest, PartRecord & record)
{
    auto contents = serializeRecord(manifest);

    /// The last object of the part.
    const auto key = directories->createKey(*writer);
    ++record.own_blobs;
    record.own_bytes += contents.size();
    if (record.storage != "packed")
    {
        record.manifest = {key.substr(directories->key_prefix.size()), contents.size()};
        record.metadata_hash = sipHash128String(contents);
        record.checkManifest(manifest);
    }
    record.checkOwnKeys(writer->incarnation, writer->shards, &manifest);

    auto out = disk->getObjectStorage()->writeObject(
        StoredObject(key, "", contents.size()), WriteMode::Rewrite, /*attributes=*/ {}, contents.size(), getWriteSettings());
    out->write(contents.data(), contents.size());
    fiu_do_on(FailPoints::smt_write_manifest_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while the manifest {} is written", key);
    });
    out->finalize();
    return contents;
}

void SharedMergeTreePartAttempt::keepSmallFiles(IMergeTreeDataPart & part, UInt64 max_bytes)
{
    max_bytes_of_small_files = std::min(max_bytes, max_bytes_of_small_files_in_entry);

    /// The limit is the same for the part and its projections, and it depends on nothing else. `makeRecord` has to find the same ends later,
    /// when the table can have been altered.
    auto keep_head = [max_bytes_of_archive = max_bytes_of_small_files](IMergeTreeDataPart & new_part)
    {
        if (auto * storage = dynamic_cast<DataPartStorageOnDiskPacked *>(&new_part.getDataPartStorage()))
            storage->keepWrittenHead([max_bytes_of_archive](const PackedFilesIO::Index & index)
            {
                return getEndsOfHead(index, /*is_copy=*/ false, max_bytes_of_archive).first;
            });
    };
    keep_head(part);
    /// An insert has written them by now, but not their archives. A merge creates them later, from the storage of the part.
    for (const auto & [_, projection] : part.getProjectionParts())
        keep_head(*projection);
}

std::optional<String> SharedMergeTreePartAttempt::takeSmallFiles()
{
    auto res = std::exchange(small_files, {});
    if (res.empty() || res.size() > max_bytes_of_small_files)
        return {};
    return res;
}

void SharedMergeTreePartAttempt::setSent()
{
    if (state != State::Writing && state != State::Sent)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The part {} is not used any more", id_string);
    state = State::Sent;
}

void SharedMergeTreePartAttempt::setCommitted()
{
    state = State::Committed;
    if (adds_nothing)
    {
        try
        {
            deleteObjects();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot delete the objects of an empty merged part");
        }
    }
    directories->remove(writing_directories, writer);
    joined->attempts->commit(writer->id.kind, writer->id.counter);
}

void SharedMergeTreePartAttempt::deleteObjects()
{
    StoredObjects objects;
    for (const auto & key : directories->getKeys(*writer))
        objects.emplace_back(key);
    if (objects.empty())
        return;
    if (const auto removed = removeObjects(disk->getObjectStorage(), objects); removed.size() != objects.size())
        LOG_WARNING(log, "Deleted only {} of {} objects of the part {}, which does not belong to the table",
            removed.size(), objects.size(), id_string);
}

void SharedMergeTreePartAttempt::discard() noexcept
{
    /// The objects belong to a live part. Whoever calls this has a bug, but no data may be lost by it.
    chassert(state != State::Committed);
    if (state == State::Committed)
    {
        LOG_ERROR(log, "The part {} is committed, so it cannot be discarded", id_string);
        return;
    }
    /// Before the first delete, so that the part can never be sent after it.
    state = State::Discarded;
    try
    {
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        directories->remove(writing_directories, writer);
        joined->attempts->discard(writer->id.kind, writer->id.counter);
        on_discard();
        /// No entry ever names a part without rows.
        if (is_reply_lost && !adds_nothing)
            LOG_INFO(log, "The reply to a commit of the part {} was lost together with the session, so its objects stay for a sweep", id_string);
        else
            deleteObjects();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot delete the objects of a discarded part");
    }
}

}
