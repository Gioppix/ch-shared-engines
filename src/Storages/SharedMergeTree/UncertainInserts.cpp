#include <Storages/SharedMergeTree/UncertainInserts.h>

#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/RecoveryState.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/threadPoolCallbackRunner.h>

#include <algorithm>
#include <tuple>


namespace DB::ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{

namespace
{

constexpr std::string_view beginning_of_record = "format version: ";

String readBeginning(const IObjectStorage & storage, const StoredObject & object, size_t size)
{
    String result(std::min<size_t>(size, object.bytes_size), 0);
    auto settings = getReadSettings();
    settings.enable_filesystem_cache = false;
    auto in = storage.readObject(object, settings.adjustBufferSize(result.size()));
    in->setReadUntilPosition(result.size());
    in->readStrict(result.data(), result.size());
    return result;
}

/// Why the only object of an insert is not the whole part. Empty if it is.
String findProblemOfArchive(const IObjectStorage & storage, const StoredObject & object)
{
    UInt8 version = 0;
    UInt64 num_files = 0;
    constexpr size_t min_size_of_file_in_index = 1 + 2 * sizeof(UInt64);
    if (object.bytes_size >= sizeof(version) + sizeof(num_files))
    {
        const auto beginning = readBeginning(storage, object, sizeof(version) + sizeof(num_files));
        ReadBufferFromString in(beginning);
        readIntBinary(version, in);
        readIntBinary(num_files, in);
    }
    /// The first object of an insert can be any file. Read as an index, it would ask for any amount of memory.
    if (num_files == 0 || version > PackedFilesIO::MAX_VERSION || num_files > object.bytes_size / min_size_of_file_in_index)
        return "its only object is not a packed part";

    PackedFilesIO::Index index;
    try
    {
        auto settings = getReadSettings();
        settings.enable_filesystem_cache = false;
        index = PackedFilesReader::readIndex(*storage.readObject(object, settings));
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CORRUPTED_DATA && e.code() != ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF && e.code() != ErrorCodes::CANNOT_READ_ALL_DATA)
            throw;
        return fmt::format("its only object has no complete index: {}", e.message());
    }

    UInt64 end = 0;
    for (const auto & [_, location] : index)
        end = std::max(end, location.offset + location.size);
    if (end != object.bytes_size)
        return fmt::format("its only object has {} bytes instead of {}", object.bytes_size, end);
    /// Projections are written first, and each one is a packed part, too. Only the part itself has this file.
    if (!index.contains(InsertTokens::file_name))
        return "its only object is a projection";
    return {};
}

}

String DataLocation::getPath(const String & uid, UInt64 number) const
{
    return key_prefix + AttemptID::parse(uid).blobKey(incarnation, shards, number);
}

VectorWithMemoryTracking<UncertainInsert> findUncertainInserts(
    const DataLocation & lost, const TableState & state, const std::function<void()> & check_cancelled)
{
    UnorderedMapWithMemoryTracking<std::string_view, const TableState::EpochState *> epochs;
    for (const auto & epoch : state.epochs)
        epochs.emplace(epoch.epoch, &epoch);
    const UnorderedSetWithMemoryTracking<std::string_view> committed(state.committed.begin(), state.committed.end());

    auto find_in_shard = [&](UInt64 shard, MapWithMemoryTracking<String, UncertainInsert> & result)
    {
        /// Usually all objects of a part come one after the other.
        String last_uid;
        bool is_uncertain = false;
        for (auto it = lost.storage->iterate(
                 fmt::format("{}{:02x}/{}/", lost.key_prefix, shard, lost.incarnation), /*max_keys=*/ 0, /*with_tags=*/ false, /*start_after=*/ {});
             it->isValid(); it->next())
        {
            check_cancelled();
            const auto object = it->current();
            const auto key = std::string_view(object->relative_path).substr(lost.key_prefix.size());
            const auto id = AttemptID::tryParseBlobKey(key, lost.incarnation, lost.shards);
            if (!id || id->kind != 'i')
                continue;
            const auto uid = id->toString();
            const auto epoch = epochs.find(id->epoch);
            if (uid != last_uid)
            {
                last_uid = uid;
                /// Of an epoch that the state does not know, every insert is newer.
                is_uncertain = (epoch == epochs.end() || id->counter >= epoch->second->mark) && !committed.contains(uid);
            }
            if (!is_uncertain)
                continue;

            auto & insert = result[uid];
            insert.uid = uid;
            insert.is_epoch_closed = epoch != epochs.end() && epoch->second->state == "closed";
            insert.written = std::max(insert.written, object->metadata->last_modified.epochTime());
            insert.sizes.emplace(parse<UInt64>(key.substr(key.rfind('/') + 1)), object->metadata->size_bytes);
        }
    };

    VectorWithMemoryTracking<MapWithMemoryTracking<String, UncertainInsert>> found(lost.shards);
    ThreadPoolCallbackRunnerLocal<void> runner(getIOThreadPool().get(), ThreadName::REMOTE_FS_READ_THREAD_POOL);
    for (UInt64 shard = 0; shard < lost.shards; ++shard)
    {
        runner.enqueueAndKeepTrack([&, shard] { find_in_shard(shard, found[shard]); });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    VectorWithMemoryTracking<UncertainInsert> result;
    for (auto & inserts : found)
        for (auto & [_, insert] : inserts)
            result.push_back(std::move(insert));
    /// Many inserts can have the same time, because it has no fractions of a second.
    std::ranges::sort(result, {}, [](const auto & insert)
    {
        const auto id = AttemptID::parse(insert.uid);
        return std::tuple(insert.written, id.epoch, id.counter);
    });
    return result;
}

VectorWithMemoryTracking<String> readInsertTokens(const IObjectStorage & storage, const String & key_prefix, const PartRecord & record)
{
    if (record.manifest)
    {
        const StoredObject object(key_prefix + record.manifest->key, "", record.manifest->size);
        for (const auto & file : parseRecord<Manifest>(readBeginning(storage, object, object.bytes_size)).files)
            if (file.path == InsertTokens::file_name)
                return parseRecord<InsertTokens>(file.data).tokens;
    }
    for (const auto & blob : record.blobs)
    {
        if (blob.path != DataPartStorageOnDiskPacked::DATA_FILE_NAME)
            continue;
        auto settings = getReadSettings();
        settings.enable_filesystem_cache = false;
        auto in = storage.readObject(StoredObject(key_prefix + blob.key, "", blob.size), settings);
        const auto index = PackedFilesReader::readIndex(*in);
        if (const auto it = index.find(InsertTokens::file_name); it != index.end())
        {
            in->seek(it->second.offset, SEEK_SET);
            String text(it->second.size, 0);
            in->readStrict(text.data(), text.size());
            return parseRecord<InsertTokens>(text).tokens;
        }
    }
    throw Exception(ErrorCodes::CORRUPTED_DATA, "The part {} of an insert has no file with its deduplication tokens", record.uid);
}

std::optional<Manifest> readUncertainInsert(
    const DataLocation & lost, const UncertainInsert & insert, const LoggerPtr & log, std::atomic<size_t> & damaged)
{
    /// Every insert waits for its last object, so nobody has got an answer to one that has not finished.
    auto leave_out_unfinished = [&](const String & reason) -> std::optional<Manifest>
    {
        LOG_INFO(log, "Leaving out the insert {}, which has not finished: {}", insert.uid, reason);
        return {};
    };
    auto leave_out_damaged = [&](const String & reason) -> std::optional<Manifest>
    {
        LOG_WARNING(log, "Leaving out the insert {}, although it has finished: {}", insert.uid, reason);
        ++damaged;
        return {};
    };

    const auto last = insert.sizes.rbegin()->first;
    const StoredObject last_object(lost.getPath(insert.uid, last), "", insert.sizes.at(last));
    Manifest manifest;
    if (last == 0)
    {
        if (const auto problem = findProblemOfArchive(*lost.storage, last_object); !problem.empty())
            return leave_out_unfinished(problem);
        manifest.blobs.push_back(
            {last_object.remote_path.substr(lost.key_prefix.size()), last_object.bytes_size, DataPartStorageOnDiskPacked::DATA_FILE_NAME});
    }
    else
    {
        if (readBeginning(*lost.storage, last_object, beginning_of_record.size()) != beginning_of_record)
            return leave_out_unfinished(fmt::format("its {} objects have no manifest", insert.sizes.size()));

        const auto text = readBeginning(*lost.storage, last_object, last_object.bytes_size);
        try
        {
            manifest = parseRecord<Manifest>(text);
        }
        catch (const Exception & e)
        {
            if (!isDamagedRecord(e))
                throw;
            return leave_out_damaged(fmt::format("its manifest {} is damaged: {}", last_object.remote_path, e.message()));
        }
    }

    UnorderedMapWithMemoryTracking<String, UInt64> sizes;
    for (UInt64 number = 0; number <= last; ++number)
    {
        const auto path = lost.getPath(insert.uid, number);
        const auto size = insert.sizes.find(number);
        if (size == insert.sizes.end())
            return leave_out_damaged(fmt::format("the object {} is missing, so either it was lost or somebody was deleting the insert", path));
        sizes.emplace(path.substr(lost.key_prefix.size()), size->second);
    }
    for (const auto & blob : manifest.blobs)
        if (const auto it = sizes.find(blob.key); it == sizes.end() || blob.size != it->second)
            return leave_out_damaged(fmt::format("the object {} is not the one with {} bytes that the manifest names",
                lost.key_prefix + blob.key, blob.size));
    return manifest;
}

CopiedInsert copyUncertainInsert(
    const DataLocation & lost, const UncertainInsert & insert, Manifest && manifest, const DataLocation & recovered, const String & uid)
{
    CopiedInsert result;
    result.manifest = std::move(manifest);
    const auto last = insert.sizes.rbegin()->first;
    for (const auto & [number, size] : insert.sizes)
    {
        /// The manifest names the objects, so the copy needs another one.
        if (last != 0 && number == last)
            continue;
        /// Also an object that is no file any more, because a file was written twice: the numbers of a part have no gap.
        const auto from = lost.getPath(insert.uid, number);
        const auto to = recovered.getPath(uid, number);
        recovered.storage->copyObject(StoredObject(from, "", size), StoredObject(to, "", size), getReadSettings(), getWriteSettings());
        for (auto & blob : result.manifest.blobs)
            if (lost.key_prefix + blob.key == from)
                blob.key = to.substr(recovered.key_prefix.size());
        ++result.own_blobs;
        result.own_bytes += size;
    }

    if (last != 0)
    {
        result.manifest.uid = uid;
        result.manifest_text = serializeRecord(result.manifest);
        const auto size = result.manifest_text.size();
        auto out = recovered.storage->writeObject(
            StoredObject(recovered.getPath(uid, last), "", size), WriteMode::Rewrite, /*attributes=*/ {}, size, getWriteSettings());
        writeString(result.manifest_text, *out);
        out->finalize();
        ++result.own_blobs;
        result.own_bytes += size;
    }
    return result;
}

bool isBeingDeleted(const DataLocation & lost, const UncertainInsert & insert)
{
    return std::ranges::any_of(insert.sizes, [&](const auto & object)
    {
        return !lost.storage->tryGetObjectMetadata(lost.getPath(insert.uid, object.first), /*with_tags=*/ false);
    });
}

}
