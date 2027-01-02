#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>

#include <Core/Defines.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>

#include <base/EnumReflection.h>

#include <future>
#include <mutex>

#include "config.h"

#if USE_AZURE_BLOB_STORAGE
#    include <azure/core/exception.hpp>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_UNLINK;
    extern const int CORRUPTED_DATA;
    extern const int FILE_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int S3_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// The largest objects are bases with the names of all parts.
constexpr size_t max_object_size = 1024 * 1024 * 1024;

/// The object storages that have refused a write because of its condition.
class ProvenStorages
{
public:
    bool contains(const String & place) const
    {
        std::lock_guard lock(mutex);
        return places.contains(place);
    }

    void add(const String & place)
    {
        std::lock_guard lock(mutex);
        places.insert(place);
    }

private:
    mutable std::mutex mutex;
    SetWithMemoryTracking<String> places TSA_GUARDED_BY(mutex);
};

String makeScratchName()
{
    return "scratch-" + getHexUIntLowercase(UUIDHelpers::generateV4().toUnderType());
}

/// Whether the storage has refused the write because the object exists. Any other error proves nothing.
bool isRefusedByCondition(std::exception_ptr error)
{
    try
    {
        std::rethrow_exception(error);
    }
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::FILE_ALREADY_EXISTS
            || (e.code() == ErrorCodes::S3_ERROR && e.message().contains("PreconditionFailed"));
    }
#if USE_AZURE_BLOB_STORAGE
    catch (const Azure::Core::RequestFailedException & e)
    {
        return e.StatusCode == Azure::Core::Http::HttpStatusCode::PreconditionFailed || e.ErrorCode == "BlobAlreadyExists";
    }
#endif
    catch (...) // Ok: the caller throws it again
    {
        return false;
    }
}

}

SharedMergeTreeRecoveryObjects::SharedMergeTreeRecoveryObjects(
    ObjectStoragePtr storage_, String directory_, const ReadSettings & read_settings_, const WriteSettings & write_settings_)
    : storage(std::move(storage_))
    , directory(std::move(directory_))
    , read_settings(read_settings_)
    , write_settings(write_settings_)
    , log(getLogger("SharedMergeTreeRecoveryObjects"))
{
    chassert(directory.ends_with('/'));
}

void SharedMergeTreeRecoveryObjects::throwWithObject(Exception & e, const String & name) const
{
    e.addMessage("while reading the object {}{}", directory, name);
    if (e.code() != ErrorCodes::CORRUPTED_DATA)
        throw; /// NOLINT(cert-err60-cpp)
    e.addMessage("If the bucket keeps versions, bring back the last good one of this object. Otherwise change and delete nothing, "
        "and see \"An object of the recovery is damaged\" in `RUNBOOK.md`");
    throw DamagedRecoveryObjectException(e, name);
}

void SharedMergeTreeRecoveryObjects::writeIfAbsent(const String & name, const String & content) const
{
    auto settings = write_settings;
    settings.object_storage_write_if_none_match = "*";
    settings.object_storage_write_if_none_match_best_effort = false;
    settings.object_storage_write_in_one_request = true;
    settings.enable_filesystem_cache_on_write_operations = false;

    auto out = storage->writeObject(StoredObject(directory + name), WriteMode::Rewrite, /*attributes=*/ {}, DBMS_DEFAULT_BUFFER_SIZE, settings);
    writeString(content, *out);
    out->finalize();
}

void SharedMergeTreeRecoveryObjects::writeContent(const String & name, const String & content) const
{
    auto settings = write_settings;
    settings.enable_filesystem_cache_on_write_operations = false;

    auto out = storage->writeObject(StoredObject(directory + name), WriteMode::Rewrite, /*attributes=*/ {}, DBMS_DEFAULT_BUFFER_SIZE, settings);
    writeString(content, *out);
    out->finalize();
}

VectorWithMemoryTracking<SharedMergeTreeRecoveryObjects::ListedObject> SharedMergeTreeRecoveryObjects::listWithTimes(
    const String & name_prefix, const std::optional<String> & start_after) const
{
    /// Behind all caches, because a cache lists nothing.
    auto object_storage = storage;
    while (auto underlying = object_storage->getUnderlying())
        object_storage = std::move(underlying);
    /// Others can list only a whole directory, for example a local disk. Then the names are compared below.
    const bool can_list_range = object_storage->supportsStartAfterListing();
    std::optional<String> start_key;
    if (start_after && can_list_range)
        start_key = directory + *start_after;
    const auto prefix = can_list_range ? directory + name_prefix : directory;

    VectorWithMemoryTracking<ListedObject> objects;
    for (auto it = object_storage->iterate(prefix, /*max_keys=*/ 0, /*with_tags=*/ false, start_key); it->isValid(); it->next())
    {
        const auto object = it->current();
        if (!object->relative_path.starts_with(directory))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The listing of {} contains {}", directory, object->relative_path);
        auto name = object->relative_path.substr(directory.size());
        if (!name.starts_with(name_prefix) || (start_after && name <= *start_after))
            continue;
        const bool has_time = object->metadata && object->metadata->is_last_modified_known;
        objects.emplace_back(std::move(name), has_time ? object->metadata->last_modified.epochTime() : 0);
    }
    return objects;
}

/// The jobs have copies of everything that they use, so nobody has to wait for them. But no request shall go on after its statement.
class SharedMergeTreeRecoveryObjects::ReadAhead
{
public:
    using Content = std::optional<String>;
    using Names = VectorWithMemoryTracking<String>;

    ReadAhead(const SharedMergeTreeRecoveryObjects & objects, const VectorWithMemoryTracking<ExpectedRead> & reads)
    {
        auto & pool = getIOThreadPool().get();
        for (const auto & read : reads)
            contents.emplace(read.name, scheduleFromThreadPoolUnsafe<Content>(
                [objects, read] { return objects.requestContent(read.name, read.is_expected); }, pool, ThreadName::REMOTE_FS_READ_THREAD_POOL));
        names = scheduleFromThreadPoolUnsafe<Names>([objects] { return objects.requestList(); }, pool, ThreadName::REMOTE_FS_READ_THREAD_POOL);
    }

    ~ReadAhead()
    {
        for (const auto & [_, content] : contents)
            content.wait();
        if (names.valid())
            names.wait();
    }

    /// Nothing that can be waited for if it was not requested, or was taken already.
    std::future<Content> takeContent(const String & name)
    {
        std::lock_guard lock(mutex);
        const auto it = contents.find(name);
        if (it == contents.end())
            return {};
        auto content = std::move(it->second);
        contents.erase(it);
        return content;
    }

    std::future<Names> takeNames()
    {
        std::lock_guard lock(mutex);
        return std::exchange(names, {});
    }

private:
    std::mutex mutex;
    MapWithMemoryTracking<String, std::future<Content>> contents TSA_GUARDED_BY(mutex);
    std::future<Names> names TSA_GUARDED_BY(mutex);
};

SharedMergeTreeRecoveryObjects SharedMergeTreeRecoveryObjects::readAhead(const VectorWithMemoryTracking<ExpectedRead> & reads) const
{
    chassert(!read_ahead);
    auto result = *this;
    result.read_ahead = std::make_shared<ReadAhead>(*this, reads);
    return result;
}

VectorWithMemoryTracking<String> SharedMergeTreeRecoveryObjects::list() const
{
    if (read_ahead)
        if (auto names = read_ahead->takeNames(); names.valid())
            return names.get();
    return requestList();
}

VectorWithMemoryTracking<String> SharedMergeTreeRecoveryObjects::requestList() const
{
    VectorWithMemoryTracking<String> names;
    for (auto & object : listWithTimes())
        names.emplace_back(std::move(object.name));
    return names;
}

VectorWithMemoryTracking<SharedMergeTreeRecoveryObjects::ListedObject> SharedMergeTreeRecoveryObjects::listWithTimes() const
{
    RelativePathsWithMetadata children;
    storage->listObjects(directory, children, /*max_keys=*/ 0);

    VectorWithMemoryTracking<ListedObject> objects;
    objects.reserve(children.size());
    for (const auto & child : children)
    {
        if (!child->relative_path.starts_with(directory))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The listing of {} contains {}", directory, child->relative_path);
        objects.emplace_back(child->relative_path.substr(directory.size()), child->metadata ? child->metadata->last_modified.epochTime() : 0);
    }
    return objects;
}

bool SharedMergeTreeRecoveryObjects::remove(const VectorWithMemoryTracking<String> & names) const
{
    if (!SharedMergeTree::isObjectDeletionEnabled())
        return false;
    StoredObjects objects;
    for (const auto & name : names)
        objects.emplace_back(directory + name);
    const auto removed = SharedMergeTree::removeObjects(storage, objects);
    if (removed.size() != objects.size())
        throw Exception(ErrorCodes::CANNOT_UNLINK, "The object storage has deleted only {} of {} objects in {}. The first one of them is {}",
            removed.size(), objects.size(), directory, names.front());
    return true;
}

std::optional<String> SharedMergeTreeRecoveryObjects::tryReadContent(const String & name, bool is_expected) const
{
    if (read_ahead)
        if (auto content = read_ahead->takeContent(name); content.valid())
            return content.get();
    return requestContent(name, is_expected);
}

std::optional<String> SharedMergeTreeRecoveryObjects::requestContent(const String & name, bool is_expected) const
{
    auto settings = read_settings;
    settings.enable_filesystem_cache = false;

    const String path = directory + name;
    std::optional<ObjectMetadata> metadata;
    if (!is_expected)
    {
        metadata = storage->tryGetObjectMetadata(path, /*with_tags=*/ false);
        if (!metadata)
            return {};
    }

    SmallObjectDataWithMetadata object;
    try
    {
        object = storage->readSmallObjectAndGetObjectMetadata(StoredObject(path), settings, max_object_size);
    }
    catch (...)
    {
        /// It can be missing. But it can also have been written since this request, for example by another server that creates the same table,
        /// and then the error says nothing about the object that is there now.
        if (is_expected)
            return requestContent(name, /*is_expected=*/ false);
        /// States and deltas are deleted when a newer state has replaced them, also between these two requests.
        if (!storage->tryGetObjectMetadata(path, /*with_tags=*/ false))
            return {};
        throw;
    }

    /// A state without its last lines looks like the state of a smaller table, so a connection that ends early must not go unnoticed.
    /// The size can also differ because the object was deleted and written again between the requests, or because the reply has only the
    /// size of the rest, after the connection was lost and the object storage was asked for it.
    const auto expected_size = metadata ? metadata->size_bytes : object.metadata.size_bytes;
    if (object.data.size() != expected_size)
    {
        metadata = storage->tryGetObjectMetadata(path, /*with_tags=*/ false);
        if (!metadata)
            return {};
        if (object.data.size() != metadata->size_bytes)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Read {} bytes of {}, which has {}", object.data.size(), path, metadata->size_bytes);
    }
    return std::move(object.data);
}

String SharedMergeTreeRecoveryObjects::writeContentOnce(const String & name, const String & content) const
{
    std::exception_ptr error;
    try
    {
        writeIfAbsent(name, content);
        return content;
    }
    catch (...)
    {
        error = std::current_exception();
        tryLogCurrentException(log, fmt::format("Cannot write {}{}. Will read what it contains", directory, name), LogsLevel::debug);
    }

    /// Either it was refused because the object exists, or the reply is lost. In both cases the object says what was decided.
    if (auto decided = tryReadContent(name, /*is_expected=*/ isRefusedByCondition(error)))
        return *decided;
    std::rethrow_exception(error);
}

void SharedMergeTreeRecoveryObjects::tryRemoveScratch(const String & name) const
{
    try
    {
        SharedMergeTree::removeObjects(storage, {StoredObject(directory + name)});
    }
    catch (...)
    {
        /// Deleting can be forbidden, for example while an operator looks for lost data. The object does no harm.
        tryLogCurrentException(log, fmt::format("Cannot delete {}{}", directory, name));
    }
}

time_t SharedMergeTreeRecoveryObjects::getStorageTime() const
{
    const auto name = makeScratchName();
    writeIfAbsent(name, "time");
    const auto metadata = storage->tryGetObjectMetadata(directory + name, /*with_tags=*/ false);
    tryRemoveScratch(name);
    if (!metadata)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The object {}{} was written, but it is not there", directory, name);
    return metadata->last_modified.epochTime();
}

void SharedMergeTreeRecoveryObjects::checkConditionalWrites() const
{
    const auto name = makeScratchName();
    const String first = "first";
    writeIfAbsent(name, first);

    std::exception_ptr error;
    try
    {
        writeIfAbsent(name, "second");
    }
    catch (...)
    {
        error = std::current_exception();
        if (!isRefusedByCondition(error))
            throw;
    }
    const auto content = tryReadContent(name, /*is_expected=*/ true);
    tryRemoveScratch(name);

    if (!error || content != first)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The object storage {} does not refuse to write an object that exists already, although the request has this condition. "
            "Recovery of SharedMergeTree tables is not possible with it", storage->getDescription());
}

void SharedMergeTreeRecoveryObjects::checkConditionalWritesOnce() const
{
    static ProvenStorages proven;

    const auto place = fmt::format("{} {} {}", storage->getType(), storage->getDescription(), storage->getObjectsNamespace());
    if (proven.contains(place))
        return;
    checkConditionalWrites();
    proven.add(place);
}

}
