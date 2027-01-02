#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <Storages/SharedMergeTree/Records.h>
#include <Common/Exception.h>
#include <Common/Logger_fwd.h>

#include <ctime>
#include <memory>
#include <optional>


namespace DB
{

/// An object is there, but its content is not what anybody has written. Not for the content of another version, or an error of the object storage.
class DamagedRecoveryObjectException : public Exception
{
public:
    DamagedRecoveryObjectException(const Exception & reason, const String & object_name_) : Exception(reason), object_name(object_name_) { }

    const String & getObjectName() const { return object_name; }

private:
    DamagedRecoveryObjectException * clone() const override { return new DamagedRecoveryObjectException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(cert-err60-cpp)

    String object_name;
};

/// The objects of one incarnation below `recovery/<incarnation>/`, or of one root below `recovery_cross/<root id>/`, that are written once.
///
/// Every question that two sides could answer differently is decided by one such object. Whoever writes it first has decided, and nobody
/// takes that back. So the answer is always what the object contains, never whether the own request has succeeded: its reply can be
/// lost, or another process has written the same.
class SharedMergeTreeRecoveryObjects
{
public:
    /// `directory` is a complete key prefix that ends with a slash.
    SharedMergeTreeRecoveryObjects(ObjectStoragePtr storage_, String directory_, const ReadSettings & read_settings_, const WriteSettings & write_settings_);

    /// Returns what the object contains from now on: the own record, or the one of whoever was faster. After an exception nothing is
    /// known, also not that the object will never appear. The same call can be repeated.
    template <typename T>
    T writeOnce(const String & name, const T & record) const
    {
        return parse<T>(name, writeContentOnce(name, SharedMergeTree::serializeRecord(record)));
    }

    /// For an object that decides nothing by itself, because nobody else can have its name.
    template <typename T>
    void write(const String & name, const T & record) const
    {
        writeContent(name, SharedMergeTree::serializeRecord(record));
    }

    /// Only its time matters. The only object that is written again and again.
    void touch(const String & name) const { writeContent(name, {}); }

    /// `is_expected` only saves a request, and the result is the same: an object that is there then needs one instead of two, and one that is
    /// missing two instead of one.
    template <typename T>
    std::optional<T> tryRead(const String & name, bool is_expected = false) const
    {
        const auto content = tryReadContent(name, is_expected);
        return content ? std::make_optional(parse<T>(name, *content)) : std::nullopt;
    }

    /// The names of all objects, in no particular order. More than one request can be needed, and what changes meanwhile can be missing.
    VectorWithMemoryTracking<String> list() const;

    struct ExpectedRead
    {
        String name;
        /// As in `tryRead`.
        bool is_expected = false;
    };
    /// Sends the requests for these objects and for the list of names at once, in other threads. The first `tryRead` or `list` of the returned copy
    /// takes what was read here, also if that is an exception, and each later one sends a request as usual.
    SharedMergeTreeRecoveryObjects readAhead(const VectorWithMemoryTracking<ExpectedRead> & reads) const;

    struct ListedObject
    {
        String name;
        /// By the clock of the object storage.
        time_t last_modified = 0;
    };
    VectorWithMemoryTracking<ListedObject> listWithTimes() const;
    /// Only the names with this prefix, and only the ones after `start_after` if the object storage can begin there.
    VectorWithMemoryTracking<ListedObject> listWithTimes(const String & name_prefix, const std::optional<String> & start_after) const;

    /// For objects that decide nothing any more. Throws if one of them can still be there. While the deletion of objects is switched off,
    /// nothing happens, and it returns false.
    bool remove(const VectorWithMemoryTracking<String> & names) const;

    /// Some services that are compatible with S3 ignore the condition of a write, and then two sides could both have decided. Throws if
    /// this one does. It cannot find a service that checks the condition, but not atomically with the write. Has to be called before the
    /// first object is written that decides something. The object `scratch-<id>` can stay behind.
    void checkConditionalWrites() const;
    /// The same, but not again if the same bucket of the same service has passed since the server was started.
    void checkConditionalWritesOnce() const;

    /// The clock that `last_modified` is from. Nobody knows how far the own one is from it. Writes an object `scratch-<id>`, too.
    time_t getStorageTime() const;

private:
    template <typename T>
    T parse(const String & name, const String & content) const
    {
        try
        {
            return SharedMergeTree::parseRecord<T>(content);
        }
        catch (Exception & e)
        {
            throwWithObject(e, name);
        }
    }

    /// Says which object it was, and what to do if it is damaged.
    [[noreturn]] void throwWithObject(Exception & e, const String & name) const;
    void writeContent(const String & name, const String & content) const;
    String writeContentOnce(const String & name, const String & content) const;
    std::optional<String> tryReadContent(const String & name, bool is_expected) const;
    std::optional<String> requestContent(const String & name, bool is_expected) const;
    VectorWithMemoryTracking<String> requestList() const;
    /// Throws if the object exists, but also after any other error.
    void writeIfAbsent(const String & name, const String & content) const;
    void tryRemoveScratch(const String & name) const;

    const ObjectStoragePtr storage;
    const String directory;
    const ReadSettings read_settings;
    const WriteSettings write_settings;
    const LoggerPtr log;

    class ReadAhead;
    std::shared_ptr<ReadAhead> read_ahead;
};

}
