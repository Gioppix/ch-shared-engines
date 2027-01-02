#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Storages/SharedMergeTree/RecoveredTree.h>
#include <Storages/SharedMergeTree/RecoveryChain.h>
#include <Storages/SharedMergeTree/RecoveryIndex.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecovery.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Storages/SharedMergeTree/removeObjects.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/filesystemHelpers.h>
#include <Common/scope_guard_safe.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <set>
#include <thread>


namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CORRUPTED_DATA;
    extern const int NETWORK_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TABLE_IS_READ_ONLY;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::SharedMergeTree
{
namespace
{

const String root_a(32, 'a');
const String root_b(32, 'b');
const String successor(32, 'c');
const String candidate = "first-0000000001-00000000000000000042-" + String(32, 'd');

/// A storage with the failures that a real one can have.
class UnreliableStorage final : public LocalObjectStorage
{
public:
    using LocalObjectStorage::LocalObjectStorage;

    enum class Failure : uint8_t
    {
        None,
        /// The object was written, but nobody hears of it.
        LostReply,
        LostRequest,
        /// Like some services that are compatible with S3.
        IgnoreCondition,
    };
    Failure failure = Failure::None;
    /// The write that fails, counted from 1.
    size_t failing_write = 1;
    std::atomic<size_t> writes = 0;
    bool fail_reads = false;
    bool fail_removes = false;
    /// The answer to a deletion says that it is left, like the one of S3: an exception after all others are gone.
    String refused_object;
    /// The connection ends before the last line of each object, and nobody notices.
    bool cut_last_line = false;
    /// Called before each listing, with its number.
    std::function<void(size_t)> on_list;
    mutable size_t lists = 0;
    /// Called before an object is read, after it was listed or found.
    std::function<void(const std::string &)> on_read;
    /// Called after an object could not be read, before anybody knows.
    std::function<void()> on_failed_read;
    /// The size in the reply is smaller by this, as if the connection was lost after so many bytes and only the rest was asked for.
    size_t read_before_lost_connection = 0;
    mutable size_t metadata_requests = 0;
    /// Another service for each test.
    std::string description = toString(UUIDHelpers::generateV4());

    std::string getDescription() const override { return description; }

    std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object, WriteMode mode, std::optional<ObjectAttributes> attributes, size_t buf_size, const WriteSettings & settings) override
    {
        EXPECT_EQ(settings.object_storage_write_in_one_request, !settings.object_storage_write_if_none_match.empty());
        const bool is_failing = ++writes == failing_write || failure == Failure::IgnoreCondition;
        const auto current = is_failing ? failure : Failure::None;
        if (current == Failure::LostRequest)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Lost request");
        auto changed = settings;
        if (current == Failure::IgnoreCondition)
            changed.object_storage_write_if_none_match.clear();
        auto out = LocalObjectStorage::writeObject(object, mode, std::move(attributes), buf_size, changed);
        if (current == Failure::LostReply)
        {
            const auto content = serializeRecord(IncarnationEnd{"dropped", root_a, {}, {}});
            out->write(content.data(), content.size());
            out->finalize();
            throw Exception(ErrorCodes::NETWORK_ERROR, "Lost reply");
        }
        return out;
    }

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override
    {
        ++lists;
        if (on_list)
            on_list(lists);
        LocalObjectStorage::listObjects(path, children, max_keys);
    }

    void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects) override /// NOLINT
    {
        if (fail_removes)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot delete");
        auto accepted = objects;
        const bool is_refused = std::erase_if(accepted, [&](const auto & object) { return object.remote_path == refused_object; });
        LocalObjectStorage::removeObjectsIfExist(accepted, successful_objects);
        if (is_refused)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot delete {}", refused_object);
    }

    SmallObjectDataWithMetadata readSmallObjectAndGetObjectMetadata( /// NOLINT
        const StoredObject & object, const ReadSettings & read_settings, size_t max_size_bytes, std::optional<size_t> read_hint) const override
    {
        if (on_read)
            on_read(object.remote_path);
        if (fail_reads)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot read");
        SmallObjectDataWithMetadata result;
        try
        {
            result = LocalObjectStorage::readSmallObjectAndGetObjectMetadata(object, read_settings, max_size_bytes, read_hint);
        }
        catch (...)
        {
            if (on_failed_read)
                on_failed_read();
            throw;
        }
        result.metadata.size_bytes -= read_before_lost_connection;
        if (cut_last_line)
            result.data.resize(result.data.rfind('\n', result.data.size() - 2) + 1);
        return result;
    }

    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override
    {
        ++metadata_requests;
        if (fail_reads)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot read");
        return LocalObjectStorage::tryGetObjectMetadata(path, with_tags);
    }
};

/// Like a cache: it forgets its copies, confirms everything, and the objects are still there.
class CachingStorage final : public LocalObjectStorage
{
public:
    CachingStorage(ObjectStoragePtr underlying_, const String & path)
        : LocalObjectStorage(LocalObjectStorageSettings("test", path, /*read_only_=*/ false)), underlying(std::move(underlying_))
    {
    }

    void removeObjectsIfExist(const StoredObjects & objects, StoredObjects * successful_objects) override /// NOLINT
    {
        if (successful_objects)
            *successful_objects = objects;
    }

    ObjectStoragePtr getUnderlying() override { return underlying; }

private:
    const ObjectStoragePtr underlying;
};

class SharedMergeTreeRecoveryObjectsTest : public ::testing::Test
{
protected:
    using Failure = UnreliableStorage::Failure;

    std::unique_ptr<Poco::TemporaryFile> directory = createTemporaryFile(std::filesystem::temp_directory_path());
    std::shared_ptr<UnreliableStorage> storage;

    void SetUp() override
    {
        std::filesystem::create_directories(directory->path());
        storage = std::make_shared<UnreliableStorage>(LocalObjectStorageSettings("test", directory->path(), /*read_only_=*/ false));
    }

    SharedMergeTreeRecoveryObjects makeObjects() const
    {
        return {storage, directory->path() + "/recovery/" + root_a + "/", ReadSettings{}, WriteSettings{}};
    }
};

const IncarnationEnd dropped{"dropped", root_a, {}, {}};
const IncarnationEnd replaced{"successor", root_b, successor, {}};

class SharedMergeTreeRecoveryIndex : public SharedMergeTreeRecoveryObjectsTest
{
protected:
    const String path = "/plumless";
    const String initial = String(32, '1');
    const String attempt = String(32, '2');
    const String last = String(32, '3');

    void SetUp() override
    {
        SharedMergeTreeRecoveryObjectsTest::SetUp();
        getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    }

    SharedMergeTreeRecoveryObjects objects(const String & incarnation) const
    {
        return {storage, directory->path() + "/recovery/" + incarnation + "/", ReadSettings{}, WriteSettings{}};
    }

    SharedMergeTreeRecoveryObjects index() const
    {
        return {storage, directory->path() + "/recovery_index/" + getRecoveryIndexName(path) + "/", ReadSettings{}, WriteSettings{}};
    }

    void add(const String & incarnation, const String & root, const Predecessors & predecessors = {}) const
    {
        if (!predecessors.predecessors.empty())
            objects(incarnation).write("predecessors", predecessors);
        objects(incarnation).write("table", TableObject{incarnation, path, "/root", root, 16, 1, {}});
    }

    RecoveryIndex read() const
    {
        return readRecoveryIndex(path, index(), [this](const String & name) { return objects(name); }, [] {});
    }
};

TEST_F(SharedMergeTreeRecoveryIndex, FollowsSuccessorsOutsideTheListing)
{
    ASSERT_EQ(getRecoveryIndexName(path), getRecoveryIndexName("/buckeroo"));
    index().write(attempt, RecoveryIndexEntry{"/buckeroo", {}});
    EXPECT_TRUE(read().current.empty());

    add(initial, root_a);
    index().write(initial, RecoveryIndexEntry{path, {}});
    ASSERT_TRUE(read().current.contains(initial));

    /// The listing is over when the decision becomes visible. The same thing can happen again on the next handover.
    const Predecessors first{{{initial, root_a, 16}}, {}};
    add(successor, root_b, first);
    objects(initial).writeOnce("end", replaced);
    ASSERT_TRUE(read().current.contains(successor));
    add(last, root_a, Predecessors{{{initial, root_a, 16}, {successor, root_b, 16}}, {}});
    objects(successor).writeOnce("end", IncarnationEnd{"successor", root_a, last, {}});
    index().write(successor, RecoveryIndexEntry{path, {}});
    auto tables = read();
    ASSERT_EQ(tables.current.size(), 1);
    EXPECT_TRUE(tables.current.contains(last));
    EXPECT_TRUE(tables.attempts.empty());
    objects(last).writeOnce("end", dropped);
    EXPECT_TRUE(read().current.empty());
}

TEST_F(SharedMergeTreeRecoveryIndex, LostAttempt)
{
    add(initial, root_a);
    const Predecessors first{{{initial, root_a, 16}}, {}};
    add(attempt, root_b, first);
    index().write(attempt, RecoveryIndexEntry{path, {}});
    auto tables = read();
    ASSERT_EQ(tables.current.size(), 1);
    EXPECT_TRUE(tables.current.contains(initial));
    EXPECT_TRUE(tables.attempts.contains(attempt));

    add(successor, root_b, first);
    objects(initial).writeOnce("end", replaced);
    tables = read();
    ASSERT_EQ(tables.current.size(), 1);
    EXPECT_TRUE(tables.current.contains(successor));
    EXPECT_TRUE(tables.attempts.contains(attempt));
    objects(successor).writeOnce("end", IncarnationEnd{"dropped", root_b, {}, {}});
    EXPECT_TRUE(read().current.empty());
}

TEST_F(SharedMergeTreeRecoveryIndex, CameBackAfterDrop)
{
    add(initial, root_a);
    index().write(initial, RecoveryIndexEntry{path, {}});
    objects(initial).writeOnce("end", dropped);
    EXPECT_TRUE(read().current.empty());

    /// Somebody tries to bring it back, and nothing is decided yet.
    const Predecessors first{{{initial, root_a, 16}}, {}};
    add(attempt, root_b, first);
    index().write(attempt, RecoveryIndexEntry{path, {}});
    auto tables = read();
    EXPECT_TRUE(tables.current.empty());
    EXPECT_TRUE(tables.attempts.contains(attempt));

    add(successor, root_b, first);
    index().write(successor, RecoveryIndexEntry{path, {}});
    objects(initial).writeOnce("after-drop", AfterDrop{"successor", root_b, successor, {}});
    tables = read();
    ASSERT_EQ(tables.current.size(), 1);
    EXPECT_TRUE(tables.current.contains(successor));
    ASSERT_EQ(tables.attempts.size(), 1);
    EXPECT_TRUE(tables.attempts.contains(attempt));

    objects(successor).writeOnce("end", IncarnationEnd{"dropped", root_b, {}, {}});
    EXPECT_TRUE(read().current.empty());
    objects(successor).writeOnce("after-drop", AfterDrop{"deleted", root_b, {}, {}});
    EXPECT_TRUE(read().current.empty());
}

TEST_F(SharedMergeTreeRecoveryIndex, IndependentIncarnations)
{
    EXPECT_TRUE(read().current.empty());
    add(initial, root_a);
    add(last, root_b);
    index().write(last, RecoveryIndexEntry{path, {}});
    index().write(initial, RecoveryIndexEntry{path, {}});
    EXPECT_EQ(read().current.size(), 2);
    objects(initial).writeOnce("end", dropped);
    const auto tables = read();
    ASSERT_EQ(tables.current.size(), 1);
    EXPECT_TRUE(tables.current.contains(last));

    storage->fail_reads = true;
    EXPECT_THROW(read(), Exception);
}

TEST_F(SharedMergeTreeRecoveryIndex, OnlyPermanentObjectsOfTheFirstIncarnationRemain)
{
    objects(initial).writeOnce("end", replaced);
    add(successor, root_b, Predecessors{{{initial, root_a, 16}}, {}});
    index().write(successor, RecoveryIndexEntry{path, {}});
    EXPECT_TRUE(read().current.contains(successor));
    objects(successor).writeOnce("end", IncarnationEnd{"dropped", root_b, {}, {}});
    EXPECT_TRUE(read().current.empty());
}

TEST_F(SharedMergeTreeRecoveryIndex, ObjectsOfFinishedTablesCanBeDeleted)
{
    /// Of a dropped table, only the end has to be there.
    index().write(initial, RecoveryIndexEntry{path, {}});
    EXPECT_THROW(read(), Exception);
    objects(initial).writeOnce("end", dropped);
    EXPECT_TRUE(read().current.empty());

    /// An attempt that has lost. As long as nobody has won, its objects have to be there.
    index().write(attempt, RecoveryIndexEntry{path, {}});
    objects(attempt).write("predecessors", Predecessors{{{last, root_a, 16}}, {}});
    add(last, root_a);
    EXPECT_THROW(read(), Exception);
    objects(last).writeOnce("end", dropped);
    const auto tables = read();
    EXPECT_TRUE(tables.current.empty());
    EXPECT_TRUE(tables.attempts.empty());
}

TEST_F(SharedMergeTreeRecoveryIndex, EntryDisappearsAfterTheListing)
{
    const auto file = std::filesystem::path(directory->path()) / "recovery_index" / getRecoveryIndexName(path) / initial;
    storage->on_read = [&](const std::string & name)
    {
        if (name.ends_with("/" + initial))
            std::filesystem::remove(file);
    };
    add(initial, root_a);
    index().write(initial, RecoveryIndexEntry{path, {}});
    EXPECT_THROW(read(), Exception);
    EXPECT_FALSE(std::filesystem::exists(file));

    objects(initial).writeOnce("end", dropped);
    index().write(initial, RecoveryIndexEntry{path, {}});
    EXPECT_TRUE(read().current.empty());
    EXPECT_FALSE(std::filesystem::exists(file));
}

/// The successor can be alive, and its entry can be too new for the listing.
TEST_F(SharedMergeTreeRecoveryIndex, EntryOfAReplacedTableDisappears)
{
    const auto file = std::filesystem::path(directory->path()) / "recovery_index" / getRecoveryIndexName(path) / initial;
    add(initial, root_a);
    objects(initial).writeOnce("end", replaced);
    index().write(initial, RecoveryIndexEntry{path, {}});
    storage->on_read = [&](const std::string & name)
    {
        if (name.ends_with("/" + initial) && std::filesystem::remove(file))
        {
            add(successor, root_b, Predecessors{{{initial, root_a, 16}}, {}});
            index().write(successor, RecoveryIndexEntry{path, {}});
        }
    };
    EXPECT_THROW(read(), Exception);
    EXPECT_TRUE(read().current.contains(successor));
}

TEST_F(SharedMergeTreeRecoveryIndex, MisplacedEntry)
{
    index().write(initial, RecoveryIndexEntry{"/other", {}});
    EXPECT_THROW(read(), Exception);
}

TEST_F(SharedMergeTreeRecoveryIndex, RefusesIncompleteOrInconsistentHistory)
{
    index().write(initial, RecoveryIndexEntry{path, {}});
    EXPECT_THROW(read(), Exception);
    add(initial, root_a);
    objects(initial).writeOnce("end", replaced);
    EXPECT_THROW(read(), Exception);
    add(successor, root_b);
    EXPECT_THROW(read(), Exception);
    add(successor, root_b, Predecessors{{{initial, root_b, 16}}, {}});
    EXPECT_THROW(read(), Exception);
    add(successor, root_a, Predecessors{{{initial, root_a, 16}}, {}});
    EXPECT_THROW(read(), Exception);
    add(successor, root_b, Predecessors{{{initial, root_a, 16}}, {}});
    ASSERT_TRUE(read().current.contains(successor));
    objects(successor).writeOnce("end", IncarnationEnd{"successor", root_a, initial, {}});
    EXPECT_THROW(read(), Exception);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, RefusalKeepsWhatIsConfirmed)
{
    StoredObjects objects;
    for (const String & name : {"a", "b", "c"})
        objects.emplace_back(directory->path() + "/" + name);
    const auto & refused = storage->refused_object = objects[1].remote_path;
    const auto cache = std::make_shared<CachingStorage>(storage, directory->path());
    for (const ObjectStoragePtr & top : {ObjectStoragePtr(storage), ObjectStoragePtr(cache)})
    {
        for (const auto & object : objects)
            std::ofstream(object.remote_path) << 'x';
        StoredObjects removed;
        EXPECT_THROW(removeObjects(top, objects, removed), Exception);
        ASSERT_EQ(removed.size(), 2);
        for (const auto & object : removed)
        {
            EXPECT_NE(object.remote_path, refused);
            EXPECT_FALSE(std::filesystem::exists(object.remote_path));
        }
        EXPECT_TRUE(std::filesystem::exists(refused));
    }
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, TheFirstOneDecides)
{
    const auto objects = makeObjects();
    EXPECT_FALSE(objects.tryRead<IncarnationEnd>("end"));
    EXPECT_EQ(objects.writeOnce("end", replaced), replaced);
    EXPECT_EQ(objects.writeOnce("end", dropped), replaced);
    EXPECT_EQ(objects.writeOnce("end", replaced), replaced);
    EXPECT_EQ(objects.tryRead<IncarnationEnd>("end"), replaced);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, OneDecisionForAllThreads)
{
    const auto objects = makeObjects();
    std::vector<IncarnationEnd> decided(8);
    std::vector<std::thread> threads;
    for (size_t i = 0; i < decided.size(); ++i)
        threads.emplace_back([&, i] { decided[i] = objects.writeOnce("end", IncarnationEnd{"dropped", String(32, static_cast<char>('0' + i)), {}, {}}); });
    for (auto & thread : threads)
        thread.join();
    for (const auto & end : decided)
        EXPECT_EQ(end, decided[0]);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, LostReply)
{
    const auto objects = makeObjects();
    storage->failure = Failure::LostReply;
    EXPECT_EQ(objects.writeOnce("end", dropped), dropped);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, NothingIsDecidedAfterAnError)
{
    const auto objects = makeObjects();
    storage->failure = Failure::LostRequest;
    EXPECT_THROW(objects.writeOnce("end", dropped), Exception);
    EXPECT_FALSE(objects.tryRead<IncarnationEnd>("end"));

    /// Somebody else is faster than the repeated call.
    EXPECT_EQ(objects.writeOnce("end", replaced), replaced);
    EXPECT_EQ(objects.writeOnce("end", dropped), replaced);

    /// The write was refused, but what was decided cannot be read.
    storage->fail_reads = true;
    EXPECT_THROW(objects.writeOnce("end", dropped), Exception);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, OneRequestForAnExpectedObject)
{
    const auto objects = makeObjects();
    objects.write("end", dropped);
    EXPECT_EQ(objects.tryRead<IncarnationEnd>("end"), dropped);
    EXPECT_EQ(storage->metadata_requests, 1);
    EXPECT_EQ(objects.tryRead<IncarnationEnd>("end", /*is_expected=*/ true), dropped);
    EXPECT_EQ(storage->metadata_requests, 1);

    /// It was deleted since the listing.
    EXPECT_FALSE(objects.tryRead<IncarnationEnd>("after-drop", /*is_expected=*/ true));
    EXPECT_EQ(storage->metadata_requests, 2);

    /// Somebody else writes it after the first request.
    storage->on_failed_read = [&] { objects.write("after-drop", AfterDrop{"deleted", root_a, {}, {}}); };
    EXPECT_TRUE(objects.tryRead<AfterDrop>("after-drop", /*is_expected=*/ true));
    EXPECT_EQ(storage->metadata_requests, 3);
    storage->on_failed_read = {};

    /// The reply does not have the size of the whole object.
    storage->read_before_lost_connection = 1;
    EXPECT_EQ(objects.tryRead<IncarnationEnd>("end", /*is_expected=*/ true), dropped);
    EXPECT_EQ(storage->metadata_requests, 4);

    /// Nobody may take an error for a missing object.
    storage->fail_reads = true;
    EXPECT_THROW(objects.tryRead<IncarnationEnd>("end", /*is_expected=*/ true), Exception);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, WhatWasReadAheadIsTakenOnce)
{
    getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    const auto objects = makeObjects();
    objects.write("a", dropped);

    const auto ahead = objects.readAhead({{.name = "a", .is_expected = true}, {.name = "b", .is_expected = false}});
    EXPECT_FALSE(ahead.tryRead<IncarnationEnd>("b"));
    EXPECT_EQ(ahead.list().size(), 1);
    objects.write("a", replaced);
    objects.write("b", replaced);
    /// It does not matter how the caller asks.
    EXPECT_TRUE(ahead.tryRead<IncarnationEnd>("a", /*is_expected=*/ false));
    EXPECT_EQ(ahead.tryRead<IncarnationEnd>("a")->decision, "successor");
    EXPECT_EQ(ahead.tryRead<IncarnationEnd>("b")->decision, "successor");
    EXPECT_EQ(ahead.list().size(), 2);
    EXPECT_EQ(storage->lists, 2);
    /// Not requested ahead.
    EXPECT_FALSE(ahead.tryRead<IncarnationEnd>("c"));

    storage->fail_reads = true;
    const auto failed = objects.readAhead({{.name = "a", .is_expected = true}});
    EXPECT_THROW(failed.tryRead<IncarnationEnd>("a"), Exception);
    storage->fail_reads = false;
    EXPECT_TRUE(failed.tryRead<IncarnationEnd>("a"));
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, ConditionalWritesAreProvenOnce)
{
    /// Only a success is remembered.
    storage->failure = Failure::IgnoreCondition;
    EXPECT_THROW(makeObjects().checkConditionalWritesOnce(), Exception);
    storage->failure = Failure::None;
    storage->writes = 0;
    makeObjects().checkConditionalWritesOnce();
    EXPECT_EQ(storage->writes, 2);
    makeObjects().checkConditionalWritesOnce();
    EXPECT_EQ(storage->writes, 2);

    /// Whoever asks for the whole test gets it.
    makeObjects().checkConditionalWrites();
    EXPECT_EQ(storage->writes, 4);

    /// Another service.
    storage->description = toString(UUIDHelpers::generateV4());
    storage->failure = Failure::IgnoreCondition;
    EXPECT_THROW(makeObjects().checkConditionalWritesOnce(), Exception);
}

TEST_F(SharedMergeTreeRecoveryObjectsTest, ConditionalWritesAreProven)
{
    auto check = [&]() -> int
    {
        storage->writes = 0;
        try
        {
            makeObjects().checkConditionalWrites();
            return 0;
        }
        catch (const Exception & e)
        {
            return e.code();
        }
    };

    EXPECT_EQ(check(), 0);
    /// Nothing stays behind.
    const std::filesystem::path objects = directory->path() + "/recovery/" + root_a;
    EXPECT_TRUE(!std::filesystem::exists(objects) || std::filesystem::is_empty(objects));

    storage->fail_removes = true;
    EXPECT_EQ(check(), 0);
    EXPECT_FALSE(std::filesystem::is_empty(objects));

    storage->failure = Failure::IgnoreCondition;
    EXPECT_EQ(check(), ErrorCodes::SUPPORT_IS_DISABLED);
    storage->fail_removes = false;

    /// An error of the second write is no refusal.
    storage->failure = Failure::LostRequest;
    storage->failing_write = 2;
    EXPECT_EQ(check(), ErrorCodes::NETWORK_ERROR);
}

/// Replaces the content of an object, so that the checksum fits again. Otherwise every change has the same error.
String changeContent(String text, const String & from, const String & to)
{
    const bool has_end_mark = text.ends_with("\nend\n");
    if (has_end_mark)
        text.resize(text.size() - strlen("end\n"));
    const auto last_line = text.rfind('\n', text.size() - 2) + 1;
    const bool is_required = text.substr(last_line).starts_with("checksum: ");
    EXPECT_TRUE(is_required || text.substr(last_line).starts_with("x-checksum: ")) << text;
    text.resize(last_line);

    const auto position = text.find(from);
    EXPECT_NE(position, String::npos) << from;
    if (position != String::npos)
        text.replace(position, from.size(), to);

    const auto hash = sipHash128String(text);
    text += (is_required ? "checksum: " : "x-checksum: ") + hash + "\n";
    if (has_end_mark)
        text += "end\n";
    return text;
}

TEST(SharedMergeTreeRecoveryRecords, RoundTrip)
{
    auto check = [](const auto & record, String content, bool has_end_mark = false)
    {
        using Record = std::remove_cvref_t<decltype(record)>;
        const auto end = has_end_mark ? "end\n" : "";
        /// As older versions have written it, and tables without recovery.
        EXPECT_EQ(parseRecord<Record>(content + end), record);
        const auto text = content + "x-checksum: " + sipHash128String(content) + "\n" + end;
        EXPECT_EQ(serializeRecord(record), text);
        EXPECT_EQ(parseRecord<Record>(text), record);
    };
    check(GenerationEnd{"closed", {}}, "format version: 1\ndecision: closed\n");
    check(GenerationStart{candidate, {}}, "format version: 1\nfirst: " + candidate + "\n");
    check(dropped, "format version: 1\ndecision: dropped\nroot id: " + root_a + "\n");
    check(replaced, "format version: 1\ndecision: successor\nroot id: " + root_b + "\nsuccessor: " + successor + "\n");
    check(AfterDrop{"deleted", root_a, {}, {}}, "format version: 1\ndecision: deleted\nroot id: " + root_a + "\n");
    check(RecoveryAttempt{root_a, {}}, "format version: 1\nroot id: " + root_a + "\n");
    check(Mark{root_a, {}}, "format version: 1\nid: " + root_a + "\n");
    check(RecoveryIndexEntry{"/t", {}}, "format version: 1\npath: /t\n", /*has_end_mark=*/ true);
    check(Predecessors{{{root_a, root_b, 16}, {root_b, root_b, 1}}, {}},
        "format version: 1\npredecessor: " + root_a + "\t" + root_b + "\t16\npredecessor: " + root_b + "\t" + root_b + "\t1\n",
        /*has_end_mark=*/ true);

    /// The hash is a part of the format. `lower(hex(reverse(sipHash128(...))))` calculates the same.
    EXPECT_EQ(serializeRecord(GenerationEnd{"closed", {}}),
        "format version: 1\ndecision: closed\nx-checksum: 624ae489c2a54662adeffe6b9de627d5\n");
}

/// Changes each bit of the object. Nothing may take it for another one.
template <typename T>
void expectEachChangeIsNoticed(const String & text)
{
    constexpr std::string_view optional_key = "x-checksum";
    const auto key = text.rfind(String(optional_key) + ": ");
    size_t accepted = 0;
    for (size_t i = 0; i < text.size(); ++i)
    {
        for (size_t bit = 0; bit < 8; ++bit)
        {
            auto changed = text;
            changed[i] = static_cast<char>(changed[i] ^ (1 << bit));
            try
            {
                auto record = parseRecord<T>(changed);
                ++accepted;
                /// It is another key with `x-` now, and everything before it is as it was written.
                EXPECT_TRUE(key != String::npos && i >= key + strlen("x-") && i < key + optional_key.size()) << i << " " << bit;
                EXPECT_EQ(record.extensions.size(), 1);
                record.extensions.clear();
                EXPECT_EQ(serializeRecord(record), text);
            }
            catch (const Exception & e)
            {
                const bool is_version = i == strlen("format version: ");
                EXPECT_TRUE(e.code() == ErrorCodes::CORRUPTED_DATA || (is_version && e.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION))
                    << i << " " << bit << " " << e.message();
            }
        }
    }
    EXPECT_EQ(accepted > 0, key != String::npos);
}

TEST(SharedMergeTreeRecoveryRecords, EachChangedBitIsNoticed)
{
    expectEachChangeIsNoticed<GenerationEnd>(serializeRecord(GenerationEnd{"closed", {}}));
    expectEachChangeIsNoticed<GenerationStart>(serializeRecord(GenerationStart{candidate, {}}));
    expectEachChangeIsNoticed<IncarnationEnd>(serializeRecord(replaced));
    expectEachChangeIsNoticed<AfterDrop>(serializeRecord(AfterDrop{"deleted", root_a, {}, {}}));
    expectEachChangeIsNoticed<RecoveryAttempt>(serializeRecord(RecoveryAttempt{root_a, {}}));
    expectEachChangeIsNoticed<Mark>(serializeRecord(Mark{root_a, {}}));
    expectEachChangeIsNoticed<RecoveryIndexEntry>(serializeRecord(RecoveryIndexEntry{"/t", {}}));
    expectEachChangeIsNoticed<Predecessors>(serializeRecord(Predecessors{{{root_a, root_b, 16}}, {}}));
    expectEachChangeIsNoticed<TableObject>(serializeRecord(TableObject{root_a, "/t", "/smt", root_b, 16, 1, {}}));
}

template <typename T>
void expectDamaged(const String & lines)
{
    try
    {
        parseRecord<T>("format version: 1\n" + lines);
        FAIL() << lines;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << lines;
    }
}

TEST(SharedMergeTreeRecoveryRecords, Damaged)
{
    expectDamaged<GenerationEnd>("decision: on\n");
    expectDamaged<GenerationStart>("first: base" + candidate.substr(strlen("first")) + "\n");
    /// A successor without its name, and a name without a successor.
    expectDamaged<IncarnationEnd>("decision: successor\nroot id: " + root_a + "\n");
    expectDamaged<IncarnationEnd>("decision: dropped\nroot id: " + root_a + "\nsuccessor: " + successor + "\n");
    expectDamaged<Predecessors>("end\n");
    const String line = "predecessor: " + root_a + "\t" + root_b + "\t16\n";
    expectDamaged<Predecessors>(line + line + "end\n");
}

/// Whoever reads a part of an object must not take it for a smaller table.
template <typename T>
void expectNoShorterOne(const String & text)
{
    /// Without this line, an object without an end mark is complete, as an older version has written it.
    const auto complete = text.ends_with("\nend\n") ? String::npos : text.rfind("x-checksum: ");
    for (size_t size = 0; size < text.size(); ++size)
        if (size != complete)
            EXPECT_THROW(parseRecord<T>(text.substr(0, size)), Exception) << size;
    EXPECT_NO_THROW(parseRecord<T>(text));
}

TEST(SharedMergeTreeRecoveryRecords, Cut)
{
    expectNoShorterOne<Predecessors>(serializeRecord(Predecessors{{{root_a, root_b, 16}, {root_b, root_b, 1}}, {}}));
    expectNoShorterOne<IncarnationEnd>(serializeRecord(replaced));
    expectNoShorterOne<GenerationStart>(serializeRecord(GenerationStart{candidate, {}}));
}

TEST(SharedMergeTreeRecoveryRecords, Names)
{
    const auto first = StateName::parse(candidate);
    EXPECT_EQ(first, (StateName{true, 1, 42, String(32, 'd')}));
    EXPECT_EQ(first.toString(), candidate);
    const StateName base{false, 9'999'999'999, std::numeric_limits<Int64>::max(), String(32, '0')};
    EXPECT_EQ(StateName::parse(base.toString()), base);
    /// The order of the names is the one of the numbers.
    EXPECT_LT((StateName{false, 2, 100, root_b}).toString(), (StateName{false, 10, 99, root_a}).toString());
    EXPECT_LT((StateName{false, 2, 99, root_b}).toString(), (StateName{false, 2, 100, root_a}).toString());

    EXPECT_EQ(getGenerationEndName(1), "generation-0000000001");
    EXPECT_EQ(getGenerationStartName(12), "start-0000000012");
    EXPECT_EQ(getRecoveryAttemptName(successor), "attempt-" + successor);

    for (const String & name : {
        String("first"), candidate + "0", "last" + candidate.substr(strlen("first")),
        "first-0000000000-00000000000000000042-" + String(32, 'd'),
        "first-0000000001-0000000000000000004x-" + String(32, 'd'),
        "first-0000000001-99999999999999999999-" + String(32, 'd'),
        "first-0000000001-00000000000000000042-" + String(32, 'D')})
        EXPECT_THROW(StateName::parse(name), Exception) << name;
}

/// Whoever cleans up a dropped table deletes nothing if one name is unknown.
TEST(SharedMergeTreeRecoveryRecords, KindsOfObjects)
{
    using enum RecoveryObjectKind;
    const StateName base{false, 2, 100, root_a};
    for (const auto & [name, kind] : std::initializer_list<std::pair<String, RecoveryObjectKind>>{
             {"table", Table}, {incarnation_end_name, Decision}, {getGenerationStartName(12), Decision}, {getGenerationEndName(1), Decision},
             {candidate, Chain}, {base.toString(), Chain}, {getSegmentName(base, 0), Chain}, {getSegmentName(base, 1234), Chain},
             {getDeltaName(1, 777), Chain}, {"scratch-" + root_a, Chain},
             {"predecessors", Relative}, {getRecoveryAttemptName(successor), Relative}, {"attempt-", Relative},
             {"", Unknown}, {"-", Unknown}, {"tables", Unknown}, {"end-", Unknown}, {"start", Unknown}, {"start-1", Unknown},
             {"alive", Unknown}, {"sub/table", Unknown}, {getGenerationStartName(1) + "-", Unknown}, {getGenerationEndName(1) + "x", Unknown},
             {"end-0000000001", Unknown}, {getDeltaName(1, 777) + "-" + root_a, Unknown}, {getDeltaName(1, 777).substr(1), Unknown},
             {"delta-0000000001-777", Unknown}, {candidate + "0", Unknown}, {candidate + "-0", Unknown}, {candidate.substr(0, candidate.size() - 1) + "D", Unknown},
             {getSegmentName(base, 0) + "x", Unknown}, {getSegmentName(base, 0).substr(0, getSegmentName(base, 0).size() - 1), Unknown},
             {"scratch-" + root_a + "0", Unknown}, {"scratch-1", Unknown}})
        EXPECT_EQ(getRecoveryObjectKind(name), kind) << name;
}

const String epoch_a(32, 'a');
const String epoch_b(32, 'b');
/// Of the server that has created the table. It never joins.
const String creator(32, 'c');
constexpr UInt64 window = 100;

/// Builds the entries of a log in the way of the commits.
class Log
{
public:
    VectorWithMemoryTracking<LogEntry> entries;

    LogEntry & append(const String & type, const String & id, Resolved resolved = {})
    {
        auto & entry = entries.emplace_back();
        entry.type = type;
        entry.epoch = AttemptID::parse(id).epoch;
        entry.id = id;
        entry.resolved = resolved;
        entry.replica = "r1";
        entry.created = 1;
        return entry;
    }

    LogEntry & fence(const String & type) { return append(type, epoch_a + "-f" + std::to_string(next_fence++)); }

    LogEntry & schema(const String & type, Int32 version)
    {
        auto & entry = type == "create" ? append(type, creator + "-f0") : fence(type);
        entry.metadata = "metadata " + std::to_string(version);
        entry.columns = "columns " + std::to_string(version);
        entry.metadata_version = version;
        return entry;
    }

    LogEntry & insert(const String & epoch, UInt64 counter, const String & name, const Strings & tokens = {}, UInt64 mark = 0)
    {
        const auto uid = epoch + "-i" + std::to_string(counter);
        auto & entry = append("insert", uid, {mark, 0, 0, 0});
        entry.added.emplace_back(makePart(name, uid), std::nullopt);
        for (const auto & token : tokens)
            entry.tokens.emplace_back(token);
        return entry;
    }

    static PartRecord makePart(const String & name, const String & uid)
    {
        PartRecord record;
        record.name = name;
        record.uid = uid;
        record.rows = 1;
        record.bytes = 100;
        record.uncompressed_bytes = 200;
        record.checksum = String(32, 'A');
        record.created = 1;
        record.storage = "packed";
        record.metadata_end = 8;
        record.index_end = 16;
        record.metadata_hash = String(32, '0');
        record.own_blobs = 1;
        record.own_bytes = 100;
        record.blobs.emplace_back(AttemptID::parse(uid).blobKey(root_a, 16, 0), 100, "data.packed");
        return record;
    }

    static RemovedPart removed(const String & name, const String & uid)
    {
        return makePart(name, uid);
    }

    /// Everything from the first entry on.
    FoldedState fold(UInt64 token_window = window) const
    {
        TableState empty;
        empty.incarnation = root_a;
        empty.features = {String(Format::recovery)};
        empty.generation = 1;
        StateFold result(std::move(empty), token_window);
        for (size_t i = 0; i < entries.size(); ++i)
            result.apply(i, entries[i]);
        return std::move(result).finish();
    }

private:
    UInt64 next_fence = 0;
};

/// As if the records had been written to one segment.
TableState withSegment(FoldedState && folded)
{
    if (!folded.records.empty())
        ++folded.state.segments;
    for (auto * parts : {&folded.state.parts, &folded.state.detached})
        for (auto & part : *parts)
            if (part.segment == TableState::no_segment)
                part.segment = folded.state.segments - 1;
    return std::move(folded.state);
}

std::vector<String> partNames(const auto & parts)
{
    std::vector<String> names;
    for (const auto & part : parts)
        names.emplace_back(part.name);
    return names;
}

std::vector<String> hashes(const TableState & state)
{
    std::vector<String> result;
    for (const auto & token : state.tokens)
        result.emplace_back(token.hash);
    return result;
}

using Names = std::vector<String>;

TEST(SharedMergeTreeRecoveryState, Parts)
{
    Log log;
    log.schema("create", 0);
    log.insert(epoch_a, 0, "all_0_0_0");
    log.insert(epoch_a, 1, "all_1_1_0");
    log.insert(epoch_b, 0, "all_2_2_0");
    auto & merge = log.append("merge", epoch_b + "-m0");
    merge.removed = {Log::removed("all_0_0_0", epoch_a + "-i0"), Log::removed("all_1_1_0", epoch_a + "-i1")};
    merge.added.emplace_back(Log::makePart("all_0_1_1", epoch_b + "-m0"), std::nullopt);
    auto & detach = log.fence("detach");
    detach.removed = {Log::removed("all_2_2_0", epoch_b + "-i0")};
    detach.detached = {Log::makePart("all_2_2_0", epoch_a + "-c0")};
    detach.void_ranges.emplace_back(BlockRange{0, 5}, "all");

    auto folded = log.fold();
    EXPECT_EQ(partNames(folded.state.parts), Names{"all_0_1_1"});
    EXPECT_EQ(partNames(folded.state.detached), Names{"all_2_2_0"});
    /// Only parts that are still there need a record.
    EXPECT_EQ(partNames(folded.records), (Names{"all_0_1_1", "all_2_2_0"}));
    ASSERT_EQ(folded.state.partitions.size(), 1);
    EXPECT_EQ(folded.state.partitions[0].last_block, 5);
    EXPECT_EQ(folded.state.position, 5);
    EXPECT_EQ(folded.state.id, epoch_a + "-f0");

    auto & attach = log.append("attach", epoch_a + "-c1");
    attach.removed = {Log::removed("all_2_2_0", epoch_a + "-c0")};
    attach.added.emplace_back(Log::makePart("all_6_6_0", epoch_a + "-c1"), std::nullopt);
    /// As for an insert that an earlier recovery has found.
    attach.tokens = {"all_1"};
    folded = log.fold();
    EXPECT_EQ(partNames(folded.state.parts), (Names{"all_0_1_1", "all_6_6_0"}));
    EXPECT_TRUE(folded.state.detached.empty());
    ASSERT_EQ(folded.state.tokens.size(), 1);
    EXPECT_EQ(folded.state.tokens.front().uid, epoch_a + "-c1");
    EXPECT_EQ(folded.state.tokens.front().block, 6);
    EXPECT_NO_THROW(parseRecord<TableState>(serializeRecord(withSegment(FoldedState(folded)))));
}

TEST(SharedMergeTreeRecoveryState, Tokens)
{
    Log log;
    log.schema("create", 0);
    log.insert(epoch_a, 0, "1_0_0_0", {"x", "y"});
    log.insert(epoch_a, 1, "1_1_1_0", {"z"});
    log.insert(epoch_a, 2, "2_0_0_0", {"w"});
    EXPECT_EQ(hashes(log.fold().state), (Names{"x", "y", "z", "w"}));

    /// The oldest ones go first, by their number only.
    EXPECT_EQ(hashes(log.fold(3).state), (Names{"y", "z", "w"}));
    EXPECT_EQ(hashes(log.fold(0).state), Names{});

    /// The cleaner had removed the token because of its age, and the same data was inserted again.
    log.insert(epoch_a, 3, "2_1_1_0", {"y"});
    auto folded = log.fold();
    EXPECT_EQ(hashes(folded.state), (Names{"x", "z", "w", "y"}));
    EXPECT_EQ(folded.state.tokens.back().name, "2_1_1_0");

    /// A drop voids the tokens of its blocks, in its partition only, also if the part was merged before.
    auto & drop = log.fence("drop");
    drop.void_ranges.emplace_back(BlockRange{1, 7}, "1");
    drop.removed = {Log::removed("1_1_1_0", epoch_a + "-i1")};
    EXPECT_EQ(hashes(log.fold().state), (Names{"x", "w", "y"}));
    log.fence("drop").void_ranges.emplace_back(BlockRange{0, 0}, "1");
    EXPECT_EQ(hashes(log.fold().state), (Names{"w", "y"}));
}

TEST(SharedMergeTreeRecoveryState, Epochs)
{
    auto epochs = [](const TableState & state)
    {
        Names result;
        for (const auto & epoch : state.epochs)
            result.emplace_back(epoch.epoch.substr(0, 1) + " " + epoch.state + " " + std::to_string(epoch.mark));
        return result;
    };
    auto committed = [](const TableState & state) { return Names(state.committed.begin(), state.committed.end()); };

    Log log;
    log.schema("create", 0);
    /// The insert 0 is still running.
    log.insert(epoch_b, 1, "all_1_1_0");
    log.insert(epoch_b, 2, "all_2_2_0");
    auto state = log.fold().state;
    EXPECT_EQ(epochs(state), (Names{"b open 0", "c closed 0"}));
    EXPECT_EQ(committed(state), (Names{epoch_b + "-i1", epoch_b + "-i2"}));

    log.insert(epoch_b, 4, "all_4_4_0", {}, 2);
    /// Marks can arrive in another order.
    log.insert(epoch_b, 3, "all_3_3_0", {}, 1);
    state = log.fold().state;
    EXPECT_EQ(epochs(state), (Names{"b open 2", "c closed 0"}));
    EXPECT_EQ(committed(state), (Names{epoch_b + "-i2", epoch_b + "-i3", epoch_b + "-i4"}));

    log.fence("close epoch").closed = epoch_b;
    EXPECT_EQ(epochs(log.fold().state), (Names{"a open 0", "b closed 2", "c closed 0"}));

    /// Nothing can be committed under a closed epoch, or below a mark.
    log.insert(epoch_b, 5, "all_5_5_0");
    EXPECT_THROW(log.fold(), Exception);
    log.entries.resize(5);
    log.insert(epoch_b, 0, "all_0_0_0");
    EXPECT_THROW(log.fold(), Exception);
}

TEST(SharedMergeTreeRecoveryState, Schema)
{
    auto mutation = [](const String & id, Int64 block)
    {
        return Mutation{id, "format version: 1\ncreate time: 2026-12-27 00:00:00\nsource replica: r1\nblock numbers count: 1\nall\t"
            + std::to_string(block) + "\ncommands: DELETE WHERE 1\nalter version: -1"};
    };

    Log log;
    log.schema("create", 0);
    log.schema("alter", 1);
    log.fence("mutation").mutation = mutation("0000000000", 7);
    auto state = log.fold().state;
    EXPECT_EQ(state.metadata, "metadata 1");
    EXPECT_EQ(state.columns, "columns 1");
    EXPECT_FALSE(state.altered);
    EXPECT_EQ(state.next_mutation, 1);
    EXPECT_EQ(state.partitions.at(0).last_block, 7);

    log.schema("alter", 2).mutation = mutation("0000000001", 9);
    log.schema("alter", 3);
    log.fence("forget mutation").forget_mutations = {"0000000000"};
    state = log.fold().state;
    EXPECT_EQ(state.metadata_version, 3);
    EXPECT_EQ(state.altered, 2);
    EXPECT_EQ(state.next_mutation, 2);
    ASSERT_EQ(state.mutations.size(), 1);
    EXPECT_EQ(state.mutations[0].id, "0000000001");
    EXPECT_EQ(state.partitions.at(0).last_block, 9);
}

TEST(SharedMergeTreeRecoveryState, FirstStateOfARecovery)
{
    Log log;
    log.schema("create", 0);
    log.schema("alter", 1);
    log.insert(epoch_a, 3, "all_2_2_0");
    auto state = withSegment(log.fold());
    state.position = 0;
    state.id = creator + "-f0";
    state.definition = "CREATE TABLE t (k UInt64) COMMENT 'a\nb'";
    state.created = 1234;
    state.replica = "r9";
    const auto text = serializeRecord(state);
    const auto read = parseRecord<TableState>(text);
    EXPECT_EQ(read.definition, state.definition);
    EXPECT_EQ(read.created, 1234);
    EXPECT_EQ(read.replica, "r9");
    EXPECT_EQ(serializeRecord(read), text);

    auto check_replaced = []<typename Record>(String content, const String & from, const String & to, const Record *)
    {
        const auto position = content.find(from);
        ASSERT_NE(position, String::npos) << from;
        content.replace(position, from.size(), to);
        EXPECT_THROW(parseRecord<Record>(content), Exception) << content;
    };
    auto check_state = [&](const String & from, const String & to)
    {
        EXPECT_THROW(parseRecord<TableState>(changeContent(text, from, to)), Exception) << to;
    };
    check_state("created: 1234\n", "");
    check_state("replica: r9\n", "");
    check_state("position: 0\n", "position: 1\n");
    check_state("generation: 1\n", "generation: 2\n");
    /// The author has to be an epoch that never writes again.
    for (const auto & id : {creator + "-i0", epoch_a + "-f0", root_b + "-f0"})
        check_state("id: " + creator + "-f0\n", "id: " + id + "\n");

    LogEntry entry;
    entry.type = "recovered";
    entry.id = state.id;
    entry.epoch = AttemptID::parse(state.id).epoch;
    entry.replica = *state.replica;
    entry.created = *state.created;
    entry.metadata = state.metadata;
    entry.columns = state.columns;
    entry.metadata_version = state.metadata_version;
    const StateName first{.is_first = true, .generation = 1, .position = 0, .id = root_b};
    entry.first = first.toString();
    const auto entry_text = serializeRecord(entry);
    EXPECT_EQ(parseRecord<LogEntry>(entry_text).first, entry.first);
    EXPECT_EQ(serializeRecord(parseRecord<LogEntry>(entry_text)), entry_text);

    auto check_entry = [&](const String & from, const String & to) { check_replaced(entry_text, from, to, &entry); };
    check_entry("first: " + *entry.first + "\n", "");
    check_entry("type: recovered\n", "type: create\n");
    check_entry("metadata: " + state.metadata + "\n", "");
    check_entry(creator + "-f0\n", creator + "-i0\n");
    check_entry("resolved: 0\t", "resolved: 1\t");
    check_entry("first: first-0000000001-", "first: base-0000000001-");
    check_entry("first: first-0000000001-", "first: first-0000000002-");
    check_entry(first.toString(), StateName{.is_first = true, .generation = 1, .position = 1, .id = root_b}.toString());

    /// The new log goes on from the state, and nobody can take the entry for the beginning of an empty table.
    TableState empty;
    empty.incarnation = root_a;
    empty.features = {String(Format::recovery)};
    empty.generation = 1;
    EXPECT_THROW(StateFold(empty, window).apply(0, entry), Exception);
    EXPECT_THROW(StateFold(state, window).apply(1, entry), Exception);
    StateFold fold(state, window);
    fold.apply(1, log.insert(epoch_a, 4, "all_3_3_0"));
    const auto next = std::move(fold).finish().state;
    EXPECT_EQ(next.parts.size(), 2);
    EXPECT_EQ(next.definition, state.definition);
    EXPECT_FALSE(next.created);
    EXPECT_FALSE(next.replica);
}

/// The lost table is `root_a`, the new one `root_b`.
class SharedMergeTreeRecoveredTree : public ::testing::Test
{
protected:
    const Recovering reservation{.source = root_a, .incarnation = root_b, .root = "/smt", .root_id = String(32, 'e'), .shards = 16, .extensions = {}};
    const RecoveryWriter writer{.epoch = String(32, '1'), .author = String(32, '2'), .created = 1234, .replica = "r9"};
    const StateName first{.is_first = true, .generation = 1, .position = 0, .id = String(32, 'd')};
    const String patch = "patch-x-all_5_5_0_4";

    FoldedState lost() const
    {
        Log log;
        log.schema("create", 0);
        log.schema("alter", 1);
        log.insert(epoch_a, 0, "all_0_0_0", {"x"});
        log.insert(epoch_a, 1, "all_1_1_0", {"y"});
        log.insert(epoch_a, 2, "all_2_2_0", {"z"});
        auto & merge = log.append("merge", epoch_b + "-m0");
        merge.removed = {Log::removed("all_0_0_0", epoch_a + "-i0"), Log::removed("all_1_1_0", epoch_a + "-i1")};
        merge.added.emplace_back(Log::makePart("all_0_1_1", epoch_b + "-m0"), std::nullopt);
        auto & detach = log.fence("detach");
        detach.removed = {Log::removed("all_2_2_0", epoch_a + "-i2")};
        /// It has no objects of its own, like every clone.
        detach.detached = {Log::makePart("all_2_2_0", epoch_a + "-c0")};
        detach.detached[0].own_blobs = 0;
        detach.detached[0].own_bytes = 0;
        detach.detached[0].blobs[0].key = AttemptID::parse(epoch_a + "-i2").blobKey(root_a, 16, 0);
        detach.detached[0].deps.push_back({epoch_a + "-i2", root_a, 1, 100});
        detach.void_ranges.emplace_back(BlockRange{2, 3}, "all");
        log.schema("alter", 2).mutation = Mutation{"0000000000", "format version: 1\ncreate time: 2026-12-27 00:00:00\nsource replica: r1\n"
            "block numbers count: 1\nall\t9\ncommands: DELETE WHERE 1\nalter version: 2"};

        auto result = log.fold();
        /// The state alone does not show that such a part was committed by an `UPDATE`.
        result.state.parts.push_back({.name = patch, .uid = epoch_b + "-u0"});
        result.state.partitions.push_back({.id = "patch-x-all", .last_block = 5});
        result.records.push_back(Log::makePart(patch, epoch_b + "-u0"));
        return result;
    }

    /// What another worker reads.
    static FoldedState reread(const FoldedState & folded)
    {
        FoldedState result;
        result.state = parseRecord<TableState>(serializeRecord(withSegment(FoldedState(folded))));
        result.state.segments = 0;
        for (auto * parts : {&result.state.parts, &result.state.detached})
            for (auto & part : *parts)
                part.segment = TableState::no_segment;
        for (const auto & record : folded.records)
            result.records.push_back(parseRecord<PartRecord>(serializeRecord(record)));
        std::ranges::reverse(result.records);
        return result;
    }

    static std::map<String, String> contents(const RecoveredTree & tree)
    {
        std::map<String, String> result;
        for (const auto & node : tree.nodes)
            EXPECT_TRUE(result.emplace(node.path, node.data).second) << node.path;
        return result;
    }
};

TEST_F(SharedMergeTreeRecoveredTree, PartsBecomeClones)
{
    auto with_key = lost();
    with_key.state.extensions.emplace_back("x-about: the lost table");
    const auto state = makeRecoveredState(std::move(with_key), reservation, writer, {});
    EXPECT_TRUE(state.state.extensions.empty());
    EXPECT_EQ(partNames(state.state.parts), (Names{"all_0_1_1", patch}));
    EXPECT_EQ(partNames(state.state.detached), Names{"all_2_2_0"});
    EXPECT_EQ(state.state.incarnation, root_b);
    EXPECT_EQ(state.state.id, writer.author + "-f0");
    EXPECT_TRUE(state.state.committed.empty());

    std::map<String, std::pair<String, UInt64>> owners;
    std::set<String> uids;
    for (const auto & record : state.records)
    {
        EXPECT_TRUE(uids.insert(record.uid).second);
        EXPECT_EQ(AttemptID::parse(record.uid).epoch, writer.epoch);
        EXPECT_EQ(AttemptID::parse(record.uid).kind, 'c');
        EXPECT_EQ(record.own_blobs, 0);
        EXPECT_EQ(record.own_bytes, 0);
        ASSERT_EQ(record.deps.size(), 1) << record.name;
        EXPECT_EQ(record.deps[0].incarnation, root_a);
        owners[record.name] = {record.deps[0].uid, record.deps[0].own_bytes};
    }
    /// The clone still refers to the original owner, and not to the clone in the lost table.
    EXPECT_EQ(owners, (std::map<String, std::pair<String, UInt64>>{
        {"all_0_1_1", {epoch_b + "-m0", 100}}, {"all_2_2_0", {epoch_a + "-i2", 100}}, {patch, {epoch_b + "-u0", 100}}}));
}

TEST_F(SharedMergeTreeRecoveredTree, SameForAllWorkers)
{
    const auto state = makeRecoveredState(lost(), reservation, writer, {});
    const auto tree = makeRecoveredTree(reservation, "/t", first, state);
    const auto other = makeRecoveredTree(reservation, "/t", first, reread(state));
    ASSERT_EQ(tree.nodes.size(), other.nodes.size());
    for (size_t i = 0; i < tree.nodes.size(); ++i)
    {
        const auto & left = tree.nodes[i];
        const auto & right = other.nodes[i];
        EXPECT_EQ(left.path, right.path);
        EXPECT_EQ(left.data, right.data) << left.path;
        ASSERT_EQ(left.references.size(), right.references.size()) << left.path;
        for (size_t j = 0; j < left.references.size(); ++j)
        {
            EXPECT_EQ(left.references[j].owner, right.references[j].owner);
            EXPECT_EQ(left.references[j].uid, right.references[j].uid);
            EXPECT_EQ(left.references[j].data, right.references[j].data);
        }
    }
    EXPECT_EQ(tree.first_entry, other.first_entry);
    EXPECT_EQ(tree.format, other.format);
    EXPECT_EQ(tree.epochs, other.epochs);
}

TEST_F(SharedMergeTreeRecoveredTree, Nodes)
{
    const auto state = makeRecoveredState(lost(), reservation, writer, {});
    const auto tree = makeRecoveredTree(reservation, "/t", first, state);
    const auto nodes = contents(tree);

    EXPECT_EQ(parseRecord<Format>(tree.format).features, state.state.features);
    EXPECT_TRUE(parseRecord<Format>(tree.format).has(Format::recovery));
    EXPECT_EQ(tree.metadata_version, 2);
    EXPECT_EQ(nodes.at("metadata"), "metadata 2");
    EXPECT_EQ(nodes.at("columns"), "columns 2");
    /// Above every block of the lost table, the one of the mutation included.
    EXPECT_EQ(parseRecord<BlockNumbers>(nodes.at("block_numbers/all")).base, 10);
    EXPECT_EQ(parseRecord<BlockNumbers>(nodes.at("block_numbers/patch-x-all")).base, 6);
    EXPECT_TRUE(nodes.contains("jobs/all"));
    EXPECT_TRUE(nodes.contains("jobs/patch-x-all"));
    EXPECT_EQ(parseRecord<Mutations>(nodes.at("mutations")).next, 1);
    EXPECT_EQ(parseRecord<Mutations>(nodes.at("mutations")).altered, 2);
    EXPECT_EQ(nodes.at("mutations/0000000000"), state.state.mutations.at(0).text);

    /// The rows of `z` were detached. The others are there, also those that were merged.
    EXPECT_EQ(parseRecord<Token>(nodes.at("deduplication_hashes/x")).uid, epoch_a + "-i0");
    EXPECT_EQ(parseRecord<Token>(nodes.at("deduplication_hashes/y")).block, 1);
    EXPECT_FALSE(nodes.contains("deduplication_hashes/z"));

    EXPECT_EQ(parseRecord<ClosedEpoch>(nodes.at("closed_epochs/" + writer.author)).created, writer.created);
    EXPECT_FALSE(nodes.contains("closed_epochs/" + writer.epoch));
    EXPECT_EQ(tree.epochs, (VectorWithMemoryTracking<String>{writer.epoch}));
    EXPECT_EQ(tree.content_of_epochs, nodes.at("closed_epochs/" + writer.author));

    const auto entry = parseRecord<LogEntry>(tree.first_entry);
    EXPECT_EQ(entry.type, "recovered");
    EXPECT_EQ(entry.first, first.toString());
    const auto recovery = parseRecord<Recovery>(nodes.at("recovery"));
    EXPECT_EQ(recovery.state, "on");
    EXPECT_EQ(recovery.id, entry.id);

    /// Keeper refuses a node before its parent.
    std::set<String> seen;
    for (const auto & node : tree.nodes)
    {
        if (const auto slash = node.path.rfind('/'); slash != String::npos)
            EXPECT_TRUE(seen.contains(node.path.substr(0, slash))) << node.path;
        seen.insert(node.path);
    }

    size_t parts = 0;
    for (const auto & node : tree.nodes)
    {
        if (!node.path.starts_with("parts/") && !node.path.starts_with("detached/"))
        {
            EXPECT_TRUE(node.references.empty()) << node.path;
            continue;
        }
        ++parts;
        const auto record = parseRecord<PartRecord>(node.data);
        ASSERT_EQ(node.references.size(), 1) << node.path;
        EXPECT_EQ(node.references[0].uid, record.uid);
        EXPECT_EQ(node.references[0].owner, record.deps.at(0).uid);
        EXPECT_EQ(node.references[0].incarnation, root_a);
        const auto reference = parseRecord<Reference>(node.references[0].data);
        EXPECT_EQ(reference.incarnation, root_b);
        EXPECT_EQ(reference.own_bytes, 100);
    }
    EXPECT_EQ(parts, 3);
}

TEST_F(SharedMergeTreeRecoveredTree, NoDetachedPatchPart)
{
    const auto text = serializeRecord(withSegment(makeRecoveredState(lost(), reservation, writer, {})));
    EXPECT_NO_THROW(parseRecord<TableState>(text));
    EXPECT_THROW(parseRecord<TableState>(changeContent(text, "all_2_2_0", "patch-x-all_2_2_0_4")), Exception);
}

/// The state of a recovered table can be lost too.
TEST_F(SharedMergeTreeRecoveredTree, SecondRecovery)
{
    const auto once = makeRecoveredState(lost(), reservation, writer, {});
    const Recovering next{.source = root_b, .incarnation = successor, .root = "/smt", .root_id = String(32, 'f'), .shards = 16, .extensions = {}};
    const RecoveryWriter next_writer{.epoch = String(32, '3'), .author = String(32, '4'), .created = 5678, .replica = "r8"};
    const auto twice = makeRecoveredState(reread(once), next, next_writer, {});
    for (const auto & record : twice.records)
    {
        ASSERT_EQ(record.deps.size(), 1) << record.name;
        /// The first incarnation still owns the objects.
        EXPECT_EQ(record.deps[0].incarnation, root_a);
        EXPECT_EQ(AttemptID::parse(record.uid).epoch, next_writer.epoch);
    }
    const auto nodes = contents(makeRecoveredTree(next, "/t", first, twice));
    EXPECT_EQ(parseRecord<BlockNumbers>(nodes.at("block_numbers/all")).base, 10);
    EXPECT_FALSE(nodes.contains("closed_epochs/" + writer.author));
}

TEST_F(SharedMergeTreeRecoveredTree, UnconfirmedParts)
{
    auto copy = [&](const String & name, UInt64 counter, const String & state)
    {
        const auto uid = writer.epoch + "-c" + std::to_string(counter);
        auto record = Log::makePart(name, uid);
        record.blobs[0].key = AttemptID::parse(uid).blobKey(root_b, 16, 0);
        record.unconfirmed = {.status = state, .written = 100};
        return record;
    };
    /// The ones of the state have the first numbers. One insert was left out.
    VectorWithMemoryTracking<PartRecord> copies{copy("all_0_0_0", 3, "closed"), copy("new_0_0_0", 5, "open"), copy("all_0_0_0", 6, "open")};
    const auto once = makeRecoveredState(lost(), reservation, writer, std::move(copies));
    /// Block 9 is the one of the mutation.
    EXPECT_EQ(partNames(once.state.detached), (Names{"all_2_2_0", "all_10_10_0", "new_0_0_0", "all_11_11_0"}));
    EXPECT_EQ(once.state.parts.size(), 2);

    const auto tree = makeRecoveredTree(reservation, "/t", first, reread(once));
    auto nodes = contents(tree);
    EXPECT_EQ(parseRecord<BlockNumbers>(nodes.at("block_numbers/all")).base, 12);
    EXPECT_EQ(parseRecord<BlockNumbers>(nodes.at("block_numbers/new")).base, 1);
    EXPECT_TRUE(nodes.contains("jobs/new"));
    for (const auto & node : tree.nodes)
        if (node.path == "detached/" + writer.epoch + "-c5")
            EXPECT_TRUE(node.references.empty());
    const auto record = parseRecord<PartRecord>(nodes.at("detached/" + writer.epoch + "-c3"));
    EXPECT_EQ(record.name, "all_10_10_0");
    EXPECT_EQ(record.own_blobs, 1);
    EXPECT_EQ(record.unconfirmed.value().status, "closed");
    EXPECT_EQ(record.unconfirmed.value().written, 100);

    /// Nobody has decided about them before this table is lost, too.
    const Recovering next{.source = root_b, .incarnation = successor, .root = "/smt", .root_id = String(32, 'f'), .shards = 16, .extensions = {}};
    const RecoveryWriter next_writer{.epoch = String(32, '3'), .author = String(32, '4'), .created = 5678, .replica = "r8"};
    const auto twice = makeRecoveredState(reread(once), next, next_writer, {});
    EXPECT_EQ(partNames(twice.state.detached), partNames(once.state.detached));
    size_t unconfirmed = 0;
    for (const auto & clone : reread(twice).records)
    {
        if (!clone.unconfirmed)
            continue;
        ++unconfirmed;
        EXPECT_EQ(clone.own_blobs, 0);
        ASSERT_EQ(clone.deps.size(), 1);
        EXPECT_EQ(clone.deps[0].incarnation, root_b);
        EXPECT_EQ(AttemptID::parse(clone.deps[0].uid).epoch, writer.epoch);
        EXPECT_EQ(clone.unconfirmed->status, clone.name == "all_10_10_0" ? "closed" : "open");
    }
    EXPECT_EQ(unconfirmed, 3);
}

TEST(SharedMergeTreeRecoveryState, UnexpectedEntries)
{
    auto check = [](auto add)
    {
        Log log;
        log.schema("create", 0);
        log.insert(epoch_a, 0, "all_0_0_0");
        log.fold();
        add(log);
        EXPECT_THROW(log.fold(), Exception);
    };
    check([](Log & log) { log.schema("create", 1); });
    check([](Log & log) { log.insert(epoch_a, 0, "all_1_1_0"); });
    check([](Log & log) { log.insert(epoch_a, 1, "all_0_0_0"); });
    /// The name fits, but it is another part.
    check([](Log & log)
    {
        auto & drop = log.fence("drop");
        drop.void_ranges.emplace_back(BlockRange{0, 0}, "all");
        drop.removed = {Log::removed("all_0_0_0", epoch_a + "-i7")};
    });
    check([](Log & log) { log.fence("forget mutation").forget_mutations = {"0000000000"}; });

    StateFold fold({}, window);
    EXPECT_THROW(fold.apply(1, Log().fence("empty")), Exception);
}

/// The formats have them already, but a server without the feature would take the rows of a patch part for ordinary ones.
TEST(SharedMergeTreeRecoveryState, LightweightUpdatesAreNotSupported)
{
    auto check = [](auto action)
    {
        try
        {
            action();
            ADD_FAILURE() << "Applied a lightweight update";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::UNKNOWN_FORMAT_VERSION) << e.message();
        }
    };
    const String name = "patch-" + epoch_a + "-all_1_1_0_5";
    const auto patch = Log::makePart(name, epoch_a + "-u0");

    Log log;
    log.schema("create", 0);
    auto state = log.fold().state;

    log.fence("update").added.emplace_back(patch, std::nullopt);
    /// An audit and the writer of the recovery can still read it.
    EXPECT_EQ(parseRecord<LogEntry>(serializeRecord(log.entries.back())).added.size(), 1);
    check([&] { log.fold(); });

    log.entries.pop_back();
    log.fence("drop").removed = {Log::removed(name, patch.uid)};
    check([&] { log.fold(); });

    state.parts.emplace_back(name, patch.uid, 0);
    state.segments = 1;
    check([&] { StateFold fold(state, window); });
}

TEST(SharedMergeTreeRecoveryState, Formats)
{
    Log log;
    log.schema("create", 0);
    log.insert(epoch_a, 0, "all_0_0_0", {"x"});
    log.insert(epoch_a, 1, "all_1_1_0", {"y"});
    auto folded = log.fold();

    Segment segment;
    for (const auto & record : folded.records)
        segment.parts.emplace_back(record, std::nullopt);
    const auto segment_text = serializeRecord(segment);
    EXPECT_EQ(serializeRecord(parseRecord<Segment>(segment_text)), segment_text);
    EXPECT_EQ(serializeRecord(parseRecord<Segment>(segment_text).parts.at(1).part), serializeRecord(segment.parts[1].part));

    const auto state = withSegment(std::move(folded));
    const auto text = serializeRecord(state);
    const String content =
        "format version: 1\nincarnation: " + root_a + "\nfeature: recovery\ngeneration: 1\nposition: 2\nid: " + epoch_a + "-i1\n"
        "metadata version: 0\nmetadata: metadata 0\ncolumns: columns 0\nnext: 0\ntoken window: 100\nsegments: 1\n"
        "partition: all\t1\npart: all_0_0_0\t" + epoch_a + "-i0\t0\npart: all_1_1_0\t" + epoch_a + "-i1\t0\n"
        "token: x\tall_0_0_0\t" + epoch_a + "-i0\t0\ntoken: y\tall_1_1_0\t" + epoch_a + "-i1\t1\n"
        "epoch: " + epoch_a + "\topen\t0\nepoch: " + creator + "\tclosed\t0\ncommitted: " + epoch_a + "-i0\ncommitted: " + epoch_a + "-i1\n";
    EXPECT_EQ(text, content + "checksum: " + sipHash128String(content) + "\nend\n");
    EXPECT_EQ(serializeRecord(parseRecord<TableState>(text)), text);
    expectNoShorterOne<TableState>(text);
    expectNoShorterOne<Segment>(segment_text);
    expectEachChangeIsNoticed<TableState>(text);
    expectEachChangeIsNoticed<Segment>(segment_text);
    /// The checksum is required here, no older version has written such an object.
    EXPECT_THROW(parseRecord<TableState>(content + "end\n"), Exception);
    /// A part without a segment, above the last block, and an insert below the mark.
    EXPECT_THROW(parseRecord<TableState>(changeContent(text, "-i1\t0\n", "-i1\t1\n")), Exception);
    EXPECT_THROW(parseRecord<TableState>(changeContent(text, "partition: all\t1", "partition: all\t0")), Exception);
    EXPECT_THROW(parseRecord<TableState>(changeContent(text, "\topen\t0", "\topen\t1")), Exception);
    /// Without the list, the recovered table would not have its features.
    EXPECT_THROW(parseRecord<TableState>(changeContent(text, "feature: recovery\n", "")), Exception);
    /// This says that a newer server can read it, whatever else the feature changes.
    try
    {
        parseRecord<TableState>(changeContent(text, "generation: 1\nposition", "feature: future\nplace"));
        FAIL() << "Accepted an unknown feature";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::UNKNOWN_FORMAT_VERSION) << e.message();
    }

    Delta delta;
    delta.from_id = log.entries[0].id;
    for (size_t i = 1; i < 3; ++i)
        delta.entries.emplace_back(i, serializeRecord(log.entries[i]));
    const auto delta_text = serializeRecord(delta);
    const auto parsed = parseRecord<Delta>(delta_text);
    EXPECT_EQ(serializeRecord(parsed), delta_text);
    EXPECT_EQ(parsed.entries.at(1).text, delta.entries[1].text);
    expectNoShorterOne<Delta>(delta_text);
    expectEachChangeIsNoticed<Delta>(delta_text);
    /// A gap.
    EXPECT_THROW(parseRecord<Delta>(changeContent(changeContent(delta_text, "to: 2", "to: 3"), "entry: 2", "entry: 3")), Exception);
}

class SharedMergeTreeRecoveryChain : public SharedMergeTreeRecoveryObjectsTest
{
protected:
    Log log;

    void SetUp() override
    {
        SharedMergeTreeRecoveryObjectsTest::SetUp();
        log.schema("create", 0);
        for (size_t i = 0; i < 9; ++i)
            log.insert(epoch_a, i, fmt::format("all_{0}_{0}_0", i), {"token" + std::to_string(i)});
    }

    /// The state after the entry `position`.
    TableState stateAt(size_t position) const
    {
        Log part = log;
        part.entries.resize(position + 1);
        return withSegment(part.fold());
    }

    String writeState(bool is_first, size_t position, char id) const
    {
        const StateName name{is_first, 1, static_cast<Int64>(position), String(32, id)};
        Log part = log;
        part.entries.resize(position + 1);
        auto folded = part.fold();
        Segment segment;
        for (const auto & record : folded.records)
            segment.parts.emplace_back(record, std::nullopt);
        if (!segment.parts.empty())
            makeObjects().write(getSegmentName(name, 0), segment);
        makeObjects().write(name.toString(), withSegment(std::move(folded)));
        return name.toString();
    }

    void writeDelta(Int64 from, Int64 to, const String & from_id = {}) const
    {
        Delta delta;
        delta.from_id = from_id.empty() ? log.entries[from].id : from_id;
        for (Int64 i = from + 1; i <= to; ++i)
            delta.entries.emplace_back(i, serializeRecord(log.entries[i]));
        makeObjects().writeOnce(getDeltaName(1, from), delta);
    }

    void start(const String & first) const { makeObjects().writeOnce(getGenerationStartName(1), GenerationStart{first, {}}); }

    void remove(const String & name) const { storage->removeObjectIfExists(StoredObject(directory->path() + "/recovery/" + root_a + "/" + name)); }

    /// One byte of the object is another one.
    void damage(const String & name) const
    {
        std::fstream file(directory->path() + "/recovery/" + root_a + "/" + name, std::ios::in | std::ios::out | std::ios::binary);
        ASSERT_TRUE(file.is_open()) << name;
        constexpr auto place = std::string_view("format version: 1\n").size();
        file.seekg(place);
        const auto byte = static_cast<char>(file.get());
        file.seekp(place);
        file.put(static_cast<char>(byte ^ 1));
        file.close();
        ASSERT_TRUE(file.good()) << name;
    }

    RecoveryChain read() const
    {
        auto chain = readRecoveryChain(makeObjects(), 1, ReadChain::UntilEnd);
        EXPECT_TRUE(chain);
        return std::move(*chain);
    }

    /// Whoever reads the chain has to come to the state at `position`.
    void expectState(size_t position) const
    {
        auto chain = read();
        EXPECT_EQ(chain.position, position);
        EXPECT_EQ(chain.id, log.entries[position].id);
        auto expected = stateAt(position);
        auto state = withSegment(std::move(chain).fold(window));
        /// Only the segments and the definition depend on the way.
        for (auto * current : {&expected, &state})
        {
            current->definition.reset();
            current->segments = 1;
            for (auto * parts : {&current->parts, &current->detached})
                for (auto & part : *parts)
                    part.segment = 0;
        }
        EXPECT_EQ(serializeRecord(state), serializeRecord(expected));
    }
};

/// It is not damaged: this version is too old for it.
TEST_F(SharedMergeTreeRecoveryChain, EntryOfALaterVersion)
{
    start(writeState(true, 0, 'd'));
    for (const size_t unknown : {1, 2})
    {
        Delta delta;
        delta.from_id = log.entries[0].id;
        for (size_t i = 1; i <= 2; ++i)
        {
            auto text = serializeRecord(log.entries[i]);
            if (i == unknown)
                text.replace(text.find("type: insert"), std::string_view("type: insert").size(), "type: later");
            delta.entries.emplace_back(i, text);
        }
        makeObjects().writeOnce(getDeltaName(1, 0), delta);
        try
        {
            read().fold(window);
            ADD_FAILURE() << "Applied an entry of an unknown type at " << unknown;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::UNKNOWN_FORMAT_VERSION) << e.message();
        }
        remove(getDeltaName(1, 0));
    }
}

class SharedMergeTreeRecoveryBase : public SharedMergeTreeRecoveryChain
{
protected:
    void SetUp() override
    {
        SharedMergeTreeRecoveryChain::SetUp();
        start(writeState(true, 0, 'd'));
        writeDelta(0, 2);
        writeDelta(2, 5);
    }

    Recovery recoveryAt(Int64 position) const { return {.generation = 1, .state = "on", .position = position, .id = log.entries[position].id, .extensions = {}}; }

    const String definition = "CREATE TABLE t (k UInt64) COMMENT 'a\nb'";

    std::optional<StateName> writeBase(Int64 position) const { return writeRecoveryBase(makeObjects(), read(), recoveryAt(position), window, definition); }

    FoldedState readState() const
    {
        return readRecoveryState(makeObjects(), TableObject{root_a, "/table", "/root", root_b, 16, 1, {}}, 1, ReadChain::UntilEnd, [] {});
    }

    void removeReplaced(Int64 own_beginning = std::numeric_limits<Int64>::max()) const
    {
        removeReplacedRecoveryObjects(makeObjects(), 1, own_beginning, [] {});
    }

    Names list(const String & prefix) const
    {
        Names result;
        for (const auto & name : makeObjects().list())
            if (name.starts_with(prefix))
                result.push_back(name);
        std::ranges::sort(result);
        return result;
    }

    /// The state at `position` with the record of each part, as recovery needs them.
    void expectEverything(size_t position) const
    {
        expectState(position);
        auto chain = read();
        const auto beginning = StateName::parse(chain.beginning);
        auto folded = std::move(chain).fold(window);
        std::map<String, String> records;
        for (const auto & record : folded.records)
            records.emplace(record.uid, serializeRecord(record));
        for (UInt64 number = 0; number < folded.state.segments; ++number)
        {
            const auto segment = makeObjects().tryRead<Segment>(getSegmentName(beginning, number));
            ASSERT_TRUE(segment);
            for (const auto & added : segment->parts)
                records.emplace(added.part.uid, serializeRecord(added.part));
        }

        Log part = log;
        part.entries.resize(position + 1);
        const auto expected = part.fold();
        ASSERT_EQ(folded.state.parts.size() + folded.state.detached.size(), expected.records.size());
        for (const auto & record : expected.records)
            EXPECT_EQ(records[record.uid], serializeRecord(record));

        const auto all = list("");
        const auto writes = storage->writes.load();
        auto recovered = readState();
        EXPECT_EQ(storage->writes, writes);
        EXPECT_EQ(list(""), all);
        EXPECT_EQ(recovered.state.segments, 0);
        ASSERT_EQ(recovered.records.size(), expected.records.size());
        for (const auto & record : recovered.records)
            EXPECT_EQ(records.at(record.uid), serializeRecord(record));
        recovered.state.definition.reset();
        EXPECT_EQ(serializeRecord(withSegment(std::move(recovered))), serializeRecord(stateAt(position)));
    }
};

/// Others can write deltas faster than one reader can follow them. Only a recovery goes on until there is no next one.
TEST_F(SharedMergeTreeRecoveryBase, DeltasThatComeMeanwhile)
{
    Int64 last = 5;
    storage->on_read = [&](const std::string & path)
    {
        if (!path.contains("/delta-") || last == 9)
            return;
        writeDelta(last, last + 1);
        ++last;
    };
    const auto chain = readRecoveryChain(makeObjects(), 1, ReadChain::Listed);
    ASSERT_TRUE(chain);
    EXPECT_EQ(chain->position, 5);
    EXPECT_EQ(chain->deltas_after_end, 2);
    EXPECT_EQ(last, 7);
    EXPECT_EQ(read().position, 9);
    storage->on_read = {};
    expectEverything(9);
}

/// The same for a new session, which compares the end of the chain with Keeper.
TEST_F(SharedMergeTreeRecoveryBase, EndWhileOthersWrite)
{
    Int64 last = 5;
    storage->on_read = [&](const std::string & path)
    {
        if (!path.contains("/delta-") || last == 9)
            return;
        writeDelta(last, last + 1);
        ++last;
    };
    const auto end = readRecoveryChainEnd(makeObjects(), 1, 2);
    ASSERT_TRUE(end);
    EXPECT_EQ(end->id, log.entries[2].id);
    EXPECT_EQ(end->entries.size(), 3);
    EXPECT_EQ(end->ends, VectorWithMemoryTracking<Int64>{5});
    EXPECT_EQ(last, 7);
}

/// Others have moved the position in Keeper after the end of the chain was read.
TEST_F(SharedMergeTreeRecoveryBase, MovedPosition)
{
    writeDelta(5, 6);
    const auto move = [&](const Recovery & now, const std::function<void(RecoveryChainEnd &)> & change = {}) -> std::optional<RecoveryChainEnd>
    {
        auto chain = readRecoveryChainEnd(makeObjects(), 1, 2);
        EXPECT_TRUE(chain);
        if (change)
            change(*chain);
        if (!moveRecoveryChainEnd(*chain, recoveryAt(2), now))
            return {};
        return chain;
    };
    const auto expect_rest = [&](const Recovery & now, const String & id, const std::vector<Int64> & numbers)
    {
        const auto chain = move(now);
        ASSERT_TRUE(chain) << now.position;
        EXPECT_EQ(chain->id, id) << now.position;
        std::vector<Int64> found;
        for (const auto & entry : chain->entries)
            found.push_back(entry.number);
        EXPECT_EQ(found, numbers) << now.position;
    };
    expect_rest(recoveryAt(2), log.entries[2].id, {3, 4, 5, 6});
    expect_rest(recoveryAt(5), log.entries[5].id, {6});
    expect_rest(recoveryAt(6), log.entries[6].id, {});
    expect_rest(recoveryAt(8), log.entries[8].id, {});

    /// Keeper has another entry at this position. The id of the chain stays, so the caller sees that they differ.
    auto other = recoveryAt(5);
    other.id = String(32, '7') + "-f0";
    expect_rest(other, log.entries[5].id, {6});
    other = recoveryAt(6);
    other.id = String(32, '7') + "-f0";
    expect_rest(other, log.entries[6].id, {});

    /// Nothing of this says that Keeper has lost something, so everything is read again.
    EXPECT_FALSE(move(recoveryAt(0)));
    EXPECT_FALSE(move(recoveryAt(4)));
    auto changed = recoveryAt(5);
    changed.generation = 2;
    EXPECT_FALSE(move(changed));
    changed = recoveryAt(5);
    changed.state = "off";
    EXPECT_FALSE(move(changed));
    /// A newer base lies above the old position, or the object there is damaged.
    EXPECT_FALSE(move(recoveryAt(5), [](RecoveryChainEnd & chain) { chain = {}; }));
    EXPECT_FALSE(move(recoveryAt(5), [](RecoveryChainEnd & chain) { chain.id = String(32, '7') + "-f0"; }));
}

/// A new base needs only the chain up to a position that Keeper has shown.
TEST_F(SharedMergeTreeRecoveryBase, FixedEnd)
{
    writeDelta(5, 7);
    VectorWithMemoryTracking<BaseCandidate> asked;
    std::function<bool()> is_due = [] { return true; };
    const auto read_for_base = [&](Int64 position, size_t max_deltas = 100)
    {
        asked.clear();
        return readRecoveryChainForBase(makeObjects(), 1, position, max_deltas, [&](const BaseCandidate & found)
        {
            asked.push_back(found);
            return is_due();
        });
    };
    const auto expect_candidate = [&](const BaseCandidate & expected)
    {
        ASSERT_FALSE(asked.empty());
        EXPECT_EQ(asked.back().beginning, expected.beginning);
        EXPECT_EQ(asked.back().end, expected.end);
        EXPECT_EQ(asked.back().deltas, expected.deltas);
        EXPECT_EQ(asked.back().deltas_after_end, expected.deltas_after_end);
    };
    const auto expect_error = [&](Int64 position, std::string_view text)
    {
        try
        {
            read_for_base(position);
            ADD_FAILURE() << "No delta ends at " << position;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
            EXPECT_TRUE(e.message().contains(text)) << e.message();
        }
    };

    /// The names are enough to know that none is needed.
    Names reads;
    storage->on_read = [&](const std::string & path) { reads.push_back(path.substr(path.rfind('/') + 1)); };
    is_due = [] { return false; };
    EXPECT_FALSE(read_for_base(5));
    expect_candidate({.beginning = 0, .end = 5, .deltas = 2, .deltas_after_end = 1});
    EXPECT_EQ(reads, Names{getGenerationStartName(1)});
    storage->on_read = {};
    is_due = [] { return true; };

    /// Not more deltas than fit into memory.
    auto chain = read_for_base(7, /*max_deltas=*/ 1);
    expect_candidate({.beginning = 0, .end = 2, .deltas = 1, .deltas_after_end = 2});
    ASSERT_TRUE(chain);
    EXPECT_EQ(chain->position, 2);
    EXPECT_EQ(chain->deltas_after_end, 2);

    expect_error(6, "none that ends at 6");
    expect_error(9, "only up to the entry 7");

    /// Somebody else is faster, and deletes what was already read.
    bool is_replaced = false;
    storage->on_read = [&](const std::string & path)
    {
        if (!path.ends_with(getDeltaName(1, 2)) || std::exchange(is_replaced, true))
            return;
        writeState(false, 2, 'a');
        remove(getDeltaName(1, 0));
    };
    chain = read_for_base(5);
    storage->on_read = {};
    EXPECT_EQ(asked.size(), 2);
    expect_candidate({.beginning = 2, .end = 5, .deltas = 1, .deltas_after_end = 1});
    ASSERT_TRUE(chain);
    EXPECT_EQ(chain->position, 5);
    EXPECT_EQ(chain->deltas.size(), 1);

    /// Keeper and the chain have gone on.
    const auto base = writeRecoveryBase(makeObjects(), std::move(*chain), recoveryAt(7), window, definition);
    ASSERT_TRUE(base);
    EXPECT_EQ(base->position, 5);
    expectEverything(7);

    /// Nothing is left to do at this position, or before it.
    for (const Int64 position : {2, 5})
    {
        EXPECT_FALSE(read_for_base(position));
        expect_candidate({.beginning = 5, .end = position, .deltas = 0, .deltas_after_end = 1});
    }
}

/// This version keeps the keys of later versions, but only as long as the state is the same.
TEST_F(SharedMergeTreeRecoveryBase, KeyOfALaterVersion)
{
    auto state = stateAt(0);
    state.extensions.emplace_back("x-about: position 0");
    makeObjects().write(StateName{true, 1, 0, String(32, 'd')}.toString(), state);
    EXPECT_EQ(read().state.extensions.size(), 1);

    const auto base = writeBase(5);
    ASSERT_TRUE(base);
    const auto written = makeObjects().tryRead<TableState>(base->toString());
    ASSERT_TRUE(written);
    EXPECT_EQ(written->position, 5);
    EXPECT_TRUE(written->extensions.empty());
}

TEST_F(SharedMergeTreeRecoveryBase, Write)
{
    /// Keeper does not have the end of the last delta yet, or nobody may write any more.
    EXPECT_THROW(writeBase(2), Exception);
    auto recovery = recoveryAt(5);
    recovery.generation = 2;
    EXPECT_THROW(writeRecoveryBase(makeObjects(), read(), recovery, window, definition), Exception);
    recovery = recoveryAt(5);
    recovery.state = "starting";
    EXPECT_THROW(writeRecoveryBase(makeObjects(), read(), recovery, window, definition), Exception);
    /// Not where a delta ends.
    auto chain = read();
    chain.deltas.back().entries.pop_back();
    EXPECT_THROW(writeRecoveryBase(makeObjects(), std::move(chain), recoveryAt(5), window, definition), Exception);
    EXPECT_TRUE(list("base-").empty());
    EXPECT_TRUE(list("segment-").empty());

    auto base = writeBase(5);
    ASSERT_TRUE(base);
    EXPECT_EQ(read().beginning, base->toString());
    EXPECT_EQ(read().state.definition, definition);
    expectEverything(5);
    /// There is nothing new.
    EXPECT_THROW(writeBase(5), Exception);

    /// The state before it stays, with everything since then.
    const auto all = list("");
    removeReplaced();
    EXPECT_EQ(list(""), all);
    expectEverything(5);

    /// The next one takes over the records of the last one, except for the ones of parts that are gone.
    auto & merge = log.append("merge", epoch_a + "-m0");
    merge.removed = {Log::removed("all_0_0_0", epoch_a + "-i0"), Log::removed("all_1_1_0", epoch_a + "-i1")};
    merge.added.emplace_back(Log::makePart("all_0_1_1", epoch_a + "-m0"), std::nullopt);
    writeDelta(5, 10);
    const auto older = std::exchange(base, writeBase(10));
    ASSERT_TRUE(base);
    removeReplaced();
    EXPECT_TRUE(list("first-").empty());
    EXPECT_EQ(list("delta-"), Names{getDeltaName(1, 5)});
    EXPECT_EQ(list("base-"), (Names{older->toString(), base->toString()}));
    EXPECT_EQ(list("segment-"), (Names{getSegmentName(*older, 0), getSegmentName(*base, 0)}));
    EXPECT_EQ(makeObjects().tryRead<Segment>(getSegmentName(*base, 0))->parts.size(), 8);
    expectEverything(10);

    /// If the newest one is damaged, somebody can take it away, and the one before it gives the same table.
    damage(base->toString());
    EXPECT_THROW(readState(), Exception);
    EXPECT_TRUE(isNeededAndDamaged(makeObjects(), 1, base->toString()));
    EXPECT_FALSE(isNeededAndDamaged(makeObjects(), 1, older->toString()));
    remove(base->toString());
    EXPECT_FALSE(isNeededAndDamaged(makeObjects(), 1, base->toString()));
    EXPECT_FALSE(isNeededAndDamaged(makeObjects(), 1, getSegmentName(*base, 0)));
    EXPECT_FALSE(isNeededAndDamaged(makeObjects(), 1, older->toString()));
    damage(getSegmentName(*older, 0));
    EXPECT_TRUE(isNeededAndDamaged(makeObjects(), 1, getSegmentName(*older, 0)));
    damage(getSegmentName(*older, 0));
    EXPECT_EQ(read().beginning, older->toString());
    expectEverything(10);
    ASSERT_TRUE(writeBase(10));
    expectEverything(10);
}

/// Requests of writers that were slower arrive after everything before the newest base was deleted.
TEST_F(SharedMergeTreeRecoveryBase, LateObjects)
{
    const auto older = writeBase(5);
    ASSERT_TRUE(older);
    writeDelta(5, 7);
    const auto base = writeBase(7);
    ASSERT_TRUE(base);
    removeReplaced();

    writeState(false, 2, 'a');
    writeDelta(2, 4);
    expectEverything(7);
    removeReplaced();
    EXPECT_EQ(list("base-"), (Names{older->toString(), base->toString()}));
    EXPECT_EQ(list("segment-"), (Names{getSegmentName(*older, 0), getSegmentName(*base, 0)}));
    EXPECT_EQ(list("delta-"), Names{getDeltaName(1, 5)});

    /// Two bases at one position: neither is deleted, because the one that comes later can be the one that counts.
    writeState(false, 7, '0');
    removeReplaced();
    EXPECT_EQ(list("base-").size(), 3);
    EXPECT_EQ(list("segment-").size(), 3);
    EXPECT_EQ(StateName::parse(read().beginning).id, String(32, '0'));
    expectEverything(7);

    /// The segments of a base that is on its way.
    writeDelta(7, 9);
    const StateName next{false, 1, 9, String(32, 'e')};
    makeObjects().write(getSegmentName(next, 0), *makeObjects().tryRead<Segment>(getSegmentName(*base, 0)));
    removeReplaced();
    EXPECT_EQ(list(getSegmentName(next, 0)).size(), 1);
}

/// Keeper can start with an older copy while two other replicas are writing bases. Then the delta at its position has to stay, otherwise the servers write
/// it again with other entries, and nobody notices that Keeper has lost the old ones.
TEST_F(SharedMergeTreeRecoveryBase, BasesOfOthersAfterTheOwnOne)
{
    writeDelta(5, 7);
    const auto own = writeState(false, 5, 'a');
    writeState(false, 7, 'b');
    writeDelta(7, 9);
    writeState(false, 9, 'c');
    const auto all = list("");

    /// The own base has replaced the first state, so nobody has a position below that one.
    removeReplaced(0);
    EXPECT_EQ(list(""), all);
    /// The next one has replaced the own one.
    removeReplaced(5);
    EXPECT_EQ(list("delta-"), (Names{getDeltaName(1, 5), getDeltaName(1, 7)}));
    EXPECT_EQ(list("base-").front(), own);
    EXPECT_TRUE(list("first-").empty());
    expectEverything(9);
    removeReplaced(7);
    EXPECT_EQ(list("delta-"), Names{getDeltaName(1, 7)});
    expectEverything(9);
}

TEST_F(SharedMergeTreeRecoveryBase, MissingSegment)
{
    auto base = writeBase(5);
    ASSERT_TRUE(base);
    writeDelta(5, 7);
    const auto segment = getSegmentName(*base, 0);

    /// Another replica writes a newer base and deletes this one, while its segments are read.
    bool is_replaced = false;
    auto chain = read();
    storage->on_read = [&](const std::string & path)
    {
        if (!path.ends_with(segment) || std::exchange(is_replaced, true))
            return;
        writeState(false, 7, 'a');
        remove(segment);
        remove(base->toString());
    };
    EXPECT_FALSE(writeRecoveryBase(makeObjects(), std::move(chain), recoveryAt(7), window, definition));
    EXPECT_TRUE(is_replaced);
    storage->on_read = {};
    EXPECT_EQ(list("base-").size(), 1);
    expectEverything(7);

    /// Without another base, it is damage. Nothing new is written, and nothing is deleted.
    writeDelta(7, 9);
    const auto damaged = getSegmentName({false, 1, 7, String(32, 'a')}, 0);
    auto records = makeObjects().tryRead<Segment>(damaged);
    ASSERT_TRUE(records);
    records->parts.pop_back();
    makeObjects().write(damaged, *records);
    EXPECT_THROW(readState(), Exception);
    EXPECT_THROW(writeBase(9), Exception);
    remove(damaged);
    EXPECT_THROW(readState(), Exception);
    EXPECT_THROW(writeBase(9), Exception);
    EXPECT_EQ(list("base-").size(), 1);
}

TEST_F(SharedMergeTreeRecoveryBase, PartWithTheRightUIDAndAnotherName)
{
    const auto base = writeBase(5);
    ASSERT_TRUE(base);
    const auto name = getSegmentName(*base, 0);
    auto segment = makeObjects().tryRead<Segment>(name);
    ASSERT_TRUE(segment);
    segment->parts.front().part.name = "all_42_42_0";
    makeObjects().write(name, *segment);
    writeDelta(5, 7);
    const auto before = list("");
    EXPECT_THROW(readState(), Exception);
    EXPECT_THROW(writeBase(7), Exception);
    EXPECT_EQ(list(""), before);
}

TEST_F(SharedMergeTreeRecoveryBase, PartInTheWrongSegment)
{
    const auto base = writeBase(5);
    ASSERT_TRUE(base);
    auto state = makeObjects().tryRead<TableState>(base->toString());
    ASSERT_TRUE(state);
    state->segments = 2;
    state->parts.front().segment = 1;
    makeObjects().write(base->toString(), *state);
    auto segment = makeObjects().tryRead<Segment>(getSegmentName(*base, 0));
    ASSERT_TRUE(segment);
    Segment other;
    other.parts.emplace_back(std::move(segment->parts.back()));
    segment->parts.pop_back();
    makeObjects().write(getSegmentName(*base, 0), *segment);
    makeObjects().write(getSegmentName(*base, 1), other);
    writeDelta(5, 7);
    EXPECT_THROW(readState(), Exception);
    EXPECT_THROW(writeBase(7), Exception);
}

TEST_F(SharedMergeTreeRecoveryBase, ReadsLiveAndDetachedParts)
{
    ASSERT_TRUE(writeBase(5));
    log.entries.resize(6);
    auto & detach = log.fence("detach");
    detach.removed = {Log::removed("all_2_2_0", epoch_a + "-i2")};
    detach.detached = {Log::makePart("all_2_2_0", epoch_a + "-c0")};
    detach.void_ranges.emplace_back(BlockRange{2, 2}, "all");
    writeDelta(5, 6);
    expectEverything(6);
    ASSERT_TRUE(writeBase(6));
    removeReplaced();
    expectEverything(6);
    auto state = readState();
    EXPECT_EQ(state.state.parts.size(), 4);
    ASSERT_EQ(state.state.detached.size(), 1);
    EXPECT_EQ(state.state.detached.front().uid, epoch_a + "-c0");
}

TEST_F(SharedMergeTreeRecoveryBase, ReadsANewerBaseIfReplaced)
{
    const auto base = writeBase(5);
    ASSERT_TRUE(base);
    writeDelta(5, 7);
    const auto name = getSegmentName(*base, 0);
    bool replaced_base = false;
    storage->on_read = [&](const std::string & path)
    {
        if (!path.ends_with(name) || std::exchange(replaced_base, true))
            return;
        writeState(false, 7, 'a');
        remove(name);
        remove(base->toString());
    };
    EXPECT_EQ(readState().records.size(), 7);
    EXPECT_TRUE(replaced_base);
    storage->on_read = {};
    expectEverything(7);
}

TEST_F(SharedMergeTreeRecoveryBase, RefusesAnIncompleteOrForeignState)
{
    const auto objects = makeObjects();
    const TableObject table{root_b, "/table", "/root", root_a, 16, 1, {}};
    EXPECT_THROW(readRecoveryState(objects, table, 1, ReadChain::UntilEnd, [] {}), Exception);
    remove(getDeltaName(1, 0));
    EXPECT_THROW(readState(), Exception);
    remove(getGenerationStartName(1));
    EXPECT_THROW(readState(), Exception);
}

/// Somebody has begun to recover the table, or the emergency brake is on.
TEST_F(SharedMergeTreeRecoveryBase, NothingIsDeleted)
{
    ASSERT_TRUE(writeBase(5));
    writeDelta(5, 7);
    ASSERT_TRUE(writeBase(7));
    const auto all = list("");
    EXPECT_THROW(
        removeReplacedRecoveryObjects(makeObjects(), 1, 7, [] { throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "closed"); }), Exception);
    EXPECT_EQ(list(""), all);

    setObjectDeletionEnabled(false);
    SCOPE_EXIT(setObjectDeletionEnabled(true));
    removeReplaced();
    EXPECT_EQ(list(""), all);
}

/// They are read in parallel.
TEST_F(SharedMergeTreeRecoveryChain, ManyDeltas)
{
    getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    start(writeState(true, 0, 'd'));
    for (Int64 i = 0; i < 9; ++i)
        writeDelta(i, i + 1);
    expectState(9);
    remove(getDeltaName(1, 4));
    EXPECT_THROW(read(), Exception);
}

/// Who writes the next delta: the first one whose time is over.
TEST(SharedMergeTreeRecovery, WaitForTheNextDelta)
{
    constexpr UInt64 period = 30'000;
    const auto get = [](bool is_change, bool is_last_writer, bool is_alone = false, UInt64 hash = 0)
    {
        return SharedMergeTreeRecovery::getWaitMs(period, is_change, is_last_writer, is_alone, hash);
    };
    EXPECT_EQ(get(false, true), period);
    EXPECT_EQ(get(false, true, true), period);
    EXPECT_EQ(get(false, false, false, 12'345), period + 10'000);
    /// Another one is always earlier than the last writer, and never later than it would have been.
    for (const auto hash : {UInt64(0), UInt64(9'999), UInt64(10'000), std::numeric_limits<UInt64>::max()})
    {
        EXPECT_GE(get(true, false, false, hash), 20'000);
        EXPECT_LT(get(true, false, false, hash), period);
    }
    EXPECT_NE(get(true, false, false, 1), get(true, false, false, 2));
    EXPECT_EQ(get(true, true), period + 10'000);
    /// Nobody else has come the last time.
    EXPECT_EQ(get(true, true, true), period);
    /// The shortest period.
    EXPECT_EQ(SharedMergeTreeRecovery::getWaitMs(1, true, false, false, 7), 0);
}

/// Two servers must not give all their tables to each other.
TEST(SharedMergeTreeRecovery, HalfOfTheWritersChange)
{
    size_t changes = 0;
    size_t changes_again = 0;
    for (size_t i = 0; i < 1000; ++i)
    {
        const auto incarnation = fmt::format("{:032x}", i);
        for (Int32 version = 1; version < 20; ++version)
            EXPECT_FALSE(SharedMergeTreeRecovery::isChangeOfWriter(incarnation, version));
        const bool is_change = SharedMergeTreeRecovery::isChangeOfWriter(incarnation, 20);
        changes += is_change;
        changes_again += is_change && SharedMergeTreeRecovery::isChangeOfWriter(incarnation, 40);
    }
    EXPECT_GT(changes, 400);
    EXPECT_LT(changes, 600);
    EXPECT_GT(changes_again, 150);
    EXPECT_LT(changes_again, 350);
}

/// The listing has gone past the place of a delta when it is written, and then comes to the next one.
TEST_F(SharedMergeTreeRecoveryChain, DeltaThatTheListingHasMissed)
{
    start(writeState(true, 0, 'd'));
    writeDelta(0, 2);
    writeDelta(5, 7);
    bool is_written = false;
    /// The second one shows that the delta is missing, and the third one decides.
    storage->on_list = [&, before = storage->lists](size_t number)
    {
        if (number == before + 3 && !std::exchange(is_written, true))
            writeDelta(2, 5);
    };
    expectState(7);
    EXPECT_TRUE(is_written);
    storage->on_list = {};
}

TEST_F(SharedMergeTreeRecoveryChain, FromDeltaToDelta)
{
    EXPECT_FALSE(readRecoveryChain(makeObjects(), 1, ReadChain::UntilEnd));
    writeState(true, 3, 'e');
    const auto first = writeState(true, 0, 'd');
    /// Candidates never count by themselves.
    EXPECT_FALSE(readRecoveryChain(makeObjects(), 1, ReadChain::UntilEnd));
    start(first);
    expectState(0);
    writeDelta(0, 2);
    writeDelta(2, 3);
    writeDelta(3, 7);
    expectState(7);
    EXPECT_EQ(read().beginning, first);
}

/// What Keeper has to show, if it knows that the object storage has everything up to `position`.
TEST_F(SharedMergeTreeRecoveryChain, End)
{
    EXPECT_FALSE(readRecoveryChainEnd(makeObjects(), 1, 0));
    const auto first = writeState(true, 0, 'd');
    start(first);

    auto expect_end = [&](Int64 position, Int64 last)
    {
        const auto end = readRecoveryChainEnd(makeObjects(), 1, position);
        ASSERT_TRUE(end);
        EXPECT_EQ(end->id, log.entries[position].id);
        ASSERT_EQ(end->entries.size(), last - position);
        for (Int64 i = position; i < last; ++i)
        {
            EXPECT_EQ(end->entries[i - position].number, i + 1);
            EXPECT_EQ(end->entries[i - position].text, serializeRecord(log.entries[i + 1]));
        }
    };
    auto expect_nothing = [&](Int64 position)
    {
        const auto end = readRecoveryChainEnd(makeObjects(), 1, position);
        ASSERT_TRUE(end);
        EXPECT_TRUE(end->id.empty());
        EXPECT_TRUE(end->entries.empty());
    };

    expect_end(0, 0);
    writeDelta(0, 2);
    writeDelta(2, 5);
    writeDelta(5, 6);
    expect_end(0, 6);
    expect_end(2, 6);
    expect_end(5, 6);
    expect_end(6, 6);
    /// Not the end of a delta.
    expect_nothing(4);
    /// The newest delta is gone. That is no fault of Keeper.
    EXPECT_THROW(readRecoveryChainEnd(makeObjects(), 1, 7), Exception);

    /// A Keeper with an older position than the newest base has lost something, also if the deltas are still there.
    writeState(false, 5, 'b');
    expect_nothing(2);
    remove(first);
    remove(getDeltaName(1, 0));
    remove(getDeltaName(1, 2));
    expect_end(5, 6);
    expect_end(6, 6);
    /// A delayed request writes a deleted delta again.
    writeDelta(2, 9);
    expect_end(5, 6);

    /// A base replaces the deltas while they are read.
    size_t lists = 0;
    storage->on_list = [&](size_t)
    {
        if (++lists != 2)
            return;
        writeState(false, 6, 'a');
        remove(getDeltaName(1, 5));
        writeDelta(6, 8);
    };
    expect_end(6, 8);
    storage->on_list = {};

    writeDelta(8, 9, String(32, '7') + "-f0");
    EXPECT_THROW(readRecoveryChainEnd(makeObjects(), 1, 6), Exception);
    remove(getDeltaName(1, 6));
    EXPECT_THROW(readRecoveryChainEnd(makeObjects(), 1, 6), Exception);
}

/// The object that ends at the position of Keeper is damaged. Its name still proves that the chain goes that far, so a healthy table can go on.
TEST_F(SharedMergeTreeRecoveryChain, DamagedEnd)
{
    start(writeState(true, 0, 'd'));
    writeDelta(0, 2);
    writeDelta(2, 5);
    const auto delta = getDeltaName(1, 2);
    damage(delta);
    auto read_end = [&](Int64 position)
    {
        auto end = readRecoveryChainEnd(makeObjects(), 1, position);
        EXPECT_TRUE(end);
        return std::move(*end);
    };
    auto expect_damaged_end = [&](const String & name, const String & id, size_t entries)
    {
        const auto end = read_end(5);
        ASSERT_TRUE(end.damaged);
        EXPECT_EQ(end.damaged->name, name);
        EXPECT_TRUE(end.damaged->error.contains(name));
        EXPECT_EQ(end.id, id);
        EXPECT_EQ(end.entries.size(), entries);
    };

    expect_damaged_end(delta, "", 0);
    EXPECT_TRUE(isNeededAndDamaged(makeObjects(), 1, delta));
    EXPECT_FALSE(isNeededAndDamaged(makeObjects(), 1, getDeltaName(1, 0)));

    /// The next delta says with which entry it ends. The caller compares that with Keeper.
    writeDelta(5, 7);
    expect_damaged_end(delta, log.entries[5].id, 2);
    EXPECT_FALSE(read_end(7).damaged);
    remove(getDeltaName(1, 5));
    const auto other = String(32, '7') + "-f0";
    writeDelta(5, 7, other);
    expect_damaged_end(delta, other, 2);
    remove(getDeltaName(1, 5));

    /// If Keeper only knows that the chain goes to its beginning, it can have lost what is in it.
    try
    {
        readRecoveryChainEnd(makeObjects(), 1, 2);
        ADD_FAILURE() << "Accepted a damaged delta that Keeper does not know";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
        EXPECT_TRUE(e.message().contains("only up to the entry 2")) << e.message();
    }

    /// The same with a state.
    const auto base = writeState(false, 5, 'b');
    EXPECT_FALSE(read_end(5).damaged);
    EXPECT_FALSE(isNeededAndDamaged(makeObjects(), 1, delta));
    damage(base);
    expect_damaged_end(base, "", 0);
    EXPECT_TRUE(isNeededAndDamaged(makeObjects(), 1, base));
    /// There is nothing up to this position, whatever is in the state.
    EXPECT_THROW(read_end(6), Exception);
    remove(base);

    /// It can also be another bucket if an object is missing.
    remove(delta);
    EXPECT_THROW(read_end(5), Exception);
    EXPECT_TRUE(isNeededAndDamaged(makeObjects(), 1, delta));
}

TEST_F(SharedMergeTreeRecoveryChain, NewestBase)
{
    const auto first = writeState(true, 0, 'd');
    start(first);
    writeDelta(0, 2);
    writeDelta(2, 5);
    writeDelta(5, 6);
    writeState(false, 2, 'a');
    const auto base = writeState(false, 5, 'b');
    writeState(false, 5, 'c');
    EXPECT_EQ(read().beginning, base);
    expectState(6);

    /// Somebody has left a copy under another name. The error has to say which object that is.
    const auto copy = base + ".damaged";
    std::ofstream(directory->path() + "/recovery/" + root_a + "/" + copy) << "x";
    try
    {
        read();
        ADD_FAILURE() << "There is a base with an unknown name";
    }
    catch (const Exception & e)
    {
        EXPECT_NE(e.message().find(copy), String::npos) << e.message();
    }
    remove(copy);

    /// Everything before it can be deleted.
    remove(first);
    remove(getDeltaName(1, 0));
    remove(getDeltaName(1, 2));
    expectState(6);

    /// A delayed request writes a deleted delta again. Its writer had read the log earlier or later than the one that was faster.
    writeDelta(2, 4);
    expectState(6);
    remove(getDeltaName(1, 2));
    writeDelta(2, 9);
    expectState(6);
}

TEST_F(SharedMergeTreeRecoveryChain, ReplacedWhileReading)
{
    const auto first = writeState(true, 0, 'd');
    start(first);
    writeDelta(0, 2);
    writeDelta(2, 5);
    /// Between the first list and the second one, a base replaces everything, and a deleted delta comes back with an earlier end.
    storage->on_list = [&](size_t number)
    {
        if (number != 1)
            return;
        writeState(false, 5, 'b');
        remove(getDeltaName(1, 0));
        writeDelta(0, 1);
    };
    expectState(5);
    EXPECT_GE(storage->lists, 2);

    /// The end moves on after it was reached.
    storage->lists = 0;
    storage->on_list = [&](size_t number)
    {
        if (number == 2)
            writeDelta(5, 8);
    };
    expectState(8);
}

TEST_F(SharedMergeTreeRecoveryChain, DeletedBetweenTwoRequests)
{
    String victim;
    std::function<void()> replace;
    storage->on_read = [&](const std::string & path)
    {
        if (!victim.empty() && path.ends_with(victim))
        {
            victim.clear();
            replace();
        }
    };

    const auto first = writeState(true, 0, 'd');
    start(first);
    writeDelta(0, 2);
    writeDelta(2, 5);
    victim = first;
    replace = [&]
    {
        writeState(false, 5, 'b');
        remove(first);
        remove(getDeltaName(1, 0));
        remove(getDeltaName(1, 2));
    };
    expectState(5);
    EXPECT_TRUE(victim.empty());

    writeDelta(5, 6);
    writeDelta(6, 8);
    victim = getDeltaName(1, 5);
    replace = [&]
    {
        writeState(false, 8, 'c');
        remove(getDeltaName(1, 5));
        remove(getDeltaName(1, 6));
    };
    expectState(8);
    EXPECT_TRUE(victim.empty());
}

TEST_F(SharedMergeTreeRecoveryChain, SizeOfWhatWasRead)
{
    const auto first = writeState(true, 3, 'd');
    for (const bool is_expected : {false, true})
    {
        storage->cut_last_line = true;
        try
        {
            makeObjects().tryRead<TableState>(first, is_expected);
            FAIL();
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CANNOT_READ_ALL_DATA) << e.message();
        }
        storage->cut_last_line = false;
        EXPECT_TRUE(makeObjects().tryRead<TableState>(first, is_expected));
    }

    /// A delayed writer creates a deleted delta again, with an earlier end.
    writeDelta(3, 7);
    bool is_replaced = false;
    storage->on_read = [&](const std::string &)
    {
        if (std::exchange(is_replaced, true))
            return;
        remove(getDeltaName(1, 3));
        writeDelta(3, 5);
    };
    const auto delta = makeObjects().tryRead<Delta>(getDeltaName(1, 3));
    ASSERT_TRUE(delta);
    EXPECT_EQ(delta->entries.back().number, 5);
}

TEST_F(SharedMergeTreeRecoveryChain, Damaged)
{
    const auto first = writeState(true, 0, 'd');
    start(first);
    writeDelta(0, 2);
    writeDelta(2, 5);
    writeDelta(5, 7);

    remove(getDeltaName(1, 2));
    EXPECT_THROW(read(), Exception);

    /// It begins where the chain has arrived, but after another entry.
    writeDelta(2, 5, log.entries[3].id);
    EXPECT_THROW(read(), Exception);

    remove(getDeltaName(1, 2));
    writeDelta(2, 5);
    expectState(7);
    remove(first);
    EXPECT_THROW(read(), Exception);
}

}
}
