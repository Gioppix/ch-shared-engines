#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <thread>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int NETWORK_ERROR;
    extern const int SUPPORT_IS_DISABLED;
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

    std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object, WriteMode mode, std::optional<ObjectAttributes> attributes, size_t buf_size, const WriteSettings & settings) override
    {
        EXPECT_TRUE(settings.object_storage_write_in_one_request);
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

    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override
    {
        if (fail_reads)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot read");
        return LocalObjectStorage::tryGetObjectMetadata(path, with_tags);
    }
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

    storage->failure = Failure::IgnoreCondition;
    EXPECT_EQ(check(), ErrorCodes::SUPPORT_IS_DISABLED);

    /// An error of the second write is no refusal.
    storage->failure = Failure::LostRequest;
    storage->failing_write = 2;
    EXPECT_EQ(check(), ErrorCodes::NETWORK_ERROR);
}

TEST(SharedMergeTreeRecoveryRecords, RoundTrip)
{
    auto check = [](const auto & record, std::string_view text)
    {
        EXPECT_EQ(serializeRecord(record), text);
        EXPECT_EQ(parseRecord<std::remove_cvref_t<decltype(record)>>(text), record);
    };
    check(GenerationEnd{"closed", {}}, "format version: 1\ndecision: closed\n");
    check(GenerationStart{candidate, {}}, "format version: 1\nfirst: " + candidate + "\n");
    check(dropped, "format version: 1\ndecision: dropped\nroot id: " + root_a + "\n");
    check(replaced, "format version: 1\ndecision: successor\nroot id: " + root_b + "\nsuccessor: " + successor + "\n");
    check(Predecessors{{{root_a, root_b, 16}, {root_b, root_b, 1}}, {}},
        "format version: 1\npredecessor: " + root_a + "\t" + root_b + "\t16\npredecessor: " + root_b + "\t" + root_b + "\t1\n");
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
    expectDamaged<Predecessors>("");
    const String line = "predecessor: " + root_a + "\t" + root_b + "\t16\n";
    expectDamaged<Predecessors>(line + line);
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

}
}
