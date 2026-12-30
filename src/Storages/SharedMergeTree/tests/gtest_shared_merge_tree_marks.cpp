#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/SharedThreadPools.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMarks.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/filesystemHelpers.h>

#include <gtest/gtest.h>

#include <filesystem>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB::SharedMergeTree
{
namespace
{

using Age = SharedMergeTreeMarks::Age;

class SharedMergeTreeMarksTest : public ::testing::Test
{
protected:
    zkutil::ZooKeeper::Ptr zk
        = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::make_unique<Coordination::TestKeeper>(zkutil::ZooKeeperArgs{}));
    std::unique_ptr<Poco::TemporaryFile> directory;
    std::unique_ptr<SharedMergeTreeRecoveryObjects> objects;
    /// Two servers.
    SharedMergeTreeMarks a{"/smt", "test", "data/"};
    SharedMergeTreeMarks b{"/smt", "test", "data/"};

    void SetUp() override
    {
        getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
        directory = createTemporaryFile(std::filesystem::temp_directory_path());
        std::filesystem::create_directories(directory->path());
        objects = std::make_unique<SharedMergeTreeRecoveryObjects>(
            std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test", directory->path(), /*read_only_=*/ false)),
            directory->path() + "/", ReadSettings{}, WriteSettings{});
    }

    AnnouncedMark announced() const { return parseRecord<AnnouncedMark>(zk->get(a.getPath())); }
    void announce(const AnnouncedMark & mark) const { zk->set(a.getPath(), serializeRecord(mark)); }

    /// The next one, but its server dies before it writes the object.
    AnnouncedMark announceNext(char digit) const
    {
        const auto last = announced();
        const AnnouncedMark next{.number = last.number + 1, .id = String(32, digit), .previous_id = last.id, .extensions = {}};
        announce(next);
        return next;
    }

    Age compare() const
    {
        const auto result = a.compare(*zk, *objects);
        EXPECT_EQ(result.reason.empty(), result.age == Age::Current);
        return result.age;
    }

    void expectOlderAtWrite(SharedMergeTreeMarks & marks) const
    {
        try
        {
            marks.write(*zk, *objects);
            FAIL() << "An older Keeper has written a mark";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
        }
    }
};

TEST_F(SharedMergeTreeMarksTest, ServersTakeTurns)
{
    EXPECT_EQ(compare(), Age::Unknown);
    a.write(*zk, *objects);
    EXPECT_EQ(compare(), Age::Current);
    for (size_t i = 0; i < 3; ++i)
    {
        b.write(*zk, *objects);
        a.write(*zk, *objects);
        a.write(*zk, *objects);
        EXPECT_EQ(compare(), Age::Current);
    }
    EXPECT_EQ(announced().number, 10);
    EXPECT_EQ(objects->list().size(), 10);
    EXPECT_EQ(objects->tryRead<Mark>(getMarkName(9))->id, announced().previous_id);
}

TEST_F(SharedMergeTreeMarksTest, OlderCopyOfKeeper)
{
    a.write(*zk, *objects);
    a.write(*zk, *objects);
    const auto copy = announced();
    b.write(*zk, *objects);
    /// Only the last mark is missing.
    announce(copy);
    EXPECT_EQ(compare(), Age::Older);

    /// The same number again. It stays wrong, also for a server that has not seen the first time.
    expectOlderAtWrite(a);
    EXPECT_EQ(announced().number, 3);
    EXPECT_EQ(compare(), Age::Older);
    expectOlderAtWrite(b);

    zk->remove(a.getPath());
    EXPECT_EQ(compare(), Age::Older);
}

/// The marks that this copy announces again are deleted already, but not the newest one.
TEST_F(SharedMergeTreeMarksTest, OlderCopyAfterMarksAreDeleted)
{
    a.write(*zk, *objects);
    const auto copy = announced();
    for (size_t i = 0; i < 5; ++i)
        a.write(*zk, *objects);
    ASSERT_TRUE(objects->remove({getMarkName(1), getMarkName(2), getMarkName(3), getMarkName(4), getMarkName(5)}));
    announce(copy);
    for (size_t number = 2; number < 6; ++number)
    {
        b.write(*zk, *objects);
        EXPECT_EQ(announced().number, number);
        EXPECT_EQ(compare(), Age::Older);
    }
    expectOlderAtWrite(b);
    EXPECT_EQ(compare(), Age::Older);
}

TEST_F(SharedMergeTreeMarksTest, DeathBetweenKeeperAndObject)
{
    a.write(*zk, *objects);
    const auto unwritten = announceNext('c');
    EXPECT_EQ(compare(), Age::Current);

    /// The next one writes it first.
    b.write(*zk, *objects);
    EXPECT_EQ(objects->tryRead<Mark>(getMarkName(unwritten.number))->id, unwritten.id);
    EXPECT_EQ(announced().number, 3);
    EXPECT_EQ(compare(), Age::Current);
}

/// Keeper has gone on while a slow server listed the marks.
TEST_F(SharedMergeTreeMarksTest, SlowServer)
{
    a.write(*zk, *objects);
    announceNext('c');
    announceNext('d');
    EXPECT_EQ(compare(), Age::Unknown);
}

TEST_F(SharedMergeTreeMarksTest, WithoutRoot)
{
    zk->removeRecursive("/smt");
    a.write(*zk, *objects);
    EXPECT_FALSE(zk->exists("/smt"));
    EXPECT_TRUE(objects->list().empty());
}

TEST_F(SharedMergeTreeMarksTest, Names)
{
    EXPECT_EQ(getMarkName(1), "mark-00000000000000000001");
    EXPECT_EQ(tryParseMarkName("mark-00000000000000000012"), 12);
    for (const auto * name : {"mark-1", "mark-00000000000000000000", "mark-0000000000000000000a", "alive", "marks-0000000000000000001"})
        EXPECT_FALSE(tryParseMarkName(name));
    /// Each place has its own sequence. The end of the bucket is clear.
    const SharedMergeTreeMarks other("/smt", "tes", "tdata/");
    EXPECT_NE(other.getPath(), a.getPath());
}

}
}
