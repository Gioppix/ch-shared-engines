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

    /// Keeper has the same data in a new session, or an older copy.
    void startSession(const std::optional<AnnouncedMark> & copy)
    {
        zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::make_unique<Coordination::TestKeeper>(zkutil::ZooKeeperArgs{}));
        SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
        if (!copy)
            return;
        zk->createAncestors(a.getPath());
        zk->create(a.getPath(), serializeRecord(*copy), zkutil::CreateMode::Persistent);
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

    Age compare()
    {
        const auto result = a.compare(zk, *objects);
        EXPECT_EQ(result.reason.empty(), result.age == Age::Current);
        return result.age;
    }

    void expectOlderAtWrite(SharedMergeTreeMarks & marks) const
    {
        EXPECT_TRUE(marks.write(zk, *objects)) << "An older Keeper has written a mark";
    }
};

TEST_F(SharedMergeTreeMarksTest, ServersTakeTurns)
{
    EXPECT_EQ(compare(), Age::NoMarks);
    EXPECT_FALSE(a.areAnnounced(*zk));
    a.write(zk, *objects);
    EXPECT_TRUE(a.areAnnounced(*zk));
    EXPECT_EQ(compare(), Age::Current);
    for (size_t i = 0; i < 3; ++i)
    {
        b.write(zk, *objects);
        a.write(zk, *objects);
        a.write(zk, *objects);
        EXPECT_EQ(compare(), Age::Current);
    }
    EXPECT_EQ(announced().number, 10);
    EXPECT_EQ(objects->list().size(), 10);
    EXPECT_EQ(objects->tryRead<Mark>(getMarkName(9))->id, announced().previous_id);
}

TEST_F(SharedMergeTreeMarksTest, OlderCopyOfKeeper)
{
    a.write(zk, *objects);
    a.write(zk, *objects);
    const auto copy = announced();
    b.write(zk, *objects);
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
    a.write(zk, *objects);
    const auto copy = announced();
    for (size_t i = 0; i < 5; ++i)
        a.write(zk, *objects);
    ASSERT_TRUE(objects->remove({getMarkName(1), getMarkName(2), getMarkName(3), getMarkName(4), getMarkName(5)}));
    announce(copy);
    for (size_t number = 2; number < 6; ++number)
    {
        b.write(zk, *objects);
        EXPECT_EQ(announced().number, number);
        EXPECT_EQ(compare(), Age::Older);
    }
    expectOlderAtWrite(b);
    EXPECT_EQ(compare(), Age::Older);
}

TEST_F(SharedMergeTreeMarksTest, DeathBetweenKeeperAndObject)
{
    a.write(zk, *objects);
    const auto unwritten = announceNext('c');
    EXPECT_EQ(compare(), Age::Current);

    /// The next one writes it first.
    b.write(zk, *objects);
    EXPECT_EQ(objects->tryRead<Mark>(getMarkName(unwritten.number))->id, unwritten.id);
    EXPECT_EQ(announced().number, 3);
    EXPECT_EQ(compare(), Age::Current);
}

/// Keeper has gone on while a slow server listed the marks.
TEST_F(SharedMergeTreeMarksTest, SlowServer)
{
    a.write(zk, *objects);
    announceNext('c');
    announceNext('d');
    EXPECT_EQ(compare(), Age::Unknown);
}

/// A mark from an earlier session proves nothing: a later one can still be on its way to the object storage.
TEST_F(SharedMergeTreeMarksTest, NewSession)
{
    a.write(zk, *objects);
    a.write(zk, *objects);
    startSession(announced());
    EXPECT_EQ(compare(), Age::Unknown);
    /// Another server of the same Keeper is enough.
    b.write(zk, *objects);
    EXPECT_EQ(compare(), Age::Current);

    /// The first look is the one of the writer.
    startSession(announced());
    a.write(zk, *objects);
    EXPECT_EQ(compare(), Age::Current);
}

/// First the wrong copy of Keeper is started. The last mark of the right one arrives after that.
TEST_F(SharedMergeTreeMarksTest, LateMark)
{
    a.write(zk, *objects);
    const auto copy = announced();
    const auto late = announceNext('c');
    startSession(copy);
    EXPECT_EQ(compare(), Age::Unknown);
    ASSERT_EQ(objects->writeOnce(getMarkName(late.number), Mark{late.id, {}}).id, late.id);
    EXPECT_EQ(compare(), Age::Older);
    expectOlderAtWrite(a);
}

TEST_F(SharedMergeTreeMarksTest, OnlyOneSideHasMarks)
{
    const AnnouncedMark lost{.number = 50, .id = String(32, 'd'), .previous_id = String(32, 'c'), .extensions = {}};
    startSession(lost);
    /// This is not a place without marks.
    EXPECT_EQ(compare(), Age::Unknown);

    ASSERT_EQ(objects->writeOnce(getMarkName(50), Mark{lost.id, {}}).id, lost.id);
    startSession({});
    EXPECT_EQ(compare(), Age::Older);
}

TEST_F(SharedMergeTreeMarksTest, Statements)
{
    size_t looks = 0;
    auto check = [&] { ++looks; };
    /// A table without recovery does not begin with marks.
    EXPECT_EQ(a.compareAtOnce(zk, *objects, /*has_to_begin=*/ false, check).age, Age::NoMarks);
    EXPECT_FALSE(a.areAnnounced(*zk));
    EXPECT_EQ(a.compareAtOnce(zk, *objects, /*has_to_begin=*/ true, check).age, Age::Current);
    EXPECT_EQ(announced().number, 1);
    /// The proof counts for the session.
    EXPECT_EQ(a.compareAtOnce(zk, *objects, /*has_to_begin=*/ true, check).age, Age::Current);
    EXPECT_EQ(announced().number, 1);

    const auto copy = announced();
    startSession(copy);
    EXPECT_EQ(a.compareAtOnce(zk, *objects, /*has_to_begin=*/ false, check).age, Age::Current);
    EXPECT_EQ(announced().number, 2);

    /// Another server has died before it has written the object.
    announceNext('c');
    announceNext('d');
    startSession(announced());
    EXPECT_EQ(a.compareAtOnce(zk, *objects, /*has_to_begin=*/ false, check).age, Age::Current);

    startSession(copy);
    looks = 0;
    EXPECT_EQ(a.compareAtOnce(zk, *objects, /*has_to_begin=*/ true, check).age, Age::Older);
    EXPECT_EQ(looks, 0);
}

TEST_F(SharedMergeTreeMarksTest, AnswerCountsForSomeTime)
{
    a.write(zk, *objects);
    const auto copy = announced();
    EXPECT_EQ(a.compareSometimes(zk, *objects).age, Age::Current);
    b.write(zk, *objects);
    announce(copy);
    EXPECT_EQ(a.compareSometimes(zk, *objects).age, Age::Current);
    EXPECT_EQ(compare(), Age::Older);
    EXPECT_EQ(a.compareSometimes(zk, *objects).age, Age::Older);
    /// But not in another session.
    b.write(zk, *objects);
    startSession(announced());
    EXPECT_NE(a.compareSometimes(zk, *objects).age, Age::Current);
}

TEST_F(SharedMergeTreeMarksTest, OldMarks)
{
    for (size_t i = 0; i < 35; ++i)
        a.write(zk, *objects);
    EXPECT_EQ(objects->list().size(), 35);
    ASSERT_EQ(compare(), Age::Current);
    a.removeOld(*objects);
    EXPECT_EQ(objects->list().size(), 10);
    EXPECT_EQ(compare(), Age::Current);
    EXPECT_TRUE(objects->tryRead<Mark>(getMarkName(26)));
    /// Numbers that were deleted can be written again, but they are not the newest ones.
    startSession(AnnouncedMark{.number = 3, .id = String(32, 'c'), .previous_id = String(32, 'd'), .extensions = {}});
    EXPECT_FALSE(a.write(zk, *objects));
    EXPECT_EQ(compare(), Age::Older);
}

TEST_F(SharedMergeTreeMarksTest, Obstacles)
{
    auto has_obstacle = [](Age age, bool has_recovery)
    {
        return SharedMergeTreeMarks::findObstacle({.age = age, .reason = "reason", .time = {}}, has_recovery).has_value();
    };
    for (const bool has_recovery : {false, true})
    {
        EXPECT_FALSE(has_obstacle(Age::Current, has_recovery));
        EXPECT_TRUE(has_obstacle(Age::Older, has_recovery));
        EXPECT_TRUE(has_obstacle(Age::Unknown, has_recovery));
        EXPECT_EQ(has_obstacle(Age::NoMarks, has_recovery), has_recovery);
    }
}

TEST_F(SharedMergeTreeMarksTest, WithoutRoot)
{
    zk->removeRecursive("/smt");
    a.write(zk, *objects);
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
