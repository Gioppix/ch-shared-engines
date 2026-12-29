#include <Storages/SharedMergeTree/SharedMergeTreeAttempts.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>
#include <Common/Exception.h>

#include <gtest/gtest.h>


namespace DB
{

class SharedMergeTreePartDirectoriesTest : public ::testing::Test
{
protected:
    using WriterPtr = SharedMergeTreePartDirectories::WriterPtr;

    static WriterPtr makeWriter(UInt64 counter)
    {
        auto writer = std::make_shared<SharedMergeTreePartDirectories::Writer>();
        writer->id.epoch = String(32, 'a');
        writer->id.kind = 'm';
        writer->id.counter = counter;
        writer->incarnation = String(32, 'b');
        writer->shards = 256;
        return writer;
    }

    bool tryAdd(const WriterPtr & writer, const Strings & names = {"tmp_merge_1_0_1_1"}) { return directories.tryAdd(names, writer); }
    void remove(const WriterPtr & writer, const Strings & names = {"tmp_merge_1_0_1_1"}) { directories.remove(names, writer); }
    size_t getNumberOfKeys(const WriterPtr & writer) const { return directories.getKeys(*writer).size(); }

    SharedMergeTreePartDirectories directories{"store/table/", "prefix/"};
};

TEST_F(SharedMergeTreePartDirectoriesTest, OldAttemptKeepsDirectoryOfNewOne)
{
    const std::string path = "store/table/tmp_merge_1_0_1_1/data.bin";
    const auto first = makeWriter(1);
    const auto second = makeWriter(2);
    ASSERT_TRUE(tryAdd(first));
    EXPECT_FALSE(tryAdd(second));
    directories.createKey(path);

    /// The first merge is discarded, and the second one begins before the first attempt is destroyed.
    remove(first);
    ASSERT_TRUE(tryAdd(second));
    remove(first);

    directories.createKey(path);
    EXPECT_EQ(getNumberOfKeys(first), 1);
    EXPECT_EQ(getNumberOfKeys(second), 1);
    EXPECT_FALSE(tryAdd(first));
    remove(second);
    EXPECT_TRUE(tryAdd(first));
}

/// Only the entry of a merge keeps the next one out of its directory. Otherwise a file of one could get a key of the other.
TEST_F(SharedMergeTreePartDirectoriesTest, MergeOfNewEpochWaitsForStoppedOne)
{
    const auto first = makeWriter(1);
    const auto second = makeWriter(2);
    const auto third = makeWriter(3);

    /// 1. The first merge is discarded, the second one begins, and then the first attempt is destroyed.
    ASSERT_TRUE(tryAdd(first));
    remove(first);
    ASSERT_TRUE(tryAdd(second));
    remove(first);

    /// 2. The epoch ends. The second merge is told to stop, but it still runs when a merge of the new epoch selects the same parts.
    EXPECT_FALSE(tryAdd(third));

    /// 3. The second merge creates one more file before it stops.
    directories.createKey("store/table/tmp_merge_1_0_1_1/data.bin");
    EXPECT_EQ(getNumberOfKeys(second), 1);
    EXPECT_EQ(getNumberOfKeys(third), 0);
}

/// A mutation uses three: for the new part, for an empty one, and for a clone.
TEST_F(SharedMergeTreePartDirectoriesTest, AllDirectoriesOrNone)
{
    const auto first = makeWriter(1);
    const auto second = makeWriter(2);
    ASSERT_TRUE(tryAdd(first));
    EXPECT_FALSE(tryAdd(second, {"tmp_mut_1_0_1_1_2", "tmp_merge_1_0_1_1"}));

    /// Nothing of the refused one is left, so another one can take its first directory.
    EXPECT_TRUE(tryAdd(first, {"tmp_mut_1_0_1_1_2", "tmp_clone_1_0_1_1_2"}));
    remove(first, {"tmp_mut_1_0_1_1_2", "tmp_merge_1_0_1_1"});
    EXPECT_FALSE(tryAdd(second, {"tmp_clone_1_0_1_1_2"}));
    EXPECT_TRUE(tryAdd(second, {"tmp_mut_1_0_1_1_2", "tmp_merge_1_0_1_1"}));
}

TEST_F(SharedMergeTreePartDirectoriesTest, FailedAttemptReleasesDirectory)
{
    const auto table_directories = std::make_shared<SharedMergeTreePartDirectories>("store/table/", "prefix/");
    const SharedMergeTree::TableMarker marker{String(32, 'b'), "/smt", String(32, 'c'), 16, {}, {}};
    const SharedMergeTree::RegistryEntry registry{
        "/t", marker.incarnation, marker.root_id, "s3", "https://example.com", "test", "data/", marker.shards, {}};
    const auto table = std::make_shared<const SharedMergeTreeKeeper>(marker, registry, /*has_recovery_=*/ false);
    const auto attempts = std::make_shared<SharedMergeTreeAttempts>();

    auto start = [&](const String & epoch)
    {
        auto joined = std::make_shared<const SharedMergeTreeSession::Joined>(
            SharedMergeTreeSession::Joined{.keeper = nullptr, .table = table, .epoch = {epoch, 0, 0}, .attempts = attempts});
        return SharedMergeTreePartAttempt::tryStart(
            table_directories, /*disk=*/ nullptr, std::move(joined), 'm', {"tmp_merge_1_0_1_1"}, /*on_discard=*/ [] {}, /*log=*/ nullptr);
    };

    /// The constructor finds out that this is not an epoch. The directory is taken by then.
    EXPECT_THROW(start("not an epoch"), Exception);

    const auto attempt = start(String(32, 'a'));
    EXPECT_TRUE(attempt);
    EXPECT_FALSE(start(String(32, 'a')));
}

}
