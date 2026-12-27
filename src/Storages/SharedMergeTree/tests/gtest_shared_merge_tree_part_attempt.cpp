#include <Storages/SharedMergeTree/SharedMergeTreePartAttempt.h>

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

    bool tryAdd(const WriterPtr & writer) { return directories.tryAdd("tmp_merge_1_0_1_1", writer); }
    void remove(const WriterPtr & writer) { directories.remove("tmp_merge_1_0_1_1", writer); }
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

}
