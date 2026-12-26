#include <Storages/SharedMergeTree/SharedMergeTreeMergeHints.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <list>
#include <ranges>
#include <set>


using namespace DB;
using SharedMergeTree::Job;

namespace
{

constexpr UInt64 start = 1'000'000;

const Strings replicas{"r1", "r2", "r3", "r4"};

std::vector<SharedMergeTreeMergeHints *> toPointers(std::list<SharedMergeTreeMergeHints> & hints)
{
    std::vector<SharedMergeTreeMergeHints *> res;
    for (auto & hint : hints)
        res.push_back(&hint);
    return res;
}

struct SharedMergeTreeMergeHintsTest : public ::testing::Test
{
    std::list<SharedMergeTreeMergeHints> storage;
    std::vector<SharedMergeTreeMergeHints *> hints;

    void SetUp() override
    {
        for (const auto & name : replicas)
            storage.emplace_back(name).setReplicas("0123456789abcdef0123456789abcdef", replicas, start);
        hints = toPointers(storage);
    }

    /// Which replicas may merge in the partition.
    std::set<size_t> choose(const String & partition, Int64 max_block, UInt64 max_replicas, UInt64 now)
    {
        std::set<size_t> res;
        for (size_t i = 0; i < hints.size(); ++i)
            if (hints[i]->choosePartitions({{partition, max_block}}, /*only_small_merges=*/ false, max_replicas, now) == Strings{partition})
                res.insert(i);
        return res;
    }
};

Job makeJob(const String & target, std::initializer_list<const char *> inputs)
{
    Job job;
    job.type = "merge";
    job.target = target;
    for (const auto * input : inputs)
        job.inputs.push_back(input);
    return job;
}

}

TEST_F(SharedMergeTreeMergeHintsTest, ReplicasTryOneAfterTheOther)
{
    const auto first = choose("all", 5, 5, start);
    ASSERT_EQ(first.size(), 1);
    EXPECT_EQ(choose("all", 5, 5, start + 99), first);
    EXPECT_EQ(choose("all", 5, 5, start + 100).size(), 2);
    EXPECT_EQ(choose("all", 5, 5, start + 200).size(), 3);
    EXPECT_EQ(choose("all", 5, 5, start + 300).size(), 4);

    /// Whoever comes too late waits again.
    for (auto * hint : hints)
        hint->onConflict("all");
    EXPECT_EQ(choose("all", 5, 5, start + 400), first);

    /// And whoever was away.
    ASSERT_EQ(choose("all", 5, 5, start + 1'400).size(), hints.size());
    for (auto * hint : hints)
        hint->onJoined();
    EXPECT_EQ(choose("all", 5, 5, start + 1'500), first);
}

TEST_F(SharedMergeTreeMergeHintsTest, InsertsDoNotStartTheWaitAgain)
{
    /// The first replica in the order does nothing, and each 10 ms there is a new part.
    const auto first = choose("all", 1, 5, start);
    ASSERT_EQ(first.size(), 1);
    for (Int64 i = 1; i < 10; ++i)
        EXPECT_EQ(choose("all", 1 + i, 5, start + 10 * i), first);
    const auto second = choose("all", 11, 5, start + 100);
    ASSERT_EQ(second.size(), 2);

    /// Whoever helps goes on without a pause, as long as nobody else takes the parts.
    const auto job = makeJob("all_0_1_1", {"all_0_0_0", "all_1_1_0"});
    for (auto i : second)
    {
        hints[i]->onStarted(job);
        hints[i]->onCommitted(job, start + 100);
    }
    EXPECT_EQ(choose("all", 12, 5, start + 101), second);
}

TEST_F(SharedMergeTreeMergeHintsTest, NewOrderStartsTheWaitAgain)
{
    /// All replicas may go on, and then others are the first ones.
    size_t moved = 0;
    for (Int64 i = 0; i < 20; ++i)
    {
        const auto partition = std::to_string(i);
        const auto old_first = choose(partition, 999, 5, start);
        ASSERT_EQ(old_first.size(), 1);
        ASSERT_EQ(choose(partition, 999, 5, start + 1'000).size(), hints.size());

        /// Replicas that have not waited yet show who is the first one now.
        size_t new_first = hints.size();
        for (size_t replica = 0; replica < hints.size(); ++replica)
        {
            SharedMergeTreeMergeHints fresh(replicas[replica]);
            fresh.setReplicas("0123456789abcdef0123456789abcdef", replicas, start);
            if (!fresh.choosePartitions({{partition, 1'000}}, /*only_small_merges=*/ false, 5, start).empty())
                new_first = replica;
        }

        const auto chosen = choose(partition, 1'000, 5, start + 1'001);
        EXPECT_TRUE(chosen.contains(new_first));
        const bool is_same = old_first.contains(new_first);
        EXPECT_EQ(chosen.contains(*old_first.begin()), is_same);
        moved += !is_same;
        EXPECT_EQ(choose(partition, 1'000, 5, start + 2'000).size(), hints.size());
    }
    EXPECT_GT(moved, 0);
}

TEST_F(SharedMergeTreeMergeHintsTest, BusyReplicaKeepsItsWait)
{
    const auto first = choose("all", 5, 5, start);
    auto & later = *hints[first.contains(0) ? 1 : 0];

    /// For some time only small merges are possible on this replica, and there are none in the partition.
    EXPECT_TRUE(later.choosePartitions({}, /*only_small_merges=*/ true, 5, start + 200).empty());
    EXPECT_EQ(later.choosePartitions({{"all", 5}}, /*only_small_merges=*/ false, 5, start + 400), Strings{"all"});

    /// Without that, there was nothing to merge, so the next merge is a new one.
    EXPECT_TRUE(later.choosePartitions({}, /*only_small_merges=*/ false, 5, start + 500).empty());
    EXPECT_TRUE(later.choosePartitions({{"all", 5}}, /*only_small_merges=*/ false, 5, start + 600).empty());
}

TEST_F(SharedMergeTreeMergeHintsTest, OthersWaitUntilTheFirstOnesHadTheirChance)
{
    EXPECT_EQ(choose("all", 5, 2, start).size(), 1);
    EXPECT_EQ(choose("all", 5, 2, start + 9'999).size(), 2);
    EXPECT_EQ(choose("all", 5, 2, start + 10'000).size(), 4);
    /// Without a limit there is no order either.
    EXPECT_EQ(choose("0", 5, 0, start).size(), 4);
}

TEST_F(SharedMergeTreeMergeHintsTest, MergesAreSpreadOverReplicas)
{
    std::set<size_t> by_block;
    std::set<size_t> by_partition;
    for (Int64 i = 0; i < 100; ++i)
    {
        by_block.merge(choose("all", i * 1'000, 5, start));
        by_partition.merge(choose(std::to_string(i), 5, 5, start));
    }
    EXPECT_EQ(by_block.size(), replicas.size());
    EXPECT_EQ(by_partition.size(), replicas.size());
    /// Replicas that have not applied the same entries yet still agree on the order.
    EXPECT_EQ(choose("p", 1'001, 5, start), choose("p", 1'999, 5, start));
}

TEST_F(SharedMergeTreeMergeHintsTest, OwnRankComesFirst)
{
    /// Partitions in which this replica is the first come before those in which it only helps.
    auto & hint = *hints[0];
    MapWithMemoryTracking<String, Int64> partitions;
    for (size_t i = 0; i < 20; ++i)
        partitions[std::to_string(i)] = 5;
    const auto first = hint.choosePartitions(partitions, /*only_small_merges=*/ false, 5, start);
    const auto all = hint.choosePartitions(partitions, /*only_small_merges=*/ false, 5, start + 1'000);
    ASSERT_FALSE(first.empty());
    ASSERT_EQ(all.size(), partitions.size());
    EXPECT_TRUE(std::ranges::equal(first, std::views::take(all, first.size())));
}

TEST_F(SharedMergeTreeMergeHintsTest, PartsOfJobsArePostponed)
{
    auto & hint = *hints[0];
    const auto foreign = makeJob("all_0_1_1", {"all_0_0_0", "all_1_1_0"});
    hint.onListedJob(foreign, start);
    EXPECT_TRUE(hint.isPostponed("all_0_0_0", start + 9'999));
    EXPECT_FALSE(hint.isPostponed("all_0_0_0", start + 10'000));
    EXPECT_FALSE(hint.isPostponed("all_2_2_0", start));

    /// Its own merges also after hours, and a list of jobs that contains them does not shorten that.
    const auto own = makeJob("all_2_3_1", {"all_2_2_0", "all_3_3_0"});
    hint.onStarted(own);
    hint.onListedJob(own, start);
    EXPECT_TRUE(hint.isPostponed("all_3_3_0", start + 10'000'000));
    hint.onStopped(own);
    EXPECT_FALSE(hint.isPostponed("all_3_3_0", start));

    hint.onStarted(own);
    hint.onCommitted(own, start);
    EXPECT_TRUE(hint.isPostponed("all_3_3_0", start + 9'999));
    EXPECT_FALSE(hint.isPostponed("all_3_3_0", start + 10'000));
}

TEST_F(SharedMergeTreeMergeHintsTest, PartitionWithNothingToSelectIsAskedLater)
{
    const auto first = choose("all", 5, 5, start);
    ASSERT_EQ(first.size(), 1);
    for (auto * hint : hints)
        hint->onNothingSelected("all", start);
    /// Commits wake the replicas also during the pause, and that must not count as waiting.
    EXPECT_EQ(choose("all", 5, 5, start + 1).size(), 0);
    EXPECT_EQ(choose("all", 5, 5, start + 999).size(), 0);
    EXPECT_EQ(choose("all", 5, 5, start + 1'000), first);
    EXPECT_EQ(choose("all", 5, 5, start + 1'100).size(), 2);
    /// Other partitions have no pause.
    hints[0]->onNothingSelected("all", start + 2'000);
    EXPECT_EQ(choose("other", 5, 0, start + 2'001).size(), hints.size());
}

TEST_F(SharedMergeTreeMergeHintsTest, FailedMergesPauseLongerEachTime)
{
    auto & hint = *hints[0];
    const auto job = makeJob("all_0_1_1", {"all_0_0_0", "all_1_1_0"});
    UInt64 now = start;
    for (UInt64 pause : {1'000, 2'000, 4'000, 8'000, 16'000, 32'000, 64'000, 128'000, 256'000, 300'000, 300'000})
    {
        hint.onStarted(job);
        hint.onFailed(job, now);
        EXPECT_TRUE(hint.isPostponed("all_1_1_0", now + pause - 1)) << pause;
        EXPECT_FALSE(hint.isPostponed("all_1_1_0", now + pause)) << pause;
        now += pause;
        hint.choosePartitions({{"all", 1}}, /*only_small_merges=*/ false, 5, now);
    }
    /// It is forgotten some time after the last one.
    now += 1'000'000;
    hint.choosePartitions({{"all", 1}}, /*only_small_merges=*/ false, 5, now);
    hint.onFailed(job, now);
    EXPECT_FALSE(hint.isPostponed("all_1_1_0", now + 1'000));
}

TEST_F(SharedMergeTreeMergeHintsTest, ReplicasAreReadAgain)
{
    SharedMergeTreeMergeHints hint("r1");
    EXPECT_TRUE(hint.needsReplicas(start));
    hint.setReplicas("0123456789abcdef0123456789abcdef", replicas, start);
    EXPECT_FALSE(hint.needsReplicas(start + 59'999));
    EXPECT_TRUE(hint.needsReplicas(start + 60'000));

    /// Without the names of the others nobody is before this one.
    hint.setReplicas("0123456789abcdef0123456789abcdef", {"r1"}, start + 60'000);
    for (Int64 i = 0; i < 100; ++i)
        EXPECT_EQ(hint.choosePartitions({{std::to_string(i), 5}}, /*only_small_merges=*/ false, 5, start + 60'000).size(), 1);
}
