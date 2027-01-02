#include <Storages/SharedMergeTree/SharedMergeTreeMergeHints.h>

#include <gtest/gtest.h>


using namespace DB;
using SharedMergeTree::Job;
using Work = SharedMergeTreeMergeHints::Work;

namespace
{

constexpr UInt64 start = 1'000'000;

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

TEST(SharedMergeTreeMergeHints, PartsOfJobsArePostponed)
{
    SharedMergeTreeMergeHints hints;
    const auto foreign = makeJob("all_0_1_1", {"all_0_0_0", "all_1_1_0"});
    hints.onListedJob(foreign, start);
    EXPECT_TRUE(hints.isPostponed("all_0_0_0", start + 9'999));
    EXPECT_FALSE(hints.isPostponed("all_0_0_0", start + 10'000));
    EXPECT_FALSE(hints.isPostponed("all_2_2_0", start));

    /// Its own merges also after hours, and a list of jobs that contains them does not shorten that.
    const auto own = makeJob("all_2_3_1", {"all_2_2_0", "all_3_3_0"});
    hints.onStarted(own);
    hints.onListedJob(own, start);
    hints.removeExpired(start + 10'000'000);
    EXPECT_TRUE(hints.isPostponed("all_3_3_0", start + 10'000'000));
    hints.onStopped(own);
    EXPECT_FALSE(hints.isPostponed("all_3_3_0", start));

    hints.onStarted(own);
    hints.onCommitted(own, start);
    EXPECT_TRUE(hints.isPostponed("all_3_3_0", start + 9'999));
    EXPECT_FALSE(hints.isPostponed("all_3_3_0", start + 10'000));
}

TEST(SharedMergeTreeMergeHints, PartitionWithNothingToSelectIsAskedLater)
{
    SharedMergeTreeMergeHints hints;
    hints.onNothingSelected("all", start, Work::Merge);
    /// Commits wake the replicas also during the pause.
    hints.removeExpired(start + 999);
    EXPECT_TRUE(hints.isPartitionPostponed("all", start + 999, Work::Merge));
    EXPECT_FALSE(hints.isPartitionPostponed("all", start + 1'000, Work::Merge));
    /// Other partitions have no pause.
    EXPECT_FALSE(hints.isPartitionPostponed("other", start, Work::Merge));
    /// And its parts can still be mutated, or removed if they are empty.
    EXPECT_FALSE(hints.isPartitionPostponed("all", start, Work::Mutation));
    EXPECT_FALSE(hints.isPartitionPostponed("all", start, Work::RemovalOfEmptyPart));
    hints.onNothingSelected("other", start, Work::Mutation);
    EXPECT_TRUE(hints.isPartitionPostponed("other", start, Work::Mutation));
    EXPECT_FALSE(hints.isPartitionPostponed("other", start, Work::Merge));
}

TEST(SharedMergeTreeMergeHints, KnowsWhetherAnythingIsPostponed)
{
    SharedMergeTreeMergeHints hints;
    EXPECT_FALSE(hints.hasPostponed(start));

    hints.onNothingSelected("all", start, Work::Mutation);
    EXPECT_TRUE(hints.hasPostponed(start + 999));
    EXPECT_FALSE(hints.hasPostponed(start + 1'000));

    const auto own = makeJob("all_2_3_1", {"all_2_2_0", "all_3_3_0"});
    hints.onStarted(own);
    EXPECT_TRUE(hints.hasPostponed(start + 10'000'000));
    hints.onStopped(own);
    EXPECT_FALSE(hints.hasPostponed(start + 1'000));

    hints.onListedJob(makeJob("all_0_1_1", {"all_0_0_0", "all_1_1_0"}), start + 1'000);
    EXPECT_TRUE(hints.hasPostponed(start + 10'999));
    EXPECT_FALSE(hints.hasPostponed(start + 11'000));
}

TEST(SharedMergeTreeMergeHints, FailedMergesPauseLongerEachTime)
{
    SharedMergeTreeMergeHints hints;
    const auto job = makeJob("all_0_1_1", {"all_0_0_0", "all_1_1_0"});
    UInt64 now = start;
    for (UInt64 pause : {1'000, 2'000, 4'000, 8'000, 16'000, 32'000, 64'000, 128'000, 256'000, 300'000, 300'000})
    {
        hints.onStarted(job);
        hints.onFailed(job, now);
        EXPECT_TRUE(hints.isPostponed("all_1_1_0", now + pause - 1)) << pause;
        EXPECT_FALSE(hints.isPostponed("all_1_1_0", now + pause)) << pause;
        now += pause;
        hints.removeExpired(now);
    }
    /// It is forgotten some time after the last one.
    now += 1'000'000;
    hints.removeExpired(now);
    hints.onFailed(job, now);
    EXPECT_FALSE(hints.isPostponed("all_1_1_0", now + 1'000));
}
