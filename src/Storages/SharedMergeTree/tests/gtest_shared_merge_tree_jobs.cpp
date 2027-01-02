#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/SharedMergeTree/SharedMergeTreeMergePredicate.h>

#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/ReplicatedMergeTreeMutationEntry.h>

#include <gtest/gtest.h>

namespace ProfileEvents
{
    extern const Event SharedMergeTreeSessionsEndedByFence;
}

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DB::SharedMergeTree
{
namespace
{

/// Lets a test act between the requests of the code under test. Each hook runs once.
class HookedKeeper final : public Coordination::TestKeeper
{
public:
    using TestKeeper::TestKeeper;

    std::function<void()> before_job_list;
    std::function<void()> before_job_contents;
    /// The next multi is applied, but its reply does not arrive, and the session goes on.
    bool lose_next_reply = false;
    /// The next multi fails before it is sent.
    bool fail_next_multi = false;
    /// Keeper refuses the next multi, because it is short of memory.
    bool refuse_next_multi = false;
    bool finalized_without_memory_limit = false;

    void finalize(const String & reason) override
    {
        finalized_without_memory_limit = LockMemoryExceptionInThread::isBlocked(VariableContext::Global, /*fault_injection=*/ false);
        TestKeeper::finalize(reason);
    }

    void multi(const Coordination::Requests & requests, Coordination::MultiCallback callback) override
    {
        runHooks(requests);
        if (!isRefused(callback))
            TestKeeper::multi(requests, wrap(std::move(callback)));
    }

    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        runHooks(requests);
        if (!isRefused(callback))
            TestKeeper::multi(requests, wrap(std::move(callback)));
    }

private:
    bool isRefused(const Coordination::MultiCallback & callback)
    {
        if (!std::exchange(refuse_next_multi, false))
            return false;
        Coordination::MultiResponse refused;
        refused.error = Coordination::Error::ZOUTOFMEMORY;
        callback(refused);
        return true;
    }

    void runHooks(std::span<const Coordination::RequestPtr> requests)
    {
        if (std::exchange(fail_next_multi, false))
            throw std::bad_alloc();
        if (requests.empty() || !requests.front()->getPath().contains("/jobs/"))
            return;
        const auto * request = requests.front().get();
        if (before_job_list && dynamic_cast<const Coordination::ListRequest *>(request))
            std::exchange(before_job_list, {})();
        if (before_job_contents && dynamic_cast<const Coordination::GetRequest *>(request))
            std::exchange(before_job_contents, {})();
    }

    Coordination::MultiCallback wrap(Coordination::MultiCallback callback)
    {
        if (!std::exchange(lose_next_reply, false))
            return callback;
        return [reply = std::move(callback)](const Coordination::MultiResponse &)
        {
            Coordination::MultiResponse lost;
            lost.error = Coordination::Error::ZCONNECTIONLOSS;
            reply(lost);
        };
    }
};

/// Two replicas on one test keeper, which has no separate sessions. The end of a session is simulated by removing nodes.
class SharedMergeTreeJobsTest : public ::testing::Test
{
protected:
    struct Member
    {
        Replica owner;
        Epoch record;
        SharedMergeTreeKeeper::JoinedEpoch joined{};
        UInt64 inserts = 0;
        UInt64 merges = 0;
        UInt64 updates = 0;
        UInt64 fences = 1;
    };

    zkutil::ZooKeeper::Ptr makeKeeper()
    {
        auto impl = std::make_unique<HookedKeeper>(zkutil::ZooKeeperArgs{});
        hooked = impl.get();
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::unique_ptr<Coordination::IKeeper>(std::move(impl)));
    }

    static Member makeMember(const String & name, char digit)
    {
        Member result;
        result.owner = {String(32, digit), String(32, digit), String(32, digit), {}, {}};
        result.record = {name, result.owner.server, "localhost", 1, {}, 1, 30000, {}, {}};
        return result;
    }

    static inline const String patch_partition = "patch-" + String(32, 'a') + "-all";

    /// Owned by `zk`.
    HookedKeeper * hooked = nullptr;
    zkutil::ZooKeeper::Ptr zk = makeKeeper();
    RootID root = SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
    SharedMergeTreeKeeper::Creation creation = SharedMergeTreeKeeper::reserveIncarnation(*zk, "/smt", root.root_id);
    TableMarker marker{creation.incarnation(), "/smt", root.root_id, 16, {}, {}};
    RegistryEntry registry{"/t", marker.incarnation, marker.root_id, "s3", "https://example.com", "test", "data/", 16, {}};
    std::shared_ptr<const SharedMergeTreeKeeper> table = std::make_shared<SharedMergeTreeKeeper>(marker, registry, /*has_recovery_=*/ false);
    SharedMergeTreeJobs jobs{table};
    ZooKeeperWithFaultInjectionPtr client = std::make_shared<ZooKeeperWithFaultInjection>(zk);
    Member first = makeMember("r1", 'c');
    Member second = makeMember("r2", 'd');

    static LogEntry makeEntry(const Member & member, const String & type, char kind, UInt64 counter)
    {
        LogEntry result;
        result.type = type;
        result.epoch = member.owner.epoch;
        result.id = AttemptID{member.owner.epoch, kind, counter}.toString();
        result.replica = member.record.replica;
        result.created = 1;
        return result;
    }

    void addPart(LogEntry & entry, const String & name) const
    {
        auto & part = entry.added.emplace_back().part;
        part.name = name;
        part.uid = entry.id;
        part.checksum = String(32, 'A');
        part.storage = "packed";
        part.metadata_end = 10;
        part.index_end = 20;
        part.metadata_hash = String(32, '0');
        part.own_blobs = 1;
        part.own_bytes = 100;
        part.blobs.push_back({AttemptID::parse(entry.id).blobKey(marker.incarnation, marker.shards, 0), 100, "data.packed"});
    }

    void SetUp() override
    {
        auto create = makeEntry(first, "create", 'f', 0);
        create.epoch = String(32, '9');
        create.id = AttemptID{create.epoch, 'f', 0}.toString();
        create.metadata = "metadata";
        create.columns = "columns";
        create.metadata_version = 0;
        table->createTable(*zk, create, creation);
        for (auto * member : {&first, &second})
            member->joined = table->join(*zk, member->owner, member->record, SharedMergeTreeKeeper::JoinMode::Create);
    }

    auto allocate(const String & partition = "all") { return std::get<std::unique_ptr<SharedMergeTreeKeeper::Insert>>(table->allocateInsert(client, first.joined, partition, {})); }

    String commit(SharedMergeTreeKeeper::Insert & insert)
    {
        auto entry = makeEntry(first, "insert", 'i', first.inserts++);
        const auto name = fmt::format("all_{}_{}_0", insert.blockNumber(), insert.blockNumber());
        addPart(entry, name);
        const auto result = insert.send(entry, {0, std::make_shared<Int64>(0)});
        EXPECT_TRUE(std::holds_alternative<SharedMergeTreeKeeper::Committed>(result));
        return name;
    }

    String insert() { return commit(*allocate()); }

    static Job makeJob(Member & member, const Strings & inputs, const String & target)
    {
        return {"merge", AttemptID{member.owner.epoch, 'm', member.merges++}.toString(), target, {inputs.begin(), inputs.end()}, 1, {}};
    }

    std::unique_ptr<SharedMergeTreeJobs::Assignment> assign(
        Member & member, const SharedMergeTreeMergePredicate & predicate, const Job & job, zkutil::ZooKeeper::Ptr with = nullptr)
    {
        return jobs.tryAssign(
            with ? with : zk, member.joined, predicate.getPartition("all"), {member.owner.epoch, 'f', member.fences++}, job);
    }

    /// Stands in for the commit of a merge, which is not part of this class.
    void commitMerge(const Member & member, SharedMergeTreeJobs::Assignment & assignment, const Job & job)
    {
        auto entry = makeEntry(member, job.type, 'm', AttemptID::parse(job.uid).counter);
        addPart(entry, job.target);
        Coordination::Requests ops{table->checkEpoch(member.joined), zkutil::makeRemoveRequest(assignment.handOver(), -1)};
        for (const auto & input : job.inputs)
        {
            const auto path = table->partsPath() + "/" + input;
            const RemovedPart & removed = entry.removed.emplace_back(parseRecord<PartRecord>(zk->get(path)));
            ops.push_back(zkutil::makeRemoveRequest(path, -1));
            ASSERT_EQ(removed.name, input);
        }
        ops.push_back(zkutil::makeCreateRequest(
            table->partsPath() + "/" + job.target, serializeRecord(entry.added.front().part), zkutil::CreateMode::Persistent));
        ops.push_back(zkutil::makeCreateRequest(table->logPath() + "/log-", serializeRecord(entry), zkutil::CreateMode::PersistentSequential));
        zk->multi(ops);
    }

    /// The live set is what the log says, never a list of `parts`.
    SharedMergeTreeMergePredicate::State foldLog(zkutil::ZooKeeper & keeper, bool merges_patches = false) const
    {
        ActiveDataPartSet result;
        ActiveDataPartSet patches;
        SharedMergeTreeMutations mutations;
        UnorderedMapWithMemoryTracking<String, Int32> metadata_versions;
        String data;
        for (Int64 sequence = 0; keeper.tryGet(table->logPath(sequence), data); ++sequence)
        {
            const auto entry = parseRecord<LogEntry>(data);
            for (const auto & removed : entry.removed)
                EXPECT_TRUE(result.remove(removed.name)) << removed.name;
            for (const auto & added : entry.added)
            {
                const bool is_patch = info(added.part.name).isPatch();
                EXPECT_TRUE((is_patch ? patches : result).add(added.part.name)) << added.part.name;
                if (is_patch && merges_patches)
                {
                    result.add(added.part.name);
                    metadata_versions.emplace(added.part.name, added.part.metadata_version);
                }
            }
            if (entry.mutation)
                mutations.add(SharedMergeTreeMutations::parse(*entry.mutation));
        }
        return {
            std::move(result), std::make_shared<const SharedMergeTreeMutations>(std::move(mutations)), patches.getPartInfos(),
            std::move(metadata_versions)};
    }

    using Hook = std::function<void()>;

    /// The hooks run between the steps, where other replicas can act.
    std::unique_ptr<SharedMergeTreeMergePredicate> read(
        const Hook & after_before = {}, const Hook & before_now = {}, const Strings & partitions = {"all"}, bool for_mutations = false)
    {
        const bool merges_patches = std::ranges::contains(partitions, patch_partition);
        auto before = foldLog(*zk, merges_patches);
        if (after_before)
            after_before();
        auto apply_log = [&](zkutil::ZooKeeper & keeper, const Strings &)
        {
            if (before_now)
                before_now();
            return foldLog(keeper, merges_patches);
        };
        return std::make_unique<SharedMergeTreeMergePredicate>(*zk, jobs, std::move(before), apply_log, partitions, for_mutations);
    }

    /// To merge patch parts.
    std::unique_ptr<SharedMergeTreeMergePredicate> readForPatches(const Hook & after_before = {}, const Hook & before_now = {})
    {
        return read(after_before, before_now, {patch_partition, "all"});
    }

    static MergeTreePartInfo info(const String & name)
    {
        return MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    }

    static bool canUse(const SharedMergeTreeMergePredicate & predicate, const String & name)
    {
        return predicate.canUsePartInMerges(name, info(name)).has_value();
    }

    static bool canMerge(const SharedMergeTreeMergePredicate & predicate, const String & left, const String & right)
    {
        return predicate.canMergeParts({.name = left, .info = info(left)}, {.name = right, .info = info(right)}).has_value();
    }

    auto allocateMutation()
    {
        const auto view = table->readMutations(*zk);
        return table->allocateMutation(client, first.joined, view, view.partitions, {first.owner.epoch, 'f', first.fences++});
    }

    /// Returns its number in the partition.
    Int64 commit(SharedMergeTreeKeeper::Mutation & mutation)
    {
        ReplicatedMergeTreeMutationEntry mutation_entry;
        mutation_entry.create_time = 1;
        mutation_entry.source_replica = "r1";
        mutation_entry.block_numbers = mutation.blockNumbers();
        ReadBufferFromOwnString command(String("(DELETE WHERE 1)"));
        mutation_entry.commands.readText(command, /*with_pure_metadata_commands=*/ false);
        WriteBufferFromOwnString text;
        mutation_entry.writeText(text);

        auto entry = makeEntry(first, "mutation", 'f', 0);
        const String fence = mutation.fencePath();
        entry.id = fence.substr(fence.rfind('/') + 1);
        entry.mutation = SharedMergeTree::Mutation{mutation.mutationID(), text.str()};
        const auto result = mutation.send(entry, {0, std::make_shared<Int64>(0)}, 0);
        EXPECT_TRUE(std::holds_alternative<SharedMergeTreeKeeper::Committed>(result));
        return mutation.blockNumbers().at("all");
    }

    Int64 mutate() { return commit(*allocateMutation()); }

    std::unique_ptr<SharedMergeTreeMergePredicate> readForMutations(const Hook & after_before = {}, const Hook & before_now = {})
    {
        return read(after_before, before_now, {"all"}, /*for_mutations=*/ true);
    }

    static std::optional<Int64> choose(const SharedMergeTreeMergePredicate & predicate, const String & name)
    {
        return predicate.chooseMutationVersion(name, info(name), {}, 0);
    }

    auto allocateUpdate()
    {
        return table->allocateUpdate(client, first.joined, {"all"}, {first.owner.epoch, 'f', first.fences++});
    }

    /// Returns the version of its patch part.
    Int64 commit(SharedMergeTreeKeeper::Update & update, Int32 metadata_version = 0)
    {
        table->allocatePatches(update, {patch_partition});
        const auto version = update.blockNumbers().at("all");
        const auto block = update.patchBlockNumbers().front();

        /// Each part has a uid of its own, and not the id of the entry.
        auto entry = makeEntry(first, "update", 'u', first.updates++);
        addPart(entry, fmt::format("{}_{}_{}_0_{}", patch_partition, block, block, version));
        entry.added.front().part.metadata_version = metadata_version;
        const String fence = update.fencePath();
        entry.id = fence.substr(fence.rfind('/') + 1);
        const auto view = table->readPartitions(*zk, first.joined, {"all"});
        const auto result = update.send(entry, {0, std::make_shared<Int64>(0)}, view, metadata_version);
        EXPECT_TRUE(std::holds_alternative<SharedMergeTreeKeeper::Committed>(result));
        return version;
    }

    /// Returns the name of its patch part.
    String update(Int32 metadata_version = 0) { return getPatchName(commit(*allocateUpdate(), metadata_version)); }

    String getPatchName(Int64 version) const
    {
        for (const auto & patch : foldLog(*zk).patches)
            if (patch.getDataVersion() == version)
                return patch.getPartNameV1();
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no patch part with the version {}", version);
    }

    /// The versions of the patches that a merge of this part applies.
    static std::vector<Int64> getPatches(const SharedMergeTreeMergePredicate & predicate, const String & name)
    {
        std::vector<Int64> result;
        for (const auto & patch : predicate.getPatchesToApplyOnMerge({{.name = name, .info = info(name)}}))
            result.push_back(patch.info.getDataVersion());
        std::ranges::sort(result);
        return result;
    }

    Strings listJobs() const { return zk->getChildren(table->jobsPath("all")); }
};

/// A job whose schema is newer than its version would take a renamed column for one that was dropped.
TEST(SharedMergeTreeMutations, AlterThatAJobPassesOver)
{
    SharedMergeTreeMutations mutations;
    auto add = [&](const String & id, Int64 version, int alter_version)
    {
        auto entry = std::make_shared<ReplicatedMergeTreeMutationEntry>();
        entry->znode_name = id;
        entry->block_numbers["all"] = version;
        entry->alter_version = alter_version;
        mutations.add(entry);
    };
    add("0000000000", 5, -1);
    add("0000000001", 7, 3);
    add("0000000002", 9, 4);

    const auto part = MergeTreePartInfo::fromPartName("all_0_0_0", MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    auto find = [&](Int32 part_metadata_version, Int64 version, Int32 metadata_version)
    {
        const auto entry = mutations.findPassedOverAlter(part, part_metadata_version, version, metadata_version);
        return entry ? entry->znode_name : "";
    };
    EXPECT_EQ(find(2, 5, 2), "");
    EXPECT_EQ(find(2, 5, 3), "0000000001");
    EXPECT_EQ(find(2, 5, 4), "0000000001");
    EXPECT_EQ(find(2, 7, 3), "");
    EXPECT_EQ(find(2, 7, 4), "0000000002");
    EXPECT_EQ(find(2, 9, 4), "");
    /// Written after the `ALTER`, before its mutation.
    EXPECT_EQ(find(3, 5, 3), "");

    const auto other = MergeTreePartInfo::fromPartName("other_0_0_0", MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    EXPECT_FALSE(mutations.findPassedOverAlter(other, 2, 5, 4));
}

/// An insert that was running during some `ALTER`s does their commands itself. If one of them is missing, a dropped column would come back.
TEST(SharedMergeTreeMutations, CommandsOfAlters)
{
    auto add = [](SharedMergeTreeMutations & mutations, const String & id, int alter_version, const Strings & columns)
    {
        auto entry = std::make_shared<ReplicatedMergeTreeMutationEntry>();
        entry->znode_name = id;
        entry->alter_version = alter_version;
        for (const auto & column : columns)
            entry->commands.push_back({.type = MutationCommand::DROP_COLUMN, .column_name = column});
        mutations.add(entry);
    };
    auto get = [](const SharedMergeTreeMutations & mutations, Int32 after, Int32 until) -> std::optional<String>
    {
        const auto commands = mutations.getCommandsOfAlters(after, until);
        if (!commands)
            return {};
        String result;
        for (const auto & command : *commands)
            result += command.column_name;
        return result;
    };

    /// The table was read when it had the version 2. Any of the mutations until then can have been forgotten.
    SharedMergeTreeMutations mutations;
    mutations.setAltered(2);
    add(mutations, "0000000001", 2, {"a"});
    add(mutations, "0000000002", 4, {"b", "c"});
    add(mutations, "0000000003", -1, {"no alter"});
    add(mutations, "0000000004", 5, {"d"});
    add(mutations, "0000000005", 7, {"e"});
    EXPECT_EQ(get(mutations, 1, 7), std::nullopt);
    EXPECT_EQ(get(mutations, 2, 7), "bcde");
    EXPECT_EQ(get(mutations, 2, 6), "bcd");
    EXPECT_EQ(get(mutations, 4, 5), "d");
    EXPECT_EQ(get(mutations, 7, 8), "");

    mutations.forget("0000000003");
    EXPECT_EQ(get(mutations, 2, 7), "bcde");
    mutations.forget("0000000002");
    EXPECT_EQ(get(mutations, 3, 7), std::nullopt);
    EXPECT_EQ(get(mutations, 4, 7), "de");
    /// The next log entry works on a copy.
    SharedMergeTreeMutations next = mutations;
    next.forget("0000000004");
    EXPECT_EQ(get(next, 4, 7), std::nullopt);
    EXPECT_EQ(get(next, 5, 7), "e");
    EXPECT_EQ(get(mutations, 4, 7), "de");
}

TEST_F(SharedMergeTreeJobsTest, OnlyOneOfTwoOverlappingAssignments)
{
    const Strings parts{insert(), insert(), insert()};
    auto left = read();
    auto right = read();
    ASSERT_TRUE(canMerge(*left, parts[0], parts[1]));
    ASSERT_TRUE(canMerge(*right, parts[1], parts[2]));

    auto winner = assign(first, *left, makeJob(first, {parts[0], parts[1]}, "all_0_1_1"));
    ASSERT_TRUE(winner);
    EXPECT_FALSE(assign(second, *right, makeJob(second, {parts[1], parts[2]}, "all_1_2_1")));
    EXPECT_EQ(listJobs().size(), 1);

    auto next = read();
    EXPECT_FALSE(canUse(*next, parts[0]));
    EXPECT_FALSE(canUse(*next, parts[1]));
    EXPECT_TRUE(canUse(*next, parts[2]));

    winner.reset();
    EXPECT_TRUE(listJobs().empty());
    EXPECT_TRUE(canUse(*read(), parts[1]));
}

TEST_F(SharedMergeTreeJobsTest, OpenBlockInGap)
{
    const auto left = insert();
    auto open = allocate();
    const auto right = insert();
    EXPECT_FALSE(canMerge(*read(), left, right));

    /// Committed between the reads of the blocks and of the log.
    String middle;
    auto predicate = read({}, [&] { middle = commit(*open); });
    EXPECT_FALSE(canMerge(*predicate, left, right));

    predicate = read();
    EXPECT_FALSE(canMerge(*predicate, left, right));
    EXPECT_TRUE(canMerge(*predicate, left, middle));
    EXPECT_TRUE(canMerge(*predicate, middle, right));
}

TEST_F(SharedMergeTreeJobsTest, BlockCommittedBeforeTheFencesAreRead)
{
    const auto left = insert();
    auto open = allocate();
    const auto right = insert();
    /// The block is in no list of open blocks. Only the log shows its part, and only when it is read after them.
    hooked->before_job_list = [&] { commit(*open); };
    auto predicate = read();
    ASSERT_FALSE(hooked->before_job_list);
    EXPECT_TRUE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_FALSE(canMerge(*predicate, left, right));
}

TEST_F(SharedMergeTreeJobsTest, PartsNewerThanTheFencesAreNoCandidates)
{
    const auto left = insert();
    std::unique_ptr<SharedMergeTreeKeeper::Insert> open;
    String right;
    auto predicate = read({}, [&]
    {
        open = allocate();
        right = insert();
    });
    /// The open block between them is unknown, so the new part must not be used.
    EXPECT_TRUE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_FALSE(predicate->getLiveParts().getContainingPart(right).empty());
    EXPECT_TRUE(canUse(*predicate, left));
    EXPECT_FALSE(canUse(*predicate, right));
}

TEST_F(SharedMergeTreeJobsTest, AnOldSetOnlyLosesTheNewestCandidates)
{
    const Strings parts{insert(), insert()};
    String newest;
    auto predicate = read([&] { newest = insert(); });
    EXPECT_TRUE(canMerge(*predicate, parts[0], parts[1]));
    EXPECT_FALSE(canUse(*predicate, newest));
    EXPECT_TRUE(canUse(*read(), newest));
}

TEST_F(SharedMergeTreeJobsTest, ReleasedBlockLeavesAFreeGap)
{
    const auto left = insert();
    allocate();
    const auto right = insert();
    EXPECT_TRUE(canMerge(*read(), left, right));
}

TEST_F(SharedMergeTreeJobsTest, TargetOfAnEndedJobIntersectsALivePart)
{
    const Strings parts{insert(), insert(), insert(), insert()};
    auto lost = assign(first, *read(), makeJob(first, {parts[0], parts[1], parts[2]}, "all_0_2_1"));
    ASSERT_TRUE(lost);

    std::unique_ptr<SharedMergeTreeMergePredicate> predicate;
    ASSERT_NO_THROW(predicate = read({}, [&]
    {
        lost.reset();
        const auto job = makeJob(second, {parts[2], parts[3]}, "all_2_3_1");
        auto assignment = assign(second, *read(), job);
        ASSERT_TRUE(assignment);
        commitMerge(second, *assignment, job);
    }));

    EXPECT_FALSE(canUse(*predicate, parts[0]));
    EXPECT_FALSE(canUse(*predicate, "all_2_3_1"));
    EXPECT_FALSE(assign(first, *predicate, makeJob(first, {parts[0], parts[1]}, "all_0_1_1")));
    EXPECT_TRUE(canMerge(*read(), parts[1], "all_2_3_1"));
}

TEST_F(SharedMergeTreeJobsTest, JobCommittedBeforeItsContentIsRead)
{
    const Strings parts{insert(), insert(), insert()};
    const auto job = makeJob(second, {parts[0], parts[1]}, "all_0_1_1");
    auto assignment = assign(second, *read(), job);
    ASSERT_TRUE(assignment);

    hooked->before_job_contents = [&] { commitMerge(second, *assignment, job); };
    auto predicate = read();
    ASSERT_FALSE(hooked->before_job_contents);
    EXPECT_TRUE(predicate->getPartition("all").jobs.empty());
    /// The log is applied after the contents were read, so the result of the job is known.
    EXPECT_FALSE(canUse(*predicate, parts[0]));
    EXPECT_FALSE(canUse(*predicate, parts[1]));
    EXPECT_FALSE(canUse(*predicate, "all_0_1_1"));
    EXPECT_TRUE(canUse(*predicate, parts[2]));
}

TEST_F(SharedMergeTreeJobsTest, LostReplyInALivingSessionLeavesNoJob)
{
    const Strings parts{insert(), insert()};
    auto predicate = read();
    hooked->lose_next_reply = true;
    EXPECT_THROW(assign(first, *predicate, makeJob(first, parts, "all_0_1_1")), Coordination::Exception);
    ASSERT_FALSE(hooked->lose_next_reply);
    EXPECT_TRUE(listJobs().empty());
    /// The multi was applied and raised the version, so the assignment has to start from new reads.
    EXPECT_FALSE(assign(first, *predicate, makeJob(first, parts, "all_0_1_1")));
    EXPECT_TRUE(assign(first, *read(), makeJob(first, parts, "all_0_1_1")));
}

TEST_F(SharedMergeTreeJobsTest, CleanupDoesNotTouchAnotherOwnerOfThePath)
{
    const Strings parts{insert(), insert()};
    auto assignment = assign(first, *read(), makeJob(first, parts, "all_0_1_1"));
    ASSERT_TRUE(assignment);
    const auto path = assignment->fencePath();

    /// The table is dropped, and all of its paths appear again, also the marker.
    zk->removeRecursive(table->tablePath());
    for (const auto & recreated : {table->markerPath(), path})
    {
        zk->createAncestors(recreated);
        zk->create(recreated, "of somebody else", zkutil::CreateMode::Persistent);
    }
    assignment.reset();
    EXPECT_EQ(zk->get(path), "of somebody else");
    EXPECT_FALSE(zk->expired());
}

TEST_F(SharedMergeTreeJobsTest, InjectedFaultDoesNotTouchAnotherOwnerOfThePath)
{
    const Strings parts{insert(), insert()};
    ZooKeeperWithFaultInjection faulty(zk, 0.0, 1, "test", nullptr);
    auto assignment = assign(first, *read(), makeJob(first, parts, "all_0_1_1"), faulty.getKeeper());
    ASSERT_TRUE(assignment);
    const auto path = assignment->fencePath();

    zk->removeRecursive(table->tablePath());
    for (const auto & recreated : {table->markerPath(), path})
    {
        zk->createAncestors(recreated);
        zk->create(recreated, "of somebody else", zkutil::CreateMode::Persistent);
    }
    faulty.forceFailureBeforeOperation();
    EXPECT_THROW(faulty.exists(path), Coordination::Exception);
    EXPECT_EQ(zk->get(path), "of somebody else");
    assignment.reset();
    EXPECT_EQ(zk->get(path), "of somebody else");
}

TEST_F(SharedMergeTreeJobsTest, JobIsGivenUpInItsOwnSession)
{
    const Strings parts{insert(), insert()};
    ZooKeeperWithFaultInjection faulty(zk, 0.0, 1, "test", nullptr);
    auto assignment = assign(first, *read(), makeJob(first, parts, "all_0_1_1"), faulty.getKeeper());
    ASSERT_TRUE(assignment);
    EXPECT_EQ(assignment->getSession(), zk);

    /// The client has lost its session, but the session of the job lives.
    faulty.forceFailureBeforeOperation();
    EXPECT_THROW(faulty.exists("/"), Coordination::Exception);
    ASSERT_FALSE(faulty.getKeeper());
    EXPECT_EQ(listJobs().size(), 1);
    assignment.reset();
    EXPECT_TRUE(listJobs().empty());

    auto predicate = read();
    EXPECT_THROW(
        jobs.tryAssign(
            faulty.getKeeper(), first.joined, predicate->getPartition("all"), {first.owner.epoch, 'f', 100}, makeJob(first, parts, "all_0_1_1")),
        Coordination::Exception);
}

TEST_F(SharedMergeTreeJobsTest, FailedCleanupEndsTheSession)
{
    const Strings parts{insert(), insert()};
    auto left = assign(first, *read(), makeJob(first, {parts[0]}, "all_0_0_1"));
    auto right = assign(first, *read(), makeJob(first, {parts[1]}, "all_1_1_1"));
    ASSERT_TRUE(left && right);
    hooked->fail_next_multi = true;
    const auto ended_before = ProfileEvents::global_counters[ProfileEvents::SharedMergeTreeSessionsEndedByFence];
    left.reset();
    EXPECT_FALSE(hooked->fail_next_multi);
    EXPECT_TRUE(zk->expired());
    EXPECT_TRUE(hooked->finalized_without_memory_limit);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::SharedMergeTreeSessionsEndedByFence], ended_before + 1);

    /// Nothing is sent after the end of the session, which has removed the node.
    hooked->fail_next_multi = true;
    right.reset();
    EXPECT_TRUE(hooked->fail_next_multi);
}

TEST_F(SharedMergeTreeJobsTest, KeeperWithoutMemoryPausesAllTables)
{
    using namespace std::chrono_literals;
    const Strings parts{insert(), insert()};
    const auto predicate = read();
    const auto job = makeJob(first, parts, "all_0_1_1");

    /// The pause is shared by all tests of this process.
    const auto pause = SharedMergeTreeKeeperBackoff::get(*zk);
    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE(pause->tryStart(start + 60s).run([] { return true; }));
    ASSERT_EQ(pause->tryStart().remainingPauseMs(), 0);

    hooked->refuse_next_multi = true;
    EXPECT_THROW(assign(first, *predicate, job), Coordination::Exception);
    EXPECT_FALSE(hooked->refuse_next_multi);
    EXPECT_GT(pause->tryStart().remainingPauseMs(), 0);
    EXPECT_TRUE(listJobs().empty());

    ASSERT_TRUE(pause->tryStart(start + 120s).run([] { return true; }));
}

/// The rules for inputs and targets are tested with the records.
TEST_F(SharedMergeTreeJobsTest, JobOfAnotherPartitionIsNotWritten)
{
    const Strings parts{insert(), insert()};
    const auto predicate = read();
    EXPECT_THROW(assign(first, *predicate, makeJob(first, {"other_0_0_0", "other_1_1_0"}, "other_0_1_1")), Exception);
    EXPECT_TRUE(listJobs().empty());
    EXPECT_TRUE(assign(first, *predicate, makeJob(first, parts, "all_0_1_1")));
}

TEST_F(SharedMergeTreeJobsTest, HandedOverJobStays)
{
    const Strings parts{insert(), insert()};
    auto assignment = assign(first, *read(), makeJob(first, parts, "all_0_1_1"));
    const auto path = assignment->handOver();
    EXPECT_EQ(path, assignment->fencePath());
    assignment.reset();
    EXPECT_TRUE(zk->exists(path));
}

TEST_F(SharedMergeTreeJobsTest, BlockNumbersIncludeTheBase)
{
    zk->create(table->blockNumbersPath("all"), serializeRecord(BlockNumbers{100, {}, {}}), zkutil::CreateMode::Persistent);
    zk->create(table->jobsPath("all"), "", zkutil::CreateMode::Persistent);
    const auto left = insert();
    ASSERT_EQ(left, "all_100_100_0");
    auto open = allocate();
    const auto right = insert();
    auto predicate = read();
    EXPECT_EQ(predicate->getPartition("all").committing_blocks.begin()->number, 101);
    EXPECT_FALSE(canMerge(*predicate, left, right));
}

TEST_F(SharedMergeTreeJobsTest, OnlyTheOpenEpochCanAssign)
{
    const Strings parts{insert(), insert()};
    auto predicate = read();
    auto recreated = second;
    ++recreated.joined.epoch_czxid;
    EXPECT_THROW(assign(recreated, *predicate, makeJob(second, parts, "all_0_1_1")), zkutil::KeeperMultiException);

    zk->removeRecursive(table->epochPath(second.owner.epoch));
    EXPECT_THROW(assign(second, *predicate, makeJob(second, parts, "all_0_1_1")), zkutil::KeeperMultiException);
    EXPECT_TRUE(listJobs().empty());
    EXPECT_TRUE(assign(first, *predicate, makeJob(first, parts, "all_0_1_1")));
}

TEST_F(SharedMergeTreeJobsTest, UnreadableJobIsNotFree)
{
    insert();
    const auto path = table->jobsPath("all") + "/" + AttemptID{second.owner.epoch, 'f', 7}.toString();
    zk->create(path, "format version: 2\n", zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(read(), Exception);
    zk->remove(path);
    EXPECT_NO_THROW(read());
    /// A job of another epoch, and a job of another partition.
    for (const auto & content : {makeJob(first, {"all_0_0_0"}, "all_0_0_1"), makeJob(second, {"other_0_0_0"}, "other_0_0_1")})
    {
        zk->create(path, serializeRecord(content), zkutil::CreateMode::Ephemeral);
        EXPECT_THROW(read(), Exception);
        zk->remove(path);
    }
    zk->create(table->jobsPath("all") + "/unknown", "", zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(read(), Exception);
}

TEST_F(SharedMergeTreeJobsTest, MutationOfAPart)
{
    const auto old = insert();
    const auto version = mutate();
    const auto fresh = insert();

    auto predicate = readForMutations();
    EXPECT_EQ(choose(*predicate, old), version);
    EXPECT_FALSE(choose(*predicate, fresh));
    /// Only one of them has the mutation behind it.
    EXPECT_FALSE(canMerge(*predicate, old, fresh));

    Job job = makeJob(second, {old}, fmt::format("{}_{}", old, version));
    job.type = "mutate";
    auto assignment = assign(second, *predicate, job);
    ASSERT_TRUE(assignment);
    EXPECT_FALSE(choose(*readForMutations(), old));

    commitMerge(second, *assignment, job);
    predicate = readForMutations();
    EXPECT_FALSE(choose(*predicate, job.target));
    EXPECT_TRUE(canMerge(*predicate, job.target, fresh));

    /// Two at once.
    mutate();
    const auto last = mutate();
    predicate = readForMutations();
    EXPECT_EQ(choose(*predicate, job.target), last);
    EXPECT_EQ(choose(*predicate, fresh), last);
}

TEST_F(SharedMergeTreeJobsTest, MutationCommittedBeforeTheFencesAreRead)
{
    const auto old = insert();
    auto mutation = allocateMutation();
    const auto fresh = insert();
    EXPECT_FALSE(canMerge(*read(), old, fresh));

    /// Its number is in no list of open blocks, and the first set of mutations does not have it.
    auto predicate = readForMutations([&] { commit(*mutation); });
    EXPECT_TRUE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_FALSE(canMerge(*predicate, old, fresh));
    /// An update could have ended before that list was read, so this mutation has to wait for the next look.
    EXPECT_FALSE(choose(*predicate, old));
    EXPECT_TRUE(choose(*readForMutations(), old));
}

TEST_F(SharedMergeTreeJobsTest, MutationWaitsForAnOpenUpdate)
{
    const auto part = insert();
    const auto first_version = mutate();
    auto open = allocate();
    const auto second_version = mutate();
    /// The rows of an open insert are not in this part.
    EXPECT_EQ(choose(*readForMutations(), part), second_version);
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// A logical error ends the process in the other builds.
    EXPECT_THROW(choose(*read(), part), Exception);
#endif

    zk->set(open->fencePath(), serializeCommittingBlockOpToString(CommittingBlock::Op::Update));
    EXPECT_EQ(choose(*readForMutations(), part), first_version);

    open.reset();
    EXPECT_EQ(choose(*readForMutations(), part), second_version);
}

TEST_F(SharedMergeTreeJobsTest, PatchPartsAreMerged)
{
    insert();
    const auto left = update();
    const auto right = update();
    auto predicate = readForPatches();
    EXPECT_TRUE(canUse(*predicate, left));
    EXPECT_TRUE(canUse(*predicate, right));
    EXPECT_TRUE(canMerge(*predicate, left, right));
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// Without the original partition, some checks would silently be left out. A logical error ends the process in the other builds.
    EXPECT_THROW(read({}, {}, {patch_partition}), Exception);
#endif
}

/// A part with a version between the two needs only the second patch.
TEST_F(SharedMergeTreeJobsTest, PatchPartsAreNotMergedOverAnInsert)
{
    insert();
    const auto left = update();
    auto open = allocate();
    const auto right = update();
    EXPECT_FALSE(canMerge(*readForPatches(), left, right));
    /// Not open any more, and not in the first set of parts.
    EXPECT_FALSE(canMerge(*readForPatches([&] { commit(*open); }), left, right));
    EXPECT_FALSE(canMerge(*readForPatches(), left, right));

    const auto next = update();
    EXPECT_TRUE(canMerge(*readForPatches(), right, next));
    allocate().reset();
    const auto last = update();
    EXPECT_TRUE(canMerge(*readForPatches(), next, last));
}

/// The mutation takes the patches below its number, so it could not take the merged one.
TEST_F(SharedMergeTreeJobsTest, PatchPartsAreNotMergedOverAMutation)
{
    insert();
    const auto left = update();
    auto mutation = allocateMutation();
    const auto right = update();
    EXPECT_FALSE(canMerge(*readForPatches(), left, right));
    auto predicate = readForPatches([&] { commit(*mutation); });
    EXPECT_TRUE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_FALSE(canMerge(*predicate, left, right));
    EXPECT_FALSE(canMerge(*readForPatches(), left, right));
}

TEST_F(SharedMergeTreeJobsTest, PatchPartsWaitForAnOlderUpdate)
{
    insert();
    auto older = allocateUpdate();
    const auto left = update();
    const auto right = update();
    EXPECT_FALSE(canUse(*readForPatches(), left));
    EXPECT_FALSE(canUse(*readForPatches(), right));
    older.reset();
    EXPECT_TRUE(canUse(*readForPatches(), left));
    EXPECT_TRUE(canMerge(*readForPatches(), left, right));
}

/// After an `ALTER` the same name can mean another column.
TEST_F(SharedMergeTreeJobsTest, PatchPartsOfDifferentStructuresAreNotMerged)
{
    insert();
    const auto left = update();
    zk->set("/t/metadata", "metadata of the next version");
    const auto right = update(/*metadata_version=*/ 1);
    const auto last = update(/*metadata_version=*/ 1);
    auto predicate = readForPatches();
    EXPECT_FALSE(canMerge(*predicate, left, right));
    EXPECT_TRUE(canMerge(*predicate, right, last));
}

/// In all of these the second update is committed first. A merge that applies only this one gives its result a higher version than the first one
/// has, so nobody would ever apply the first one.
TEST_F(SharedMergeTreeJobsTest, MergeWaitsForAnOlderUpdate)
{
    const auto part = insert();
    auto older = allocateUpdate();
    auto newer = allocateUpdate();
    const auto newer_version = commit(*newer);
    EXPECT_EQ(getPatches(*read(), part), std::vector<Int64>{});
    const auto older_version = commit(*older);
    EXPECT_EQ(getPatches(*read(), part), (std::vector{older_version, newer_version}));
}

TEST_F(SharedMergeTreeJobsTest, UpdateCommittedBeforeTheFencesAreRead)
{
    const auto part = insert();
    auto older = allocateUpdate();
    auto newer = allocateUpdate();
    const auto newer_version = commit(*newer);
    /// Like a replica that lags: only the second one is in its parts, and the first one is not open any more.
    Int64 older_version = 0;
    auto predicate = read([&] { older_version = commit(*older); });
    EXPECT_TRUE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_EQ(getPatches(*predicate, part), (std::vector{older_version, newer_version}));
}

TEST_F(SharedMergeTreeJobsTest, UpdateCommittedAfterTheFencesAreRead)
{
    const auto part = insert();
    auto older = allocateUpdate();
    auto newer = allocateUpdate();
    commit(*newer);
    auto predicate = read({}, [&] { commit(*older); });
    EXPECT_FALSE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_EQ(getPatches(*predicate, part), std::vector<Int64>{});
}

TEST_F(SharedMergeTreeJobsTest, PatchesNewerThanTheFencesAreNotApplied)
{
    const auto part = insert();
    std::unique_ptr<SharedMergeTreeKeeper::Update> older;
    std::unique_ptr<SharedMergeTreeKeeper::Update> newer;
    Int64 newer_version = 0;
    auto predicate = read({}, [&]
    {
        older = allocateUpdate();
        newer = allocateUpdate();
        newer_version = commit(*newer);
    });
    /// The open block below it is unknown.
    EXPECT_TRUE(predicate->getPartition("all").committing_blocks.empty());
    EXPECT_EQ(getPatches(*predicate, part), std::vector<Int64>{});
    older.reset();
    EXPECT_EQ(getPatches(*read(), part), std::vector{newer_version});
}

TEST_F(SharedMergeTreeJobsTest, PartitionWithoutNodes)
{
    const auto part = insert();
    auto predicate = read({}, {}, {"all", "other"});
    EXPECT_TRUE(canUse(*predicate, part));
    EXPECT_FALSE(canUse(*predicate, "other_0_0_0"));

    zk->remove(table->jobsPath("all"));
    EXPECT_THROW(jobs.read(*zk, {"all"}), Exception);
    EXPECT_THROW(read(), Exception);
    zk->remove(table->blockNumbersPath("all"));
    EXPECT_THROW(read(), Exception);
}

}
}
