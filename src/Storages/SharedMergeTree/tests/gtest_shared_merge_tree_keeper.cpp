#include <Storages/SharedMergeTree/SharedMergeTreeCleaner.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <atomic>
#include <future>
#include <thread>
#include <vector>
#include <base/scope_guard.h>
#include <gtest/gtest.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace SharedMergeTree
{
namespace
{

using JoinMode = SharedMergeTreeKeeper::JoinMode;
using RemoveResult = SharedMergeTreeKeeper::RemoveResult;
using DropAuthor = SharedMergeTreeKeeper::DropAuthor;
using DropResult = SharedMergeTreeKeeper::DropResult;
using OpenState = SharedMergeTreeKeeper::OpenState;
using Floor = SharedMergeTreeKeeper::Floor;
using Committed = SharedMergeTreeKeeper::Committed;
using Unknown = SharedMergeTreeKeeper::Unknown;
using Refused = SharedMergeTreeKeeper::Refused;
using Commit = SharedMergeTreeKeeper::Commit;
using Insert = SharedMergeTreeKeeper::Insert;
using Mutation = SharedMergeTreeKeeper::Mutation;
using Update = SharedMergeTreeKeeper::Update;
using ExistingToken = SharedMergeTreeKeeper::ExistingToken;
using TokenHashes = SharedMergeTreeKeeper::TokenHashes;
using TokenState = SharedMergeTreeKeeper::TokenState;
using TokenNodes = SharedMergeTreeKeeper::TokenNodes;

Floor pin(Int64 position)
{
    return {position, std::make_shared<Int64>(position)};
}

/// What is left of a drop after Keeper was compared with the object storage. Without that, the last replica may not leave.
DropResult dropCompared(
    const SharedMergeTreeKeeper & table, zkutil::ZooKeeper & zk, const String & replica, const Replica & owner, const LogEntry & close,
    DropAuthor author = DropAuthor::OwnEpoch, std::optional<SharedMergeTreeKeeper::Observation> observation = {},
    const std::optional<String> & data_directory = {})
{
    return table.dropReplica(zk, replica, owner, close, author, observation, data_directory, /*is_compared=*/ true);
}

/// Run a competing operation just before a particular Keeper multi.
class InterleavedKeeper final : public Coordination::TestKeeper
{
public:
    using TestKeeper::TestKeeper;

    String first_path;
    std::function<void()> before_read;
    std::function<void()> before_write;

    bool fail_after_multi = false;
    bool expire_after_multi = false;
    Coordination::Error expected_result = Coordination::Error::ZOK;
    bool reject_multi = false;
    bool protected_allocation = false;

    /// The reads and syncs in their order, with the paths.
    VectorWithMemoryTracking<Strings> reads;

    void sync(const String & path, Coordination::SyncCallback callback) override
    {
        reads.push_back({"sync", path});
        TestKeeper::sync(path, std::move(callback));
    }

    void get(const String & path, Coordination::GetCallback callback, Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        reads.push_back({"get", path});
        TestKeeper::get(path, std::move(callback), std::move(watch));
    }

    using TestKeeper::multi;
    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        if (!requests.empty() && dynamic_cast<const Coordination::GetRequest *>(requests.front().get()))
        {
            auto & read = reads.emplace_back(Strings{"multi-read"});
            for (const auto & request : requests)
                read.push_back(request->getPath());
        }
        if (std::exchange(reject_multi, false))
        {
            Coordination::MultiResponse refused;
            refused.error = Coordination::Error::ZOUTOFMEMORY;
            callback(refused);
            return;
        }
        if (std::exchange(fail_after_multi, false) || expire_after_multi)
        {
            protected_allocation = LockMemoryExceptionInThread::isBlocked(VariableContext::Global, true);
            /// Wait for Keeper to answer, then throw in the calling thread
            /// before it receives the path. A lost reply expires the session,
            /// a local allocation failure leaves it alive.
            auto applied = std::make_shared<std::promise<Coordination::Error>>();
            auto future = applied->get_future();
            TestKeeper::multi(requests, [applied](const Coordination::MultiResponse & response)
            {
                applied->set_value(response.error);
            });
            EXPECT_EQ(future.get(), expected_result);
            if (std::exchange(expire_after_multi, false))
            {
                finalize("Lost a Keeper reply");
                throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS);
            }
            throw std::bad_alloc();
        }
        if (before_write && !requests.empty() && dynamic_cast<const Coordination::CheckRequest *>(requests.front().get()))
            std::exchange(before_write, {})();
        if (before_read && !requests.empty() && requests.front()->getPath() == first_path
            && (dynamic_cast<const Coordination::GetRequest *>(requests.front().get())
                || dynamic_cast<const Coordination::ListRequest *>(requests.front().get())))
            std::exchange(before_read, {})();
        TestKeeper::multi(requests, std::move(callback));
    }
};

class SharedMergeTreeKeeperTest : public ::testing::Test
{
protected:
    explicit SharedMergeTreeKeeperTest(bool has_recovery = false) : table(marker, registry, has_recovery) { }

    zkutil::ZooKeeper::Ptr makeKeeper()
    {
        auto impl = std::make_unique<InterleavedKeeper>(zkutil::ZooKeeperArgs{});
        keeper = impl.get();
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::unique_ptr<Coordination::IKeeper>(std::move(impl)));
    }

    InterleavedKeeper * keeper = nullptr;
    zkutil::ZooKeeper::Ptr zk = makeKeeper();
    RootID root = SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
    SharedMergeTreeKeeper::Creation creation = SharedMergeTreeKeeper::reserveIncarnation(*zk, "/smt", root.root_id);
    TableMarker marker{creation.incarnation(), "/smt", root.root_id, 16, {}, {}};
    RegistryEntry registry{"/t", marker.incarnation, marker.root_id, "s3", "https://example.com", "test", "data/", 16, {}};
    SharedMergeTreeKeeper table;
    Replica owner{String(32, 'c'), String(32, 'd'), String(32, 'e'), {}, {}};
    Epoch record{"r1", owner.server, "localhost", 1, {}, 1, zk->getNegotiatedSessionTimeoutMS(), String(32, 'b'), {}};
    SharedMergeTreeKeeper::JoinedEpoch joined{};
    ZooKeeperWithFaultInjectionPtr client;

    LogEntry entry(const String & type, char kind, UInt64 counter) const
    {
        LogEntry result;
        result.type = type;
        result.epoch = owner.epoch;
        result.id = AttemptID{owner.epoch, kind, counter}.toString();
        result.replica = record.replica;
        result.created = 1;
        return result;
    }

    SharedMergeTreeKeeper::Observation observe(const String & epoch) const
    {
        auto reads = zk->get(Strings{table.epochPath(epoch), table.alivePath(epoch)});
        return {reads[0].stat.cversion, reads[1].stat.version};
    }

    SharedMergeTreeKeeper::Observation observe() const
    {
        return observe(owner.epoch);
    }

    LogEntry closeEntry(const String & author = {}) const
    {
        auto result = entry("close epoch", 'f', 1);
        if (!author.empty())
        {
            result.epoch = author;
            result.id = AttemptID{author, 'f', 0}.toString();
        }
        result.closed = owner.epoch;
        return result;
    }

    LogEntry createEntry() const
    {
        auto create = entry("create", 'f', 0);
        create.epoch = String(32, '9');
        create.id = AttemptID{create.epoch, 'f', 0}.toString();
        create.metadata = "metadata";
        create.columns = "columns";
        create.metadata_version = 0;
        return create;
    }

    SharedMergeTreeKeeper::Creation reserve() const
    {
        return SharedMergeTreeKeeper::reserveIncarnation(*zk, marker.root, marker.root_id);
    }

    SharedMergeTreeKeeper anotherTable(const String & path, const SharedMergeTreeKeeper::Creation & reservation) const
    {
        auto next_marker = marker;
        auto next_registry = registry;
        next_marker.incarnation = next_registry.incarnation = reservation.incarnation();
        next_registry.table_path = path;
        return SharedMergeTreeKeeper(next_marker, next_registry, /*has_recovery_=*/ false);
    }

    Coordination::Requests prepareAnother(const String & path) const
    {
        auto reservation = reserve();
        return anotherTable(path, reservation).prepareCreate(*zk, createEntry(), reservation);
    }

    String createAnother(const String & path) const
    {
        auto reservation = reserve();
        auto other = anotherTable(path, reservation);
        other.createTable(*zk, createEntry(), reservation);
        return other.markerPath();
    }

    LogEntry insertEntry(Int64 block, UInt64 counter = 0) const
    {
        auto result = entry("insert", 'i', counter);
        auto & part = result.added.emplace_back().part;
        part.name = fmt::format("all_{}_{}_0", block, block);
        part.uid = result.id;
        part.checksum = String(32, 'A');
        part.storage = "packed";
        part.metadata_end = 10;
        part.index_end = 20;
        part.metadata_hash = String(32, '0');
        part.own_blobs = 1;
        part.own_bytes = 100;
        part.blobs.push_back({AttemptID::parse(result.id).blobKey(marker.incarnation, marker.shards, 0), 100, "data.packed"});
        return result;
    }

    void SetUp() override
    {
        client = std::make_shared<ZooKeeperWithFaultInjection>(zk);
        ASSERT_EQ(root.root_id, String(32, 'b'));
        table.createTable(*zk, createEntry(), creation);
        joined = table.join(*zk, owner, record, JoinMode::Create);
    }

    auto allocate()
    {
        return std::get<std::unique_ptr<Insert>>(table.allocateInsert(client, joined, "all", {}));
    }

    LogEntry insertWithTokens(const Insert & insert, UInt64 counter, const TokenHashes & hashes) const
    {
        auto result = insertEntry(insert.blockNumber(), counter);
        result.tokens = hashes;
        return result;
    }

    /// As `DROP PARTITION` does for the blocks of the parts that it removes.
    void voidBlocks(VectorWithMemoryTracking<BlockRange> ranges) const
    {
        const auto path = table.blockNumbersPath("all");
        auto numbers = parseRecord<BlockNumbers>(zk->get(path));
        numbers.void_ranges = std::move(ranges);
        zk->set(path, serializeRecord(numbers));
    }

    VectorWithMemoryTracking<RemovedPart> insertParts(size_t count)
    {
        VectorWithMemoryTracking<RemovedPart> result;
        for (size_t i = 0; i < count; ++i)
        {
            auto insert = allocate();
            auto change = insertWithTokens(*insert, insert->blockNumber(), {fmt::format("all_{}", insert->blockNumber())});
            EXPECT_TRUE(std::holds_alternative<Committed>(insert->send(change, pin(0))));
            result.push_back(change.added.front().part);
        }
        return result;
    }

    LogEntry dropEntry(VectorWithMemoryTracking<RemovedPart> parts, BlockRange range, UInt64 number = 1) const
    {
        LogEntry result;
        result.type = "drop";
        result.epoch = owner.epoch;
        result.id = AttemptID{owner.epoch, 'f', number}.toString();
        result.replica = "r1";
        result.created = 1;
        result.removed = std::move(parts);
        result.void_ranges.push_back({range, "all"});
        return result;
    }

    auto readPartition() const
    {
        return table.readPartitions(*zk, joined, {"all"});
    }

    auto readTokens(const TokenHashes & hashes, const String & uid = {}) const
    {
        return table.readTokens(*zk, joined, "all", hashes, uid);
    }

    /// Tokens of the rows of one part each, without the part.
    TokenHashes createTokens(size_t count) const
    {
        TokenHashes result;
        for (size_t i = 0; i < count; ++i)
        {
            result.push_back(fmt::format("all_{}", i));
            const auto name = fmt::format("all_{}_{}_0", i, i);
            zk->create(table.tokenPath(result.back()),
                serializeRecord(Token{name, AttemptID{owner.epoch, 'i', i}.toString(), static_cast<Int64>(i), {}}), zkutil::CreateMode::Persistent);
        }
        return result;
    }

    Token readToken(const String & hash) const
    {
        return parseRecord<Token>(zk->get(table.tokenPath(hash)));
    }

    void closeForCleanup()
    {
        const auto path = table.epochPath(owner.epoch);
        zk->remove(path + "/active");
        zk->multi({
            zkutil::makeRemoveRequest(path + "/alive", -1),
            zkutil::makeRemoveRequest(path + "/position", -1),
            zkutil::makeRemoveRequest(path, -1),
            zkutil::makeCreateRequest("/t/closed_epochs/" + owner.epoch, serializeRecord(ClosedEpoch{1, {}}), zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest("/t/log/log-", serializeRecord(closeEntry()), zkutil::CreateMode::PersistentSequential)});
    }

    void expectUnknown(SharedMergeTreeKeeper::Insert & insert, Int64 applied = 0)
    {
        auto result = insert.send(insertEntry(insert.blockNumber()), pin(applied));
        ASSERT_TRUE(std::holds_alternative<Unknown>(result));
        EXPECT_TRUE(std::get<Unknown>(result).error);
        ASSERT_TRUE(insert.mayBeCommitted());
    }

    LogEntry prepareMerge()
    {
        auto merge = entry("merge", 'm', 0);
        const auto entries = static_cast<Int64>(zk->getChildren(table.logPath()).size());
        for (Int64 i = 0; i < 2; ++i)
        {
            auto insert = allocate();
            auto change = insertEntry(i, i);
            EXPECT_EQ(std::get<Committed>(insert->send(change, pin(i))).sequence, entries + i);
            merge.removed.push_back(change.added.front().part);
        }
        auto & part = merge.added.emplace_back().part;
        part = insertEntry(0).added.front().part;
        part.name = "all_0_1_1";
        part.uid = merge.id;
        part.blobs.front().key = AttemptID::parse(part.uid).blobKey(marker.incarnation, marker.shards, 0);
        return merge;
    }

    /// Creates the nodes of a partition, as the first insert into it does.
    void createPartition(const String & partition)
    {
        std::ignore = table.allocateInsert(client, joined, partition, {});
    }

    std::unique_ptr<Mutation> allocateMutation(const SharedMergeTreeKeeper::MutationsView & view, UInt64 number = 1)
    {
        return table.allocateMutation(client, joined, view, view.partitions, AttemptID{owner.epoch, 'f', number});
    }

    LogEntry mutationEntry(const Mutation & mutation, UInt64 number = 1) const
    {
        auto result = entry("mutation", 'f', number);
        result.mutation = SharedMergeTree::Mutation{mutation.mutationID(), "text " + mutation.mutationID()};
        return result;
    }

    std::unique_ptr<Update> allocateUpdate(const Strings & partitions, UInt64 number = 1)
    {
        return table.allocateUpdate(client, joined, partitions, AttemptID{owner.epoch, 'f', number});
    }

    static String patchPartition(const String & original)
    {
        return "patch-" + String(32, '7') + "-" + original;
    }

    /// With a part for each block that `allocatePatches` has given for `partitions`.
    LogEntry updateEntry(const Update & update, const Strings & partitions, UInt64 number = 1) const
    {
        auto result = entry("update", 'f', number);
        for (size_t i = 0; i < partitions.size(); ++i)
        {
            const auto & partition = partitions[i];
            const auto block = update.patchBlockNumbers().at(i);
            const AttemptID id{owner.epoch, 'u', i};
            auto part = insertEntry(0).added.front().part;
            part.name = fmt::format("{}_{}_{}_0_{}", partition, block, block, update.blockNumbers().at(getOriginalPartitionIdOfPatch(partition)));
            part.uid = id.toString();
            part.blobs.front().key = id.blobKey(marker.incarnation, marker.shards, 0);
            result.added.push_back({part, {}});
        }
        return result;
    }

    size_t countBlocks(const String & partition) const
    {
        return zk->getChildren(table.blockNumbersPath(partition)).size();
    }

    auto acquireJob(const LogEntry & merge, UInt64 number = 1)
    {
        Job job{"merge", merge.id, merge.added.empty() ? "all_0_1_1" : merge.added.front().part.name, {"all_0_0_0", "all_1_1_0"}, 1, {}};
        auto path = table.jobsPath("all") + "/" + AttemptID{owner.epoch, 'f', number}.toString();
        zk->create(path, serializeRecord(job), zkutil::CreateMode::Ephemeral);
        return table.adoptFence(client, zk, joined, path);
    }
};

TEST_F(SharedMergeTreeKeeperTest, CreateJoinInsert)
{
    EXPECT_EQ(SharedMergeTreeKeeper::initializeRoot(*zk, marker.root, String(32, 'f')).root_id, marker.root_id);
    EXPECT_EQ(parseRecord<LogEntry>(zk->get(table.logPath(0))).type, "create");
    EXPECT_EQ(zk->get(table.metadataPath()), "metadata");
    EXPECT_EQ(zk->get(table.columnsPath()), "columns");
    EXPECT_TRUE(zk->getChildren(table.detachedPath()).empty());
    EXPECT_EQ(parseRecord<Position>(zk->get(table.positionPath(owner.epoch))).applied, -1);
    EXPECT_EQ(parseRecord<Replica>(zk->get(table.replicaPath("r1"))).table_uuid, owner.table_uuid);
    auto insert = allocate();
    EXPECT_EQ(insert->blockNumber(), 0);
    auto change = insertEntry(insert->blockNumber());
    ASSERT_TRUE(zk->exists(insert->fencePath()));
    EXPECT_EQ(std::get<Committed>(insert->send(change, pin(0))).sequence, 1);
    EXPECT_FALSE(zk->exists(insert->fencePath()));
    EXPECT_EQ(zk->get("/t/parts/all_0_0_0"), serializeRecord(change.added[0].part));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(change));
    EXPECT_EQ(allocate()->blockNumber(), 1);
}

TEST_F(SharedMergeTreeKeeperTest, InsertOptimizedBlock)
{
    auto insert = allocate();
    auto change = insertEntry(insert->blockNumber());
    auto & part = change.added.front().part;
    part.name = "all_0_0_1";
    EXPECT_EQ(std::get<Committed>(insert->send(change, pin(0))).sequence, 1);
    EXPECT_EQ(zk->get("/t/parts/all_0_0_1"), serializeRecord(part));
}

TEST_F(SharedMergeTreeKeeperTest, InsertRequiresExactBlock)
{
    auto insert = allocate();
    auto change = insertEntry(insert->blockNumber());
    for (const auto * name : {"other_0_0_1", "all_0_1_1", "all_1_1_1", "all_0_0_2", "all_0_0_0_1"})
    {
        change.added.front().part.name = name;
        EXPECT_THROW(insert->send(change, pin(0)), Exception);
        EXPECT_TRUE(zk->exists(insert->fencePath()));
        EXPECT_FALSE(insert->mayBeCommitted());
    }
}

TEST_F(SharedMergeTreeKeeperTest, PartitionAndJobsStartTogether)
{
    Coordination::Stat blocks;
    Coordination::Stat jobs;
    auto first = allocate();
    ASSERT_TRUE(zk->exists(table.blockNumbersPath("all"), &blocks));
    ASSERT_TRUE(zk->exists(table.jobsPath("all"), &jobs));
    EXPECT_EQ(blocks.czxid, jobs.czxid);
    EXPECT_EQ(jobs.ephemeralOwner, 0);
    EXPECT_EQ(first->blockNumber(), 0);

    zk->set(table.jobsPath("all"), "", jobs.version);
    SharedMergeTreeKeeper reopened(marker, registry, /*has_recovery_=*/ false);
    auto second = std::get<std::unique_ptr<Insert>>(reopened.allocateInsert(client, joined, "all", {}));
    EXPECT_EQ(second->blockNumber(), 1);
    Coordination::Stat after;
    EXPECT_TRUE(zk->exists(table.jobsPath("all"), &after));
    EXPECT_EQ(after.czxid, jobs.czxid);
    EXPECT_EQ(after.version, jobs.version + 1);
    EXPECT_THROW(table.jobsPath("a/b"), Exception);
    EXPECT_THROW(table.jobsPath("p.q"), Exception);
    EXPECT_THROW(table.blockNumbersPath("p.q"), Exception);
    EXPECT_EQ(table.jobsPath("A-1"), "/t/jobs/A-1");
}

TEST_F(SharedMergeTreeKeeperTest, InsertCreatesTokens)
{
    EXPECT_TRUE(table.findTokens(*client, {}).empty());
    EXPECT_TRUE(table.findTokens(*client, {"all_1", "all_2"}).empty());
    auto before = readTokens({"all_1"});
    EXPECT_TRUE(before.epoch_open);
    EXPECT_EQ(before.tokens.at(0).state, TokenState::Missing);

    allocate();
    auto insert = std::get<std::unique_ptr<Insert>>(table.allocateInsert(client, joined, "all", {"all_1", "all_2"}));
    ASSERT_EQ(insert->blockNumber(), 1);
    auto change = insertWithTokens(*insert, 0, {"all_1", "all_2"});
    ASSERT_EQ(std::get<Committed>(insert->send(change, pin(0))).sequence, 1);

    EXPECT_EQ(parseRecord<LogEntry>(zk->get(table.logPath(1))).tokens, change.tokens);
    for (const auto & hash : change.tokens)
    {
        auto token = readToken(hash);
        EXPECT_EQ(token.name, "all_1_1_0");
        EXPECT_EQ(token.uid, change.id);
        EXPECT_EQ(token.block, 1);
    }

    EXPECT_EQ(table.findTokens(*client, {"all_3", "all_2", "all_1"}), (TokenHashes{"all_2", "all_1"}));
    auto view = readTokens({"all_3", "all_2"}, insertEntry(0, 7).id);
    ASSERT_EQ(view.tokens.size(), 2);
    EXPECT_EQ(view.tokens[0].hash, "all_3");
    EXPECT_EQ(view.tokens[0].state, TokenState::Missing);
    EXPECT_EQ(view.tokens[1].hash, "all_2");
    EXPECT_EQ(view.tokens[1].state, TokenState::Duplicate);
    EXPECT_EQ(readTokens({"all_1"}, change.id).tokens.at(0).state, TokenState::Own);
}

TEST_F(SharedMergeTreeKeeperTest, ExistingTokenAllocatesNothing)
{
    auto insert = allocate();
    ASSERT_TRUE(std::holds_alternative<Committed>(insert->send(insertWithTokens(*insert, 0, {"all_2"}), pin(0))));

    auto result = table.allocateInsert(client, joined, "all", {"all_1", "all_2", "all_3"});
    ASSERT_TRUE(std::holds_alternative<ExistingToken>(result));
    EXPECT_EQ(std::get<ExistingToken>(result).hash, "all_2");
    EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("all")).empty());
    EXPECT_EQ(allocate()->blockNumber(), 1);
}

TEST_F(SharedMergeTreeKeeperTest, ConflictingTokenRollsBackInsert)
{
    auto first = allocate();
    auto second = allocate();
    ASSERT_TRUE(std::holds_alternative<Committed>(first->send(insertWithTokens(*first, 0, {"all_2"}), pin(0))));

    auto refused = std::get<Refused>(second->send(insertWithTokens(*second, 1, {"all_1", "all_2"}), pin(0)));
    EXPECT_EQ(refused.reason, Refused::Reason::Token);
    EXPECT_EQ(refused.code, Coordination::Error::ZNODEEXISTS);
    EXPECT_EQ(refused.path, table.tokenPath("all_2"));
    EXPECT_FALSE(second->mayBeCommitted());
    EXPECT_FALSE(zk->exists(table.tokenPath("all_1")));
    EXPECT_FALSE(zk->exists("/t/parts/all_1_1_0"));
    EXPECT_FALSE(zk->exists(table.logPath(2)));
    EXPECT_EQ(readToken("all_2").block, 0);
}

TEST_F(SharedMergeTreeKeeperTest, ReplaceOnlyVoidTokens)
{
    for (UInt64 i = 0; i < 3; ++i)
    {
        auto insert = allocate();
        ASSERT_TRUE(std::holds_alternative<Committed>(insert->send(insertWithTokens(*insert, i, {fmt::format("all_{}", i)}), pin(0))));
    }
    /// Ranges can touch and overlap.
    voidBlocks({{5, 9}, {0, 0}, {0, 1}});

    const TokenHashes hashes{"all_0", "all_1", "all_2", "all_3"};
    auto view = readTokens(hashes);
    EXPECT_EQ(view.tokens.at(0).state, TokenState::Void);
    EXPECT_EQ(view.tokens.at(1).state, TokenState::Void);
    EXPECT_EQ(view.tokens.at(2).state, TokenState::Duplicate);
    EXPECT_EQ(view.tokens.at(3).state, TokenState::Missing);
    /// The rows were committed, whatever a later statement did.
    EXPECT_EQ(readTokens({"all_0"}, insertEntry(0, 0).id).tokens.at(0).state, TokenState::Own);

    /// A view does not permit replacing a token whose rows are in the table.
    auto duplicate = allocate();
    auto refused = std::get<Refused>(duplicate->send(insertWithTokens(*duplicate, 3, hashes), pin(0), {}, &view));
    EXPECT_EQ(refused.reason, Refused::Reason::Token);
    EXPECT_EQ(refused.path, table.tokenPath("all_2"));
    EXPECT_EQ(readToken("all_0").block, 0);

    /// Without a view nothing is replaced.
    auto blind = allocate();
    EXPECT_EQ(std::get<Refused>(blind->send(insertWithTokens(*blind, 3, {"all_0"}), pin(0))).reason, Refused::Reason::Token);

    auto insert = std::get<std::unique_ptr<Insert>>(table.allocateInsert(client, joined, "all", {"all_3"}));
    auto change = insertWithTokens(*insert, 3, {"all_0", "all_1", "all_3"});
    ASSERT_TRUE(std::holds_alternative<Committed>(insert->send(change, pin(0), {}, &view)));
    auto after = readTokens(hashes, change.id);
    for (size_t i : {0, 1, 3})
    {
        EXPECT_EQ(after.tokens.at(i).state, TokenState::Own);
        EXPECT_NE(after.tokens.at(i).czxid, view.tokens.at(i).czxid);
        EXPECT_EQ(readToken(hashes[i]).block, insert->blockNumber());
    }
    EXPECT_EQ(after.tokens.at(2).state, TokenState::Duplicate);
}

TEST_F(SharedMergeTreeKeeperTest, OneOfTwoRetriesReplacesVoidToken)
{
    auto original = allocate();
    ASSERT_TRUE(std::holds_alternative<Committed>(original->send(insertWithTokens(*original, 0, {"all_1"}), pin(0))));
    voidBlocks({{0, 0}});

    const auto view = readTokens({"all_1"});
    auto winner = allocate();
    auto loser = allocate();
    auto change = insertWithTokens(*winner, 1, {"all_1"});
    ASSERT_TRUE(std::holds_alternative<Committed>(winner->send(change, pin(0), {}, &view)));
    auto refused = std::get<Refused>(loser->send(insertWithTokens(*loser, 2, {"all_1"}), pin(0), {}, &view));
    EXPECT_EQ(refused.reason, Refused::Reason::Token);
    EXPECT_EQ(refused.path, table.tokenPath("all_1"));
    EXPECT_EQ(readToken("all_1").uid, change.id);
    EXPECT_EQ(readTokens({"all_1"}).tokens.at(0).state, TokenState::Duplicate);

    /// The cleaner has removed the token. Only a new view shows that it is missing.
    zk->remove(table.tokenPath("all_1"));
    auto late = allocate();
    EXPECT_EQ(std::get<Refused>(late->send(insertWithTokens(*late, 2, {"all_1"}), pin(0), {}, &view)).reason, Refused::Reason::Token);
}

TEST_F(SharedMergeTreeKeeperTest, ReplacedTokenNeedsCurrentVoidRanges)
{
    auto original = allocate();
    ASSERT_TRUE(std::holds_alternative<Committed>(original->send(insertWithTokens(*original, 0, {"all_1"}), pin(0))));
    voidBlocks({{0, 0}});
    const auto view = readTokens({"all_1"});
    voidBlocks({});

    auto insert = allocate();
    auto refused = std::get<Refused>(insert->send(insertWithTokens(*insert, 1, {"all_1"}), pin(0), {}, &view));
    EXPECT_EQ(refused.reason, Refused::Reason::Token);
    EXPECT_EQ(refused.code, Coordination::Error::ZBADVERSION);
    EXPECT_EQ(refused.path, table.blockNumbersPath("all"));
    EXPECT_EQ(readToken("all_1").block, 0);
    EXPECT_EQ(readTokens({"all_1"}).tokens.at(0).state, TokenState::Duplicate);
}

TEST_F(SharedMergeTreeKeeperTest, OnlyHolderRemovesLease)
{
    const auto first = table.takeLease(*zk, joined);
    ASSERT_TRUE(first && first->is_own);
    EXPECT_EQ(parseRecord<Cleaner>(zk->get(table.cleanerPath())).epoch, owner.epoch);
    /// The reply to the first request can have been lost.
    const auto again = table.takeLease(*zk, joined);
    ASSERT_TRUE(again && again->is_own);
    EXPECT_EQ(again->czxid, first->czxid);

    table.removeLease(*zk, joined, *first);
    EXPECT_FALSE(zk->exists(table.cleanerPath()));
    table.removeLease(*zk, joined, *first);

    /// An earlier session of the same epoch, and another replica in the same session.
    for (const auto & [epoch, mode] : {std::pair(owner.epoch, zkutil::CreateMode::Persistent), std::pair(String(32, '7'), zkutil::CreateMode::Ephemeral)})
    {
        zk->create(table.cleanerPath(), serializeRecord(Cleaner{epoch, {}}), mode);
        const auto other = table.takeLease(*zk, joined);
        ASSERT_TRUE(other);
        EXPECT_FALSE(other->is_own);
        table.removeLease(*zk, joined, *first);
        EXPECT_TRUE(zk->exists(table.cleanerPath()));
        table.removeLease(*zk, joined, *other);
        EXPECT_FALSE(zk->exists(table.cleanerPath()));
    }

    closeForCleanup();
    EXPECT_THROW(table.takeLease(*zk, joined), Coordination::Exception);
    EXPECT_FALSE(zk->exists(table.cleanerPath()));
}

TEST_F(SharedMergeTreeKeeperTest, RemoveExactlyTheseTokens)
{
    const auto hashes = createTokens(251);
    auto nodes = table.listTokens(*zk, [&](const String & hash) { return hash == hashes[250]; });
    ASSERT_EQ(nodes.size(), 250);
    for (const auto & node : nodes)
    {
        Coordination::Stat stat;
        ASSERT_TRUE(zk->exists(table.tokenPath(node.hash), &stat));
        EXPECT_EQ(node.czxid, stat.czxid);
        EXPECT_EQ(node.ctime, stat.ctime);
    }

    /// Another cleaner was faster, and a retry has replaced a void token. The version of the new node is 0 again.
    const auto gone = nodes[3].hash;
    const auto replaced = nodes[120].hash;
    zk->remove(table.tokenPath(gone));
    const auto data = zk->get(table.tokenPath(replaced));
    zk->remove(table.tokenPath(replaced));
    zk->create(table.tokenPath(replaced), data, zkutil::CreateMode::Persistent);

    const auto lease = table.takeLease(*zk, joined);
    ASSERT_TRUE(lease && lease->is_own);
    EXPECT_TRUE(table.removeTokens(*zk, joined, *lease, nodes));
    auto left = zk->getChildren("/t/deduplication_hashes");
    std::ranges::sort(left);
    Strings expected{replaced, hashes[250]};
    std::ranges::sort(expected);
    EXPECT_EQ(left, expected);
}

TEST_F(SharedMergeTreeKeeperTest, NoTokensRemovedWithoutLease)
{
    const auto hashes = createTokens(2);
    const auto nodes = table.readTokenNodes(*zk, {hashes[1], "all_missing", hashes[0]});
    ASSERT_EQ(nodes.size(), 2);
    EXPECT_EQ(nodes[0].hash, hashes[1]);

    const auto lost = table.takeLease(*zk, joined);
    ASSERT_TRUE(lost);
    table.removeLease(*zk, joined, *lost);
    EXPECT_FALSE(table.removeTokens(*zk, joined, *lost, nodes));
    const auto lease = table.takeLease(*zk, joined);
    ASSERT_TRUE(lease);
    EXPECT_FALSE(table.removeTokens(*zk, joined, *lost, nodes));
    EXPECT_EQ(zk->getChildren("/t/deduplication_hashes").size(), 2);

    /// Another table can use the path by now.
    auto other = joined;
    ++other.marker_czxid;
    EXPECT_THROW(table.removeTokens(*zk, other, *lease, nodes), Exception);
    EXPECT_THROW(table.removeTokens(*zk, joined, *lease, nodes, [] { throw std::runtime_error("cancelled"); }), std::runtime_error);
    EXPECT_EQ(zk->getChildren("/t/deduplication_hashes").size(), 2);
    EXPECT_TRUE(table.removeTokens(*zk, joined, *lease, nodes));
    EXPECT_TRUE(zk->getChildren("/t/deduplication_hashes").empty());
}

TEST_F(SharedMergeTreeKeeperTest, OldTokensByCountAndAge)
{
    SharedMergeTreeKnownTokens tokens;
    auto old = [&](UInt64 window, UInt64 window_seconds)
    {
        TokenHashes result;
        for (const auto & node : tokens.getOld(window, window_seconds))
            result.push_back(node.hash);
        return result;
    };
    EXPECT_TRUE(old(0, 0).empty());

    /// One each second.
    for (Int64 i = 0; i < 5; ++i)
        tokens.add({fmt::format("all_{}", i), 10 + i, 1000 * i});
    EXPECT_TRUE(old(5, 4).empty());
    EXPECT_TRUE(old(5, std::numeric_limits<UInt64>::max()).empty());
    EXPECT_EQ(old(3, 4), (TokenHashes{"all_0", "all_1"}));
    EXPECT_EQ(old(5, 2), (TokenHashes{"all_0", "all_1"}));
    EXPECT_EQ(old(1, 2), (TokenHashes{"all_0", "all_1", "all_2", "all_3"}));
    EXPECT_EQ(old(0, 4).size(), 5);

    /// A retry has replaced a void token. The old node can be seen later than the new one.
    tokens.add({"all_0", 20, 9000});
    tokens.add({"all_0", 10, 0});
    tokens.remove({"all_0", 10, 0});
    EXPECT_EQ(old(5, 5), (TokenHashes{"all_1", "all_2", "all_3"}));
    tokens.remove({"all_0", 20, 9000});
    EXPECT_FALSE(tokens.contains("all_0"));
    EXPECT_TRUE(old(5, 5).empty());

    /// The clock of the next leader of Keeper is behind. Its tokens are the newest ones nevertheless.
    tokens.add({"all_5", 30, 500});
    tokens.add({"all_6", 31, 600});
    EXPECT_EQ(old(2, 100), (TokenHashes{"all_1", "all_2", "all_3", "all_4"}));
    EXPECT_TRUE(old(6, 1).empty());
    tokens.add({"all_7", 32, 3500});
    EXPECT_EQ(old(7, 1), (TokenHashes{"all_1", "all_2", "all_5", "all_6"}));
}

TEST_F(SharedMergeTreeKeeperTest, TokensAreReadAtOnceAfterSync)
{
    /// `TestKeeper` never lags, so only the requests themselves show this. A lagging node could show a token whose rows
    /// were removed by an acknowledged statement, and so could a token that is read before the void ranges.
    keeper->reads.clear();
    readTokens({"all_1", "all_2"});
    const VectorWithMemoryTracking<Strings> expected{
        {"sync", "/t"},
        {"multi-read", table.markerPath(), table.epochPath(joined.epoch), table.blockNumbersPath("all"),
            table.tokenPath("all_1"), table.tokenPath("all_2")}};
    EXPECT_EQ(keeper->reads, expected);
}

TEST_F(SharedMergeTreeKeeperTest, HashBeginsWithPartition)
{
    auto refuses = [](auto && call)
    {
        try
        {
            call();
        }
        catch (const Exception & e)
        {
            return e.code() == ErrorCodes::BAD_ARGUMENTS;
        }
        return false;
    };
    for (const String hash : {"1", "all", "other_1"})
    {
        EXPECT_TRUE(refuses([&] { table.allocateInsert(client, joined, "all", {hash}); }));
        EXPECT_TRUE(refuses([&] { readTokens({hash}); }));
        auto insert = allocate();
        EXPECT_TRUE(refuses([&] { insert->send(insertWithTokens(*insert, 0, {"all_1", hash}), pin(0)); }));
    }
    EXPECT_TRUE(zk->getChildren("/t/deduplication_hashes").empty());
}

TEST_F(SharedMergeTreeKeeperTest, OwnTokenProvesCommitUnderClosedEpoch)
{
    auto insert = allocate();
    auto change = insertWithTokens(*insert, 0, {"all_1"});
    ASSERT_TRUE(std::holds_alternative<Committed>(insert->send(change, pin(0))));
    closeForCleanup();

    auto view = readTokens({"all_1", "all_2"}, change.id);
    EXPECT_FALSE(view.epoch_open);
    EXPECT_EQ(view.tokens.at(0).state, TokenState::Own);
    EXPECT_EQ(view.tokens.at(1).state, TokenState::Missing);

    /// A table that reuses the path proves nothing about this one.
    auto other = joined;
    ++other.marker_czxid;
    EXPECT_THROW(table.readTokens(*zk, other, "all", {"all_1"}, change.id), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, StaleMetadataRollsBackFenceRemoval)
{
    auto insert = allocate();
    auto fence = insert->fencePath();
    zk->set("/t/metadata", "changed");
    EXPECT_EQ(std::get<Refused>(insert->send(insertEntry(0), pin(0))).reason, Refused::Reason::Metadata);
    EXPECT_FALSE(insert->mayBeCommitted());
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
    EXPECT_TRUE(zk->exists(fence));
    insert.reset();
    EXPECT_FALSE(zk->exists(fence));
}

TEST_F(SharedMergeTreeKeeperTest, CreateFenceIsUniqueEvenOnClonedMachines)
{
    const auto random = UUIDHelpers::generateV4();
    auto first = SharedMergeTreeKeeper::reserveIncarnation(*zk, marker.root, marker.root_id, random);
    auto second = SharedMergeTreeKeeper::reserveIncarnation(*zk, marker.root, marker.root_id, random);
    EXPECT_NE(first.fencePath(), second.fencePath());
    EXPECT_NE(first.incarnation(), second.incarnation());
    auto other = anotherTable("/test", first);
    ASSERT_THROW(other.createTable(*zk, createEntry(), second), Exception);
    EXPECT_TRUE(zk->exists(second.fencePath()));
    second.cancel(*zk);
    EXPECT_TRUE(second.wasRefused());
    EXPECT_FALSE(zk->exists(second.fencePath()));
    auto stale = other.prepareCreate(*zk, createEntry(), first);
    EXPECT_THROW(other.prepareCreate(*zk, createEntry(), first), Exception);
    EXPECT_FALSE(other.resolveCreate(*zk, first));
    EXPECT_FALSE(first.wasRefused());
    EXPECT_FALSE(zk->exists(first.fencePath()));
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_FALSE(zk->exists(other.tablePath()));
}

TEST_F(SharedMergeTreeKeeperTest, CancelUnusedCreationAfterPathWasTaken)
{
    auto reservation = reserve();
    auto other = anotherTable("/other", reservation);
    createAnother("/other");
    ASSERT_THROW(other.createTable(*zk, createEntry(), reservation), Coordination::Exception);
    EXPECT_FALSE(reservation.wasRefused());
    EXPECT_TRUE(zk->exists(reservation.fencePath()));
    EXPECT_FALSE(other.resolveCreate(*zk, reservation));
    EXPECT_TRUE(reservation.wasRefused());
    EXPECT_FALSE(zk->exists(reservation.fencePath()));
    EXPECT_THROW(other.prepareCreate(*zk, createEntry(), reservation), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, RecoverCreateByRegistry)
{
    for (bool dropped : {false, true})
    {
        auto reservation = reserve();
        auto other = anotherTable(dropped ? "/dropped_table" : "/other", reservation);
        zk->multi(other.prepareCreate(*zk, createEntry(), reservation));
        ASSERT_FALSE(zk->exists(reservation.fencePath()));
        if (dropped)
        {
            other.join(*zk, owner, record, JoinMode::Create);
            ASSERT_EQ(dropCompared(other, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
        }
        EXPECT_TRUE(other.resolveCreate(*zk, reservation));
        EXPECT_TRUE(other.resolveCreate(*zk, reservation));
    }
}

TEST_F(SharedMergeTreeKeeperTest, LostCreateIsNotARefusal)
{
    auto reservation = reserve();
    auto other = anotherTable("/other", reservation);
    auto stale = other.prepareCreate(*zk, createEntry(), reservation);
    zk->remove(reservation.fencePath());
    EXPECT_FALSE(other.resolveCreate(*zk, reservation));
    EXPECT_FALSE(reservation.wasRefused());
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);

    auto refused = reserve();
    auto nested = anotherTable("/t/nested", refused);
    EXPECT_THROW(nested.createTable(*zk, createEntry(), refused), Exception);
    EXPECT_TRUE(refused.wasRefused());
    EXPECT_FALSE(zk->exists(refused.fencePath()));
    EXPECT_FALSE(zk->exists(nested.tablePath()));
}

TEST_F(SharedMergeTreeKeeperTest, CreationLosesItsRoot)
{
    auto reservation = reserve();
    auto other = anotherTable("/other", reservation);
    auto stale = other.prepareCreate(*zk, createEntry(), reservation);
    auto data = zk->get("/smt/id");
    zk->remove("/smt/id");
    zk->create("/smt/id", data, zkutil::CreateMode::Persistent);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_FALSE(zk->exists("/other"));
    EXPECT_TRUE(zk->exists(reservation.fencePath()));
    EXPECT_FALSE(other.resolveCreate(*zk, reservation));
}

TEST_F(SharedMergeTreeKeeperTest, JoinRaisesEpochVersion)
{
    auto path = "/t/epochs";
    Coordination::Stat before;
    zk->get(path, &before);
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    table.join(*zk, next, record, JoinMode::Attach, &close);
    Coordination::Stat after;
    zk->get(path, &after);
    EXPECT_EQ(after.version, before.version + 1);
}

TEST_F(SharedMergeTreeKeeperTest, TwoReplicasLeaveTogether)
{
    auto other = owner;
    other.epoch = table.newEpoch(*zk);
    auto second = record;
    second.replica = "r2";
    table.join(*zk, other, second, JoinMode::Create);
    auto close = closeEntry(other.epoch);
    close.closed = other.epoch;
    close.replica = second.replica;
    keeper->before_write = [&]
    {
        ASSERT_EQ(dropCompared(table, *zk, second.replica, other, close), DropResult::Left);
    };
    ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Retry);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.epochPath(other.epoch)));
    EXPECT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
}

TEST_F(SharedMergeTreeKeeperTest, JoinBeforeLastLeave)
{
    auto other = owner;
    other.epoch = table.newEpoch(*zk);
    auto second = record;
    second.replica = "r2";
    keeper->before_write = [&]
    {
        table.join(*zk, other, second, JoinMode::Create);
    };
    ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Retry);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Left);
    EXPECT_TRUE(zk->exists(table.activePath(other.epoch)));
    EXPECT_EQ(zk->get(table.markerPath()), serializeRecord(marker));
    EXPECT_EQ(zk->get("/smt/tables/" + marker.incarnation), serializeRecord(registry));
}

TEST_F(SharedMergeTreeKeeperTest, ActiveDisappearsBeforeLeave)
{
    keeper->before_write = [&]
    {
        zk->remove(table.activePath(owner.epoch));
    };
    ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Retry);
    EXPECT_TRUE(zk->exists(table.positionPath(owner.epoch)));
    EXPECT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
}

TEST_F(SharedMergeTreeKeeperTest, ChangedFormatRefusesBothJoinAndLeave)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    auto stale = table.prepareJoin(*zk, next, record, JoinMode::Attach, &close);
    keeper->before_write = [&]
    {
        zk->set("/t/format", zk->get("/t/format"));
    };
    ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Retry);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedMarkerRefusesLeave)
{
    keeper->before_write = [&]
    {
        auto path = table.markerPath();
        auto bytes = zk->get(path);
        zk->remove(path);
        zk->create(path, bytes, zkutil::CreateMode::Persistent);
    };
    EXPECT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Retry);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedEpochRefusesBothJoinAndLeave)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    auto stale = table.prepareJoin(*zk, next, record, JoinMode::Attach, &close);
    keeper->before_write = [&]
    {
        const auto path = table.epochPath(owner.epoch);
        const auto active = table.activePath(owner.epoch);
        const auto position = table.positionPath(owner.epoch);
        zk->multi({
            zkutil::makeRemoveRequest(active, -1),
            zkutil::makeRemoveRequest(table.alivePath(owner.epoch), -1),
            zkutil::makeRemoveRequest(position, -1),
            zkutil::makeRemoveRequest(path, -1),
            zkutil::makeCreateRequest(path, zk->get(path), zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest(table.alivePath(owner.epoch), "", zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest(position, zk->get(position), zkutil::CreateMode::Persistent),
            zkutil::makeCreateRequest(active, zk->get(active), zkutil::CreateMode::Ephemeral)});
    };
    ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Retry);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    const auto now = observe();
    EXPECT_FALSE(table.signalLife(*zk, joined));
    EXPECT_EQ(table.closeOwnEpoch(*zk, joined, closeEntry()), SharedMergeTreeKeeper::CloseResult::Gone);
    EXPECT_EQ(observe(), now);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, LastLeaveFindsEpochWithoutMember)
{
    auto path = table.epochPath(table.newEpoch(*zk));
    zk->create(path, serializeRecord(record), zkutil::CreateMode::Persistent);
    try
    {
        dropCompared(table, *zk, record.replica, owner, closeEntry());
        FAIL() << "Expected an exception naming the extra epoch";
    }
    catch (const Exception & e)
    {
        EXPECT_TRUE(e.message().contains(path));
    }
    EXPECT_TRUE(zk->exists(path));
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, LostReplyInSecondLogBatch)
{
    for (UInt64 i = 1; i <= 17; ++i)
        zk->create("/t/log/log-", serializeRecord(entry("empty", 'f', i)), zkutil::CreateMode::PersistentSequential);
    auto pending = allocate();
    client->forceFailureAfterOperation();
    expectUnknown(*pending);
    keeper->first_path = table.logPath(17);
    keeper->before_read = [&]
    {
        zk->remove(table.logPath(17));
    };
    EXPECT_EQ(pending->resolve(*zk), 18);
    EXPECT_FALSE(keeper->before_read);
}

TEST_F(SharedMergeTreeKeeperTest, TakeoverDistinguishesCompactionFromReconnect)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, '1');
    auto close = closeEntry(next.epoch);
    zk->remove(table.activePath(owner.epoch));
    auto before = observe();
    for (const auto * path : {"/t/format", "/t/closed_epochs"})
    {
        keeper->before_write = [&]
        {
            zk->set(path, zk->get(path));
        };
        EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before), zkutil::KeeperMultiException);
        EXPECT_TRUE(zk->exists(table.positionPath(owner.epoch)));
    }
    EXPECT_NO_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before));
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectReplacesEarlierSession)
{
    using Result = SharedMergeTreeKeeper::ReconnectResult;
    auto path = table.activePath(owner.epoch);
    auto delayed = table.prepareReconnect(*zk, joined);
    ASSERT_TRUE(delayed);
    Coordination::Stat before;
    auto bytes = zk->get(path, &before);
    EXPECT_EQ(table.reconnect(*zk, joined), Result::Active);
    Coordination::Stat current;
    EXPECT_EQ(zk->get(path, &current), bytes);
    EXPECT_NE(current.czxid, before.czxid);
    EXPECT_THROW(zk->multi(*delayed), zkutil::KeeperMultiException);
    Coordination::Stat after;
    EXPECT_EQ(zk->get(path, &after), bytes);
    EXPECT_EQ(current.czxid, after.czxid);
    zk->remove(path);
    EXPECT_EQ(table.reconnect(*zk, joined), Result::Active);
    EXPECT_EQ(zk->get(path), bytes);
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectCannotReopenClosedEpoch)
{
    using Result = SharedMergeTreeKeeper::ReconnectResult;
    auto delayed = table.prepareReconnect(*zk, joined);
    ASSERT_TRUE(delayed);
    closeForCleanup();
    EXPECT_THROW(zk->multi(*delayed), zkutil::KeeperMultiException);
    EXPECT_EQ(table.reconnect(*zk, joined), Result::Closed);
    zk->create(table.epochPath(owner.epoch), serializeRecord(record), zkutil::CreateMode::Persistent);
    EXPECT_EQ(table.reconnect(*zk, joined), Result::Closed);
    EXPECT_FALSE(zk->exists(table.activePath(owner.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectRetriesAfterAnotherActiveChange)
{
    using Result = SharedMergeTreeKeeper::ReconnectResult;
    auto path = table.activePath(owner.epoch);
    auto bytes = zk->get(path);
    keeper->before_write = [&]
    {
        zk->remove(path);
        zk->create(path, bytes, zkutil::CreateMode::Ephemeral);
    };
    EXPECT_EQ(table.reconnect(*zk, joined), Result::Retry);
    EXPECT_EQ(table.reconnect(*zk, joined), Result::Active);
    EXPECT_EQ(zk->get(path), bytes);
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectRequiresEphemeralOwner)
{
    auto path = table.activePath(owner.epoch);
    auto bytes = zk->get(path);
    zk->remove(path);
    zk->create(path, bytes, zkutil::CreateMode::Persistent);
    EXPECT_THROW(table.reconnect(*zk, joined), Exception);
    EXPECT_EQ(zk->get(path), bytes);
    zk->remove(path);
    zk->create(path, serializeRecord(Active{String(32, 'f'), {}}), zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(table.reconnect(*zk, joined), Exception);
    EXPECT_EQ(parseRecord<Active>(zk->get(path)).server, String(32, 'f'));
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectsShareKeeperBackoff)
{
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    using Result = SharedMergeTreeKeeper::ReconnectResult;
    auto pause = SharedMergeTreeKeeperBackoff::get("default");
    ASSERT_EQ(pause, SharedMergeTreeKeeperBackoff::get(*zk));

    auto reservation = reserve();
    auto other = anotherTable("/other", reservation);
    other.createTable(*zk, createEntry(), reservation);
    auto second = owner;
    second.epoch = other.newEpoch(*zk);
    auto joined_second = other.join(*zk, second, record, JoinMode::Create);
    zk->remove(table.activePath(owner.epoch));
    zk->remove(other.activePath(second.epoch));

    /// Also clear a pause left by a previous test of the default cluster.
    ASSERT_TRUE(pause->tryStart(Clock::now() + 60s).run([] { return true; }));
    const auto before = Clock::now();
    keeper->first_path = table.epochPath(owner.epoch);
    keeper->before_read = [&]
    {
        keeper->reject_multi = true;
    };
    auto first = pause->tryStart();
    ASSERT_EQ(first.remainingPauseMs(), 0);
    EXPECT_THROW(first.run([&] { return table.reconnect(*zk, joined) == Result::Active; }), Coordination::Exception);
    auto another = SharedMergeTreeKeeperBackoff::get("default");
    EXPECT_GE(another->tryStart(before).remainingPauseMs(), 1000);
    EXPECT_FALSE(zk->exists(other.activePath(second.epoch)));

    const auto after = Clock::now() + 1s;
    auto retry = pause->tryStart(after);
    ASSERT_EQ(retry.remainingPauseMs(), 0);
    EXPECT_GT(another->tryStart(after).remainingPauseMs(), 0);
    ASSERT_TRUE(retry.run([&] { return table.reconnect(*zk, joined) == Result::Active; }));
    auto next = another->tryStart(after);
    ASSERT_EQ(next.remainingPauseMs(), 0);
    ASSERT_TRUE(next.run([&] { return other.reconnect(*zk, joined_second) == Result::Active; }));
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_TRUE(zk->exists(other.activePath(second.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, KeeperBackoffUsesLogicalClusterName)
{
    using namespace std::chrono_literals;
    auto by_session = [](const String & config_name)
    {
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        args.zookeeper_name = config_name;
        auto session = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);
        return SharedMergeTreeKeeperBackoff::get(*session);
    };

    auto primary = SharedMergeTreeKeeperBackoff::get("default");
    auto auxiliary = SharedMergeTreeKeeperBackoff::get("keeper");
    ASSERT_EQ(by_session("zookeeper"), primary);
    ASSERT_EQ(by_session("keeper_server"), primary);
    ASSERT_EQ(by_session("auxiliary_zookeepers.keeper"), auxiliary);
    ASSERT_NE(primary, auxiliary);
    ASSERT_NE(auxiliary, by_session("auxiliary_zookeepers.zookeeper"));

    const auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(primary->tryStart(now + 60s).run([] { return true; }));
    by_session("keeper")->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    EXPECT_EQ(primary->tryStart(now).remainingPauseMs(), 1000);
    EXPECT_EQ(auxiliary->tryStart(now).remainingPauseMs(), 0);
    ASSERT_TRUE(primary->tryStart(now + 1s).run([] { return true; }));
}

TEST_F(SharedMergeTreeKeeperTest, KeeperBackoffGrowsOncePerPause)
{
    using namespace std::chrono_literals;
    auto pause = SharedMergeTreeKeeperBackoff::get("growing");
    auto now = std::chrono::steady_clock::now();
    pause->reportIfRefused(Coordination::Error::ZCONNECTIONLOSS, now);
    ASSERT_EQ(pause->tryStart(now).remainingPauseMs(), 0);
    for (const auto delay : {1s, 2s, 4s, 8s, 16s, 32s, 60s, 60s})
    {
        pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
        pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now + 500ms);
        EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), delay.count() * 1000);
        now += delay;
        EXPECT_EQ(pause->tryStart(now - 1ns).remainingPauseMs(), 1);
        EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), 0);
    }
    ASSERT_TRUE(pause->tryStart(now).run([] { return true; }));
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), 1000);
    ASSERT_TRUE(pause->tryStart(now + 1s).run([] { return true; }));
}

TEST_F(SharedMergeTreeKeeperTest, KeeperBackoffNeedsRefusal)
{
    /// Another thread that asks at the same moment is no reason to wait: the table would become readonly for it.
    auto pause = SharedMergeTreeKeeperBackoff::get("not refused");
    std::atomic<size_t> pauses = 0;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < 8; ++i)
        threads.emplace_back([&]
        {
            for (size_t j = 0; j < 100'000; ++j)
                pauses += pause->tryStart().remainingPauseMs() != 0;
        });
    for (auto & thread : threads)
        thread.join();
    EXPECT_EQ(pauses, 0);
}

TEST_F(SharedMergeTreeKeeperTest, KeeperBackoffReturnsAbandonedProbe)
{
    using namespace std::chrono_literals;
    auto pause = SharedMergeTreeKeeperBackoff::get("abandoned");
    const auto now = std::chrono::steady_clock::now();
    auto late = pause->tryStart(now);
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    EXPECT_TRUE(late.run([] { return true; }));
    EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), 1000);
    {
        auto abandoned = pause->tryStart(now + 1s);
        ASSERT_EQ(abandoned.remainingPauseMs(), 0);
        EXPECT_GT(pause->tryStart(now + 1s).remainingPauseMs(), 0);
    }
    auto lost = pause->tryStart(now + 1s);
    ASSERT_EQ(lost.remainingPauseMs(), 0);
    EXPECT_THROW(lost.run([]() -> bool
    {
        throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS);
    }), Coordination::Exception);
    EXPECT_FALSE(pause->tryStart(now + 1s).run([] { return false; }));
    auto delayed = pause->tryStart(now + 1s);
    ASSERT_EQ(delayed.remainingPauseMs(), 0);
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now + 1s);
    EXPECT_TRUE(delayed.run([] { return true; }));
    EXPECT_EQ(pause->tryStart(now + 1s).remainingPauseMs(), 2000);
    ASSERT_TRUE(pause->tryStart(now + 3s).run([] { return true; }));
}

TEST_F(SharedMergeTreeKeeperTest, AllocationAndCommitReportKeeperMemoryLimit)
{
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    const auto pause = SharedMergeTreeKeeperBackoff::get(*zk);
    auto resume = [&]
    {
        return pause->tryStart(Clock::now() + 60s).run([] { return true; });
    };
    ASSERT_TRUE(resume());
    ASSERT_NE(pause, SharedMergeTreeKeeperBackoff::get("zookeeper"));

    auto before = Clock::now();
    keeper->reject_multi = true;
    EXPECT_THROW(allocate(), Coordination::Exception);
    EXPECT_GE(pause->tryStart(before).remainingPauseMs(), 1000);
    ASSERT_TRUE(resume());

    auto insert = allocate();
    before = Clock::now();
    keeper->reject_multi = true;
    EXPECT_THROW(allocate(), Coordination::Exception);
    EXPECT_GE(pause->tryStart(before).remainingPauseMs(), 1000);
    ASSERT_TRUE(resume());

    before = Clock::now();
    keeper->reject_multi = true;
    ASSERT_NO_FATAL_FAILURE(expectUnknown(*insert));
    EXPECT_GE(pause->tryStart(before).remainingPauseMs(), 1000);
    EXPECT_EQ(insert->resolve(*zk), std::nullopt);
    ASSERT_TRUE(resume());
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectReportsKeeperMemoryLimit)
{
    const auto active = table.activePath(owner.epoch);
    zk->remove(active);
    const auto version = observe();
    keeper->first_path = table.epochPath(owner.epoch);
    keeper->before_read = [&]
    {
        keeper->reject_multi = true;
    };
    try
    {
        table.reconnect(*zk, joined);
        FAIL() << "The caller needs the error to pause reconnects on other tables";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZOUTOFMEMORY);
    }
    EXPECT_FALSE(zk->exists(active));
    EXPECT_EQ(observe(), version);
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectLosesReply)
{
    using Result = SharedMergeTreeKeeper::ReconnectResult;
    auto active = table.activePath(owner.epoch);
    Coordination::Stat previous;
    auto bytes = zk->get(active, &previous);
    keeper->before_read = [&]
    {
        keeper->fail_after_multi = true;
    };
    keeper->first_path = table.epochPath(owner.epoch);
    EXPECT_THROW(table.reconnect(*zk, joined), std::bad_alloc);
    Coordination::Stat unknown;
    EXPECT_EQ(zk->get(active, &unknown), bytes);
    EXPECT_NE(unknown.czxid, previous.czxid);
    ASSERT_EQ(table.reconnect(*zk, joined), Result::Active);
    Coordination::Stat confirmed;
    EXPECT_EQ(zk->get(active, &confirmed), bytes);
    EXPECT_NE(confirmed.czxid, unknown.czxid);
}

TEST_F(SharedMergeTreeKeeperTest, SignDoesNotProveKeeperCanGrow)
{
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    const auto pause = SharedMergeTreeKeeperBackoff::get(*zk);
    ASSERT_TRUE(pause->tryStart(Clock::now() + 60s).run([] { return true; }));
    zk->remove(table.activePath(owner.epoch));
    auto signal = [&] { return table.signalLife(*zk, joined); };

    auto now = Clock::now() + 1h;
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    ASSERT_TRUE(pause->tryStartSign(now).run(signal));
    EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), 1000);

    /// An older Keeper can refuse the empty set too.
    keeper->reject_multi = true;
    EXPECT_THROW(pause->tryStartSign(now).run(signal), Coordination::Exception);
    auto another = SharedMergeTreeKeeperBackoff::get("default");
    EXPECT_EQ(another->tryStartSign(now).remainingPauseMs(), 1000);
    now += 1s;
    auto first = another->tryStartSign(now);
    ASSERT_EQ(first.remainingPauseMs(), 0);
    EXPECT_GT(pause->tryStartSign(now).remainingPauseMs(), 0);
    EXPECT_GT(pause->tryStart(now).remainingPauseMs(), 0);
    ASSERT_TRUE(first.run(signal));

    /// Let all signs through. The first growing write is still alone.
    auto growing = pause->tryStart(now);
    ASSERT_EQ(growing.remainingPauseMs(), 0);
    EXPECT_GT(another->tryStart(now).remainingPauseMs(), 0);
    EXPECT_TRUE(another->tryStartSign(now).run(signal));
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    EXPECT_FALSE(growing.run([] { return false; }));
    EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), 2000);
    EXPECT_EQ(pause->tryStartSign(now).remainingPauseMs(), 0);
    ASSERT_TRUE(pause->tryStart(now + 2s).run([] { return true; }));
}

TEST_F(SharedMergeTreeKeeperTest, DelayedSignCannotCancelNewerRefusal)
{
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    auto pause = SharedMergeTreeKeeperBackoff::get("sign_test");
    auto now = Clock::now() + 1h;
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    auto late = pause->tryStartSign(now);
    EXPECT_THROW(pause->tryStartSign(now).run([]() -> bool
    {
        throw Coordination::Exception(Coordination::Error::ZOUTOFMEMORY);
    }), Coordination::Exception);
    EXPECT_TRUE(late.run([] { return true; }));
    EXPECT_EQ(pause->tryStartSign(now).remainingPauseMs(), 1000);

    /// A growing request can be the first after the pause. The pending
    /// signs must still share a single retry until a sign succeeds.
    now += 1s;
    ASSERT_TRUE(pause->tryStart(now).run([] { return true; }));
    auto pending = pause->tryStartSign(now);
    EXPECT_GT(pause->tryStartSign(now).remainingPauseMs(), 0);
    EXPECT_FALSE(pending.run([] { return false; }));
    auto sign = pause->tryStartSign(now);
    pause->reportIfRefused(Coordination::Error::ZOUTOFMEMORY, now);
    EXPECT_TRUE(sign.run([] { return true; }));
    EXPECT_EQ(pause->tryStartSign(now).remainingPauseMs(), 1000);
    EXPECT_TRUE(pause->tryStartSign(now + 1s).run([] { return true; }));
    EXPECT_TRUE(pause->tryStart(now + 1s).run([] { return true; }));
}

TEST_F(SharedMergeTreeKeeperTest, ObservationIncludesOneOwnerSignPeriod)
{
    EXPECT_EQ(SharedMergeTreeKeeper::signPeriodMs(1), 1);
    EXPECT_EQ(SharedMergeTreeKeeper::signPeriodMs(30001), 10001);
    EXPECT_EQ(SharedMergeTreeKeeper::observationTimeoutMs(30000, 30000), 40000);
    EXPECT_EQ(SharedMergeTreeKeeper::observationTimeoutMs(60000, 30001), 70001);
    EXPECT_EQ(SharedMergeTreeKeeper::observationTimeoutMs(30000, 60000), 80000);
    EXPECT_EQ(SharedMergeTreeKeeper::observationTimeoutMs(1, 2147483647), 2863311530ULL);
}

TEST_F(SharedMergeTreeKeeperTest, LostRepliesToSignAndClose)
{
    zk->remove(table.activePath(owner.epoch));
    const auto before = observe();
    keeper->fail_after_multi = true;
    EXPECT_THROW(table.signalLife(*zk, joined), std::bad_alloc);
    EXPECT_EQ(observe().alive_version, before.alive_version + 1);
    EXPECT_TRUE(table.signalLife(*zk, joined));

    keeper->fail_after_multi = true;
    EXPECT_THROW(table.closeOwnEpoch(*zk, joined, closeEntry()), std::bad_alloc);
    EXPECT_EQ(table.closeOwnEpoch(*zk, joined, closeEntry()), SharedMergeTreeKeeper::CloseResult::Gone);
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(closeEntry()));
    EXPECT_FALSE(zk->exists(table.logPath(2)));
    EXPECT_TRUE(zk->exists(table.replicaPath("r1")));
}

TEST_F(SharedMergeTreeKeeperTest, SameUUIDsNeedProofOfInactivity)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    auto copy = record;
    copy.data_directory = String(32, 'a');
    for (auto mode : {JoinMode::Attach, JoinMode::Create})
    {
        EXPECT_THROW(table.join(*zk, next, copy, mode, &close), Exception);
        EXPECT_THROW(table.join(*zk, next, copy, mode, &close, observe()), Exception);
    }
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    zk->remove(table.activePath(owner.epoch));
    EXPECT_THROW(table.join(*zk, next, copy, JoinMode::Attach, &close), Exception);
    const auto before = observe();
    ASSERT_TRUE(table.signalLife(*zk, joined));
    EXPECT_THROW(table.join(*zk, next, copy, JoinMode::Attach, &close, before), Exception);
    table.join(*zk, next, copy, JoinMode::Attach, &close, observe());
}

TEST_F(SharedMergeTreeKeeperTest, ReplaceOwnChecksEpochAndUUIDs)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    record.data_directory.reset();
    zk->set(table.epochPath(owner.epoch), serializeRecord(record));
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Create, &close), Exception);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach, &close), Exception);
    auto foreign = next;
    foreign.table_uuid = String(32, '1');
    EXPECT_THROW(table.join(*zk, foreign, record, JoinMode::ReplaceOwn, &close), Exception);
    auto stale = close;
    stale.closed = table.newEpoch(*zk);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::ReplaceOwn, &stale), Exception);
    table.join(*zk, next, record, JoinMode::ReplaceOwn, &close);
    EXPECT_FALSE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_TRUE(zk->exists(table.activePath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, SignOfLifeStopsTakeoverAndDrop)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, '1');
    auto close = closeEntry(next.epoch);
    zk->remove(table.activePath(owner.epoch));
    const auto before = observe();

    /// The sign arrives after the last read by the process taking the name.
    auto signal = [&]
    {
        EXPECT_TRUE(table.signalLife(*zk, joined));
    };
    keeper->before_write = signal;
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before), Exception);
    const auto after = observe();
    EXPECT_EQ(after.epoch_cversion, before.epoch_cversion + 1);
    EXPECT_EQ(after.alive_version, before.alive_version + 1);
    EXPECT_FALSE(zk->exists(table.epochPath(next.epoch)));

    keeper->before_write = signal;
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch, after), DropResult::Retry);
    EXPECT_EQ(observe().alive_version, after.alive_version + 1);
    EXPECT_FALSE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists("/t/closed_epochs/" + next.epoch));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    EXPECT_EQ(zk->get(table.replicaPath("r1")), serializeRecord(owner));
}

TEST_F(SharedMergeTreeKeeperTest, CheckSignIndependentlyOfChildVersion)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, '1');
    const auto close = closeEntry(next.epoch);
    zk->remove(table.activePath(owner.epoch));
    auto before = observe();
    ASSERT_TRUE(table.signalLife(*zk, joined));

    /// Keeper also increments the parent's child version on a set.
    /// Keep that check satisfied to exercise the other guard in isolation.
    before.epoch_cversion = observe().epoch_cversion;
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before), Exception);
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch, before), DropResult::Retry);
    EXPECT_TRUE(zk->exists(table.alivePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, SignOfLifeIsLocalToOneEpoch)
{
    auto other = owner;
    other.epoch = table.newEpoch(*zk);
    auto second = record;
    second.replica = "r2";
    auto live = table.join(*zk, other, second, JoinMode::Create);
    zk->remove(table.activePath(other.epoch));
    zk->remove(table.activePath(owner.epoch));
    const auto before = observe();
    ASSERT_TRUE(table.signalLife(*zk, live));
    ASSERT_EQ(observe(), before);

    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before);
    EXPECT_FALSE(table.signalLife(*zk, joined));
    EXPECT_TRUE(table.signalLife(*zk, live));
}

TEST_F(SharedMergeTreeKeeperTest, RefusedSignOfLifePausesWrites)
{
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    auto pause = SharedMergeTreeKeeperBackoff::get(*zk);
    ASSERT_TRUE(pause->tryStart(Clock::now() + 60s).run([] { return true; }));
    zk->remove(table.activePath(owner.epoch));
    auto signal = [&] { return table.signalLife(*zk, joined); };
    const auto before = observe();
    const auto start = Clock::now();

    /// Without a permit, the refusal still has to stop the signs of the other tables.
    keeper->reject_multi = true;
    EXPECT_THROW(signal(), Coordination::Exception);
    EXPECT_GE(pause->tryStart(start).remainingPauseMs(), 1000);
    EXPECT_GE(pause->tryStartSign(start).remainingPauseMs(), 1000);
    EXPECT_EQ(observe(), before);

    /// The accepted sign ends only the pause of the signs.
    const auto now = Clock::now() + 1s;
    EXPECT_TRUE(pause->tryStartSign(now).run(signal));
    auto growing = pause->tryStart(now);
    ASSERT_EQ(growing.remainingPauseMs(), 0);
    EXPECT_GT(pause->tryStart(now).remainingPauseMs(), 0);
    EXPECT_EQ(pause->tryStartSign(now).remainingPauseMs(), 0);
    EXPECT_TRUE(growing.run([] { return true; }));
    EXPECT_EQ(pause->tryStart(now).remainingPauseMs(), 0);
}

TEST_F(SharedMergeTreeKeeperTest, CloseOwnEpochKeepsName)
{
    using Result = SharedMergeTreeKeeper::CloseResult;
    EXPECT_THROW(table.closeOwnEpoch(*zk, joined, closeEntry(table.newEpoch(*zk))), Exception);
    auto close = closeEntry();
    ASSERT_EQ(table.closeOwnEpoch(*zk, joined, close), Result::Closed);
    EXPECT_FALSE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(close));
    EXPECT_EQ(zk->get(table.replicaPath("r1")), serializeRecord(owner));
    EXPECT_EQ(table.closeOwnEpoch(*zk, joined, close), Result::Gone);
    EXPECT_FALSE(table.signalLife(*zk, joined));
    EXPECT_EQ(table.reconnect(*zk, joined), SharedMergeTreeKeeper::ReconnectResult::Closed);
    EXPECT_FALSE(zk->exists(table.logPath(2)));
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    table.join(*zk, next, record, JoinMode::Attach);
}

TEST_F(SharedMergeTreeKeeperTest, CloseOwnEpochRacesConnection)
{
    using Result = SharedMergeTreeKeeper::CloseResult;
    const auto active = table.activePath(owner.epoch);
    const auto bytes = zk->get(active);
    keeper->before_write = [&]
    {
        zk->remove(active);
    };
    EXPECT_EQ(table.closeOwnEpoch(*zk, joined, closeEntry()), Result::Retry);
    keeper->before_write = [&]
    {
        zk->create(active, bytes, zkutil::CreateMode::Ephemeral);
    };
    EXPECT_EQ(table.closeOwnEpoch(*zk, joined, closeEntry()), Result::Retry);
    EXPECT_TRUE(zk->exists(table.alivePath(owner.epoch)));
    EXPECT_TRUE(zk->exists(table.positionPath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    zk->remove(active);
    EXPECT_EQ(table.closeOwnEpoch(*zk, joined, closeEntry()), Result::Closed);
}

TEST_F(SharedMergeTreeKeeperTest, FoundEpochInOwnDirectoryStillNeedsFreshAuthor)
{
    record.data_directory = String(32, 'a');
    record.session_timeout_ms = 48000;
    zk->set(table.epochPath(owner.epoch), serializeRecord(record));
    auto opened = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    ASSERT_EQ(opened.state, OpenState::Table);
    EXPECT_EQ(opened.member_data_directory, record.data_directory);
    EXPECT_EQ(opened.member_session_timeout_ms, record.session_timeout_ms);
    const auto close = closeEntry(table.newEpoch(*zk));
    auto leave = [&](const Replica & who, const LogEntry & entry_, const std::optional<String> & directory)
    {
        return dropCompared(table, *zk, "r1", who, entry_, DropAuthor::FreshEpoch, {}, directory);
    };
    EXPECT_EQ(leave(owner, close, {}), DropResult::Active);
    EXPECT_EQ(leave(owner, close, String(32, 'b')), DropResult::Active);
    auto other = owner;
    other.table_uuid = String(32, 'f');
    EXPECT_EQ(leave(other, close, record.data_directory), DropResult::NotOwner);
    EXPECT_THROW(leave(owner, closeEntry(owner.epoch), record.data_directory), zkutil::KeeperMultiException);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_EQ(leave(owner, close, record.data_directory), DropResult::Dropping);
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + close.epoch));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(close));
}

TEST_F(SharedMergeTreeKeeperTest, InvalidSignOfLifeIsDamage)
{
    auto discover = [&]
    {
        return SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica).state;
    };
    const auto path = table.alivePath(owner.epoch);
    zk->create(path + "/child", "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(discover(), OpenState::Damaged);
    zk->remove(path + "/child");
    zk->set(path, "unexpected");
    EXPECT_EQ(discover(), OpenState::Damaged);
    zk->remove(path);
    EXPECT_EQ(discover(), OpenState::Damaged);
    EXPECT_THROW(table.signalLife(*zk, joined), zkutil::KeeperMultiException);
    zk->create(path, "", zkutil::CreateMode::Ephemeral);
    EXPECT_EQ(discover(), OpenState::Damaged);
    zk->remove(path);
    zk->create(path, "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(discover(), OpenState::Damaged);
}

TEST_F(SharedMergeTreeKeeperTest, DetectBriefReconnectDuringTakeover)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, '1');
    auto close = closeEntry(next.epoch);
    auto active = table.activePath(owner.epoch);
    auto bytes = zk->get(active);
    zk->remove(active);
    auto before = observe();
    zk->create(active, bytes, zkutil::CreateMode::Ephemeral);
    zk->remove(active);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before), Exception);
    EXPECT_TRUE(zk->exists(table.positionPath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.epochPath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, DowngradeCanTakeOverNewerServer)
{
    auto future = record;
    future.supported_layout = 2;
    future.supported_features = {"future"};
    zk->set(table.epochPath(owner.epoch), serializeRecord(future));
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    EXPECT_THROW(table.join(*zk, next, future, JoinMode::Attach, &close), Exception);
    table.join(*zk, next, record, JoinMode::Attach, &close);
    EXPECT_EQ(parseRecord<Epoch>(zk->get(table.epochPath(next.epoch))).supported_layout, 1);
}

TEST_F(SharedMergeTreeKeeperTest, EnableLightweightUpdates)
{
    auto has_feature = [&] { return parseRecord<Format>(zk->get("/t/format")).has(Format::lightweight_updates); };
    auto expect_refused = [&]
    {
        try
        {
            table.enableLightweightUpdates(*zk, joined);
            ADD_FAILURE() << "A replica of an older version is in the table";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED) << e.message();
        }
        EXPECT_FALSE(has_feature());
        EXPECT_FALSE(zk->exists("/t/lightweight_updates"));
    };
    /// The own epoch of the fixture names no feature.
    expect_refused();
    auto newer = record;
    newer.supported_features = {String(Format::recovery), String(Format::lightweight_updates)};
    zk->set(table.epochPath(owner.epoch), serializeRecord(newer));

    /// A replica of an older version joins after the epochs were read.
    auto other = owner;
    other.epoch = table.newEpoch(*zk);
    other.table_uuid = String(32, 'f');
    auto older = record;
    older.replica = "r2";
    SharedMergeTreeKeeper::JoinedEpoch other_joined{};
    keeper->before_write = [&] { other_joined = table.join(*zk, other, older, JoinMode::Create); };
    expect_refused();
    ASSERT_FALSE(other_joined.epoch.empty());

    /// As soon as it has the newer version too, nothing is in the way. The second call finds the feature.
    older.supported_features = newer.supported_features;
    zk->set(table.epochPath(other.epoch), serializeRecord(older));
    table.enableLightweightUpdates(*zk, joined);
    EXPECT_TRUE(has_feature());
    EXPECT_TRUE(zk->exists("/t/lightweight_updates/in_progress"));
    const auto version = parseRecord<Format>(zk->get("/t/format")).features.size();
    table.enableLightweightUpdates(*zk, joined);
    EXPECT_EQ(parseRecord<Format>(zk->get("/t/format")).features.size(), version);
}

TEST_F(SharedMergeTreeKeeperTest, InactivityIsSpecificToAnEpoch)
{
    const auto before = observe();
    closeForCleanup();
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    close.closed = table.newEpoch(*zk);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before), Exception);
    EXPECT_EQ(zk->get(table.replicaPath("r1")), serializeRecord(owner));
    close.closed = owner.epoch;
    table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, before);
    EXPECT_TRUE(zk->exists(table.activePath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, GuardAncestorsInCreate)
{
    for (const auto * path : {"/smt", "/smt/nested", "/x/format", "/x/table-old/a", "/dropping-a", "/recovering-b", "/abandoning-c"})
        EXPECT_THROW(anotherTable(path, creation), Exception);

    EXPECT_THROW(createAnother("/t/another/table"), Exception);
    EXPECT_FALSE(zk->exists("/t/another"));
    EXPECT_THROW(SharedMergeTreeKeeper::initializeRoot(*zk, "/t/registry", marker.root_id), Exception);
    EXPECT_FALSE(zk->exists("/t/registry"));

    const String path = "/db/x/t";
    auto stale = prepareAnother(path);
    zk->create("/db", "", zkutil::CreateMode::Persistent);
    zk->create("/db/format", "", zkutil::CreateMode::Persistent);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_FALSE(zk->exists("/db/x"));
    zk->remove("/db/format");
    EXPECT_TRUE(zk->exists(createAnother(path)));
}

TEST_F(SharedMergeTreeKeeperTest, ReuseOnlyTheObservedEmptyLeaf)
{
    const String path = "/free";
    zk->create("/free", "", zkutil::CreateMode::Persistent);
    auto stale = prepareAnother(path);
    zk->create("/free/x", "", zkutil::CreateMode::Persistent);
    zk->remove("/free/x");
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    stale = prepareAnother(path);
    zk->remove("/free");
    zk->create("/free", "", zkutil::CreateMode::Persistent);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    stale = prepareAnother(path);
    zk->set("/free", "foreign");
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_THROW(createAnother(path), Exception);
    EXPECT_EQ(zk->get("/free"), "foreign");
    zk->set("/free", "");
    EXPECT_TRUE(zk->exists(createAnother(path)));

    zk->create("/temporary", "", zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(prepareAnother("/temporary"), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, StayOutOfReplicatedPaths)
{
    for (const auto * path : {"/a/replicas/r", "/a/dropped", "/a/format/t", "/replicas/t"})
    {
        EXPECT_THROW(anotherTable(path, creation), Exception);
        EXPECT_THROW(SharedMergeTreeKeeper::initializeRoot(*zk, path, marker.root_id), Exception);
    }

    zk->create("/a", "", zkutil::CreateMode::Persistent);
    const String target = "/a/nested/t";
    for (const auto * reserved : {"replicas", "dropped", "max_log_ptr"})
    {
        const auto child = String("/a/") + reserved;
        auto stale = prepareAnother(target);
        zk->create(child, "", zkutil::CreateMode::Persistent);
        EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
        EXPECT_THROW(createAnother(target), Exception);
        EXPECT_THROW(SharedMergeTreeKeeper::initializeRoot(*zk, "/a/root", marker.root_id), Exception);
        EXPECT_FALSE(zk->exists("/a/nested"));
        EXPECT_FALSE(zk->exists("/a/root"));
        zk->remove(child);
    }

    auto stale = prepareAnother(target);
    zk->set("/a", "DatabaseReplicated");
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_THROW(createAnother(target), Exception);
    EXPECT_THROW(SharedMergeTreeKeeper::initializeRoot(*zk, "/a/root", marker.root_id), Exception);
    EXPECT_FALSE(zk->exists("/a/nested"));

    for (const auto * reserved : {"replicas", "dropped"})
    {
        auto invalid = record;
        invalid.replica = reserved;
        auto next = owner;
        next.epoch = table.newEpoch(*zk);
        EXPECT_THROW(table.join(*zk, next, invalid, JoinMode::Create), Exception);
        EXPECT_FALSE(zk->exists(String("/t/members/") + reserved));
    }
}

TEST_F(SharedMergeTreeKeeperTest, InsertRequiresOwnStorage)
{
    auto insert = allocate();
    auto change = insertEntry(insert->blockNumber());
    change.added.front().part.blobs.front().key = AttemptID::parse(change.id).blobKey(String(32, 'f'), marker.shards, 0);
    EXPECT_THROW(insert->send(change, pin(0)), Exception);
    EXPECT_FALSE(insert->mayBeCommitted());
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
    EXPECT_TRUE(zk->exists(insert->fencePath()));
}

TEST_F(SharedMergeTreeKeeperTest, CheckKeysInsideInlineManifest)
{
    auto insert = allocate();
    auto change = insertEntry(insert->blockNumber());
    auto & added = change.added.front();
    auto & part = added.part;
    part.storage = "full";
    part.metadata_end = part.index_end = 0;
    part.own_blobs = 2;
    Manifest manifest{part.uid, std::move(part.blobs), {}, {}};
    part.blobs.clear();
    auto & key = manifest.blobs.front().key;
    key[1] = key[1] == 'a' ? 'b' : 'a';
    added.small_files = serializeRecord(manifest);
    part.manifest = ManifestLocation{
        AttemptID::parse(part.uid).blobKey(marker.incarnation, marker.shards, 1), added.small_files->size()};
    part.metadata_hash = sipHash128String(*added.small_files);
    part.own_bytes += added.small_files->size();
    EXPECT_NO_THROW(serializeRecord(change));
    EXPECT_THROW(insert->send(change, pin(0)), Exception);
    EXPECT_FALSE(insert->mayBeCommitted());
    EXPECT_TRUE(zk->exists(insert->fencePath()));
}

TEST_F(SharedMergeTreeKeeperTest, CommitExactInputsAndOutput)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    zk->set(table.metadataPath(), "new schema");
    auto floor = pin(2);
    std::weak_ptr<void> held = floor.pin;
    auto result = job->send(merge, std::move(floor));
    EXPECT_EQ(std::get<Committed>(result).sequence, 3);
    EXPECT_TRUE(held.expired());
    EXPECT_FALSE(zk->exists(job->fencePath()));
    EXPECT_EQ(zk->getChildren(table.partsPath()), Strings{"all_0_1_1"});
    EXPECT_EQ(zk->get(table.logPath(3)), serializeRecord(merge));
}

TEST_F(SharedMergeTreeKeeperTest, LastInputMissingRollsBackFirst)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    const auto path = table.partsPath() + "/all_1_1_0";
    zk->remove(path);
    auto result = std::get<Refused>(job->send(merge, pin(2)));
    EXPECT_EQ(result.reason, Refused::Reason::MissingInput);
    EXPECT_EQ(result.path, path);
    EXPECT_EQ(result.code, Coordination::Error::ZNONODE);
    EXPECT_TRUE(zk->exists(table.partsPath() + "/all_0_0_0"));
    EXPECT_FALSE(zk->exists(table.logPath(3)));
    auto fence = job->fencePath();
    EXPECT_TRUE(zk->exists(fence));
    job.reset();
    EXPECT_FALSE(zk->exists(fence));
}

TEST_F(SharedMergeTreeKeeperTest, ExistingOutputRollsBackInputs)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    const auto path = table.partsPath() + "/all_0_1_1";
    zk->create(path, "existing", zkutil::CreateMode::Persistent);
    auto result = std::get<Refused>(job->send(merge, pin(2)));
    EXPECT_EQ(result.reason, Refused::Reason::ExistingOutput);
    EXPECT_EQ(result.path, path);
    EXPECT_EQ(zk->get(path), "existing");
    EXPECT_EQ(zk->getChildren(table.partsPath()).size(), 3);
    EXPECT_FALSE(zk->exists(table.logPath(3)));
}

TEST_F(SharedMergeTreeKeeperTest, LostMergeReplyHoldsFloor)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    auto floor = pin(2);
    std::weak_ptr<void> held = floor.pin;
    client->forceFailureAfterOperation();
    EXPECT_TRUE(std::holds_alternative<Unknown>(job->send(merge, std::move(floor))));
    EXPECT_FALSE(held.expired());
    ASSERT_TRUE(zk->exists(table.logPath(3)));
    zk->remove(table.partsPath() + "/all_0_1_1");
    EXPECT_EQ(job->resolve(*zk), 3);
    EXPECT_TRUE(held.expired());
}

TEST_F(SharedMergeTreeKeeperTest, FenceRemovedBeforeDelayedMerge)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    auto fence = job->fencePath();
    client->forceFailureBeforeOperation();
    ASSERT_TRUE(std::holds_alternative<Unknown>(job->send(merge, pin(2))));
    ASSERT_TRUE(zk->exists(fence));
    EXPECT_EQ(job->resolve(*zk), std::nullopt);
    EXPECT_FALSE(job->mayBeCommitted());
    /// The original session still owns the active node. Even then the delayed
    /// transaction must fail at its fence before it removes the first input.
    ASSERT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_THROW(zk->multi({
        table.checkEpoch(joined), zkutil::makeRemoveRequest(fence, -1), zkutil::makeRemoveRequest("/t/parts/all_0_0_0", -1)}),
        zkutil::KeeperMultiException);
    EXPECT_TRUE(zk->exists("/t/parts/all_0_0_0"));

    client = std::make_shared<ZooKeeperWithFaultInjection>(zk);
    auto retry = acquireJob(merge, 2);
    EXPECT_EQ(std::get<Committed>(retry->send(merge, pin(2))).sequence, 3);
}

TEST_F(SharedMergeTreeKeeperTest, SessionExpiredBeforeSend)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    client->forceFailureBeforeOperation();
    EXPECT_THROW(client->get(table.metadataPath()), Exception);
    ASSERT_TRUE(client->expired());
    auto result = std::get<Refused>(job->send(merge, pin(2)));
    EXPECT_EQ(result.reason, Refused::Reason::Fence);
    EXPECT_EQ(result.code, Coordination::Error::ZSESSIONEXPIRED);
    EXPECT_FALSE(job->mayBeCommitted());
    EXPECT_FALSE(zk->exists(table.logPath(3)));
}

TEST_F(SharedMergeTreeKeeperTest, AdoptJobAfterChangingSession)
{
    auto merge = prepareMerge();
    std::unique_ptr<Coordination::IKeeper> impl = std::make_unique<Coordination::TestKeeper>(zkutil::ZooKeeperArgs{});
    auto replacement = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::move(impl));
    client->setKeeper(replacement);
    auto job = acquireJob(merge);
    const auto path = job->fencePath();
    auto result = std::get<Refused>(job->send(merge, pin(2)));
    EXPECT_EQ(result.reason, Refused::Reason::Fence);
    EXPECT_EQ(result.code, Coordination::Error::ZSESSIONEXPIRED);
    EXPECT_TRUE(zk->exists(path));
    job.reset();
    EXPECT_FALSE(zk->exists(path));
    EXPECT_FALSE(zk->expired());
    EXPECT_FALSE(replacement->expired());
    EXPECT_FALSE(zk->exists(table.logPath(3)));
}

TEST_F(SharedMergeTreeKeeperTest, JobRequiresMergeOrMutationInItsPartition)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    ASSERT_THROW(job->send(insertEntry(2, 2), pin(2)), Exception);
    merge.added.front().part.name = "other_0_1_1";
    merge.removed[0].name = "other_0_0_0";
    merge.removed[1].name = "other_1_1_0";
    EXPECT_THROW(job->send(merge, pin(2)), Exception);
    EXPECT_FALSE(job->mayBeCommitted());
    EXPECT_TRUE(zk->exists(job->fencePath()));
    EXPECT_FALSE(zk->exists(table.logPath(3)));
}

/// A recovered table begins with parts that have only objects of the table before it. A mutation keeps the ones that it does not change.
TEST_F(SharedMergeTreeKeeperTest, CommitPassesOnObjectsOfAnotherTable)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    auto & source = merge.removed.front();
    auto & part = merge.added.front().part;
    const String predecessor(32, 'e');
    const auto owner_id = AttemptID::parse(source.uid);

    auto clone_id = owner_id;
    clone_id.kind = 'c';
    source.uid = clone_id.toString();
    source.deps.push_back({owner_id.toString(), predecessor, source.own_blobs, source.own_bytes});
    source.own_blobs = 0;
    source.own_bytes = 0;
    part.deps = source.deps;
    part.blobs.front().key = owner_id.blobKey(predecessor, marker.shards, 0);
    part.own_blobs = 0;
    part.own_bytes = 0;

    ASSERT_EQ(std::get<Committed>(job->send(merge, pin(2))).sequence, 3);
    const auto reference = parseRecord<Reference>(zk->get(table.referencePath(owner_id.toString(), part.uid)));
    EXPECT_EQ(reference.incarnation, marker.incarnation);
    EXPECT_EQ(reference.own_blobs, part.deps.front().own_blobs);
}

TEST_F(SharedMergeTreeKeeperTest, CommitCreatesReferences)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    auto & part = merge.added.front().part;
    const auto source = merge.removed.front();
    const auto other = merge.removed.back();
    part.deps.push_back({source.uid, marker.incarnation, source.own_blobs, source.own_bytes});
    part.blobs.front().key = AttemptID::parse(source.uid).blobKey(marker.incarnation, marker.shards, 0);
    part.own_bytes = 0;
    part.own_blobs = 0;
    auto expect_error = [&](int code)
    {
        try
        {
            job->send(merge, pin(2));
            FAIL() << "Committed without protecting the source";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), code);
        }
        EXPECT_FALSE(job->mayBeCommitted());
        EXPECT_FALSE(zk->exists(table.logPath(3)));
    };

    /// Another table could be dropped at any time.
    part.deps.front().incarnation = String(32, 'e');
    part.blobs.front().key = AttemptID::parse(source.uid).blobKey(part.deps.front().incarnation, marker.shards, 0);
    expect_error(ErrorCodes::SUPPORT_IS_DISABLED);
    part.deps.front().incarnation = marker.incarnation;
    part.blobs.front().key = AttemptID::parse(source.uid).blobKey(marker.incarnation, marker.shards, 0);

    ASSERT_EQ(std::get<Committed>(job->send(merge, pin(2))).sequence, 3);
    const auto reference = parseRecord<Reference>(zk->get(table.referencePath(source.uid, part.uid)));
    EXPECT_EQ(reference.incarnation, marker.incarnation);
    EXPECT_EQ(reference.table_path, "/t");
    EXPECT_EQ(reference.own_blobs, source.own_blobs);
    EXPECT_EQ(reference.own_bytes, source.own_bytes);
    EXPECT_FALSE(zk->exists(table.referencesPath(other.uid)));

    /// The next part can take over the object from this one, although its owner is not in the table any more.
    auto mutation = entry("mutate", 'm', 1);
    mutation.removed.push_back(part);
    auto & next = mutation.added.emplace_back().part;
    next = part;
    next.name = "all_0_1_1_5";
    next.uid = mutation.id;
    Job record{"mutate", mutation.id, next.name, {part.name}, 1, {}};
    const auto path = table.jobsPath("all") + "/" + AttemptID{owner.epoch, 'f', 2}.toString();
    zk->create(path, serializeRecord(record), zkutil::CreateMode::Ephemeral);
    auto next_job = table.adoptFence(client, zk, joined, path);
    ASSERT_EQ(std::get<Committed>(next_job->send(mutation, pin(3))).sequence, 4);
    EXPECT_EQ(zk->getChildren(table.referencesPath(source.uid)).size(), 2);
}

TEST_F(SharedMergeTreeKeeperTest, DetachedPartIsAttachedOnce)
{
    const auto source = parseRecord<PartRecord>(zk->get(table.partsPath() + "/" + insertParts(1).front().name));
    auto make_clone = [&](const PartRecord & original, UInt64 counter)
    {
        auto clone = original;
        clone.uid = AttemptID{owner.epoch, 'c', counter}.toString();
        if (original.own_blobs)
            clone.deps.push_back({original.uid, marker.incarnation, original.own_blobs, original.own_bytes});
        clone.own_blobs = 0;
        clone.own_bytes = 0;
        return clone;
    };

    auto view = readPartition();
    auto fence = table.allocateDrop(client, joined, "all", view.at("all"));
    auto detach = entry("detach", 'f', 1);
    detach.removed.push_back(source);
    detach.detached.push_back(make_clone(source, 0));
    detach.void_ranges.push_back({{0, fence->blockNumber() - 1}, "all"});
    ASSERT_TRUE(std::holds_alternative<Committed>(fence->send(detach, pin(0), {}, nullptr, &view)));
    const auto & detached = detach.detached.front();
    EXPECT_FALSE(zk->exists(table.partsPath() + "/" + source.name));
    EXPECT_EQ(parseRecord<PartRecord>(zk->get(table.detachedPath() + "/" + detached.uid)).name, source.name);
    EXPECT_TRUE(zk->exists(table.referencePath(source.uid, detached.uid)));

    auto make_attach = [&](Int64 block, UInt64 counter)
    {
        auto attach = entry("attach", 'c', counter);
        attach.removed.push_back(detached);
        auto & part = attach.added.emplace_back().part;
        part = make_clone(detached, counter);
        part.name = fmt::format("all_{0}_{0}_3", block);
        return attach;
    };
    auto first = table.allocateAttach(client, joined, "all");
    auto second = table.allocateAttach(client, joined, "all");
    EXPECT_GT(first->blockNumber(), fence->blockNumber());

    /// It has to get the block number that holds back merges and drops.
    EXPECT_THROW(second->send(make_attach(first->blockNumber(), 2), pin(0)), Exception);
    EXPECT_FALSE(second->mayBeCommitted());

    const auto attach = make_attach(first->blockNumber(), 1);
    ASSERT_TRUE(std::holds_alternative<Committed>(first->send(attach, pin(0))));
    EXPECT_FALSE(zk->exists(table.detachedPath() + "/" + detached.uid));
    EXPECT_TRUE(zk->exists(table.partsPath() + "/" + attach.added.front().part.name));
    EXPECT_TRUE(zk->exists(table.referencePath(source.uid, attach.added.front().part.uid)));

    const auto refused = second->send(make_attach(second->blockNumber(), 2), pin(0));
    ASSERT_TRUE(std::holds_alternative<Refused>(refused));
    EXPECT_EQ(std::get<Refused>(refused).reason, Refused::Reason::MissingInput);
    EXPECT_EQ(zk->getChildren(table.referencesPath(source.uid)).size(), 2);
}

TEST_F(SharedMergeTreeKeeperTest, ReplaceIsOneCommitWithSeveralBlockNumbers)
{
    const auto old_parts = insertParts(2);
    const auto parent = table.blockNumbersPath("all");
    UInt64 counter = 0;
    auto allocate_replace = [&](const SharedMergeTreeKeeper::PartitionViews & view, size_t count)
    {
        return table.allocateReplace(client, joined, AttemptID{owner.epoch, 'f', 10 + counter++}, "all", &view.at("all"), count);
    };
    auto make_replace = [&](const auto & commit)
    {
        auto replace = entry("replace", 'f', AttemptID::parse(zkutil::zooKeeperNodeName(commit.fencePath())).counter);
        for (const auto & old : old_parts)
            replace.removed.push_back(parseRecord<PartRecord>(zk->get(table.partsPath() + "/" + old.name)));
        for (const auto block : commit.blockNumbers())
        {
            auto & part = replace.added.emplace_back().part;
            part = parseRecord<PartRecord>(zk->get(table.partsPath() + "/" + old_parts.front().name));
            const AttemptID id{owner.epoch, 'c', static_cast<UInt64>(block)};
            part.uid = id.toString();
            part.name = fmt::format("all_{0}_{0}_2", block);
            part.blobs.front().key = id.blobKey(marker.incarnation, marker.shards, 0);
        }
        replace.void_ranges.push_back({{0, commit.blockNumber() - 1}, "all"});
        return replace;
    };

    auto view = readPartition();
    {
        /// Whoever gives up leaves nothing behind that holds back merges.
        auto commit = allocate_replace(view, 250);
        EXPECT_EQ(commit->blockNumbers().size(), 250);
        EXPECT_TRUE(std::ranges::is_sorted(commit->blockNumbers()));
        EXPECT_LT(commit->blockNumber(), commit->blockNumbers().front());
        EXPECT_EQ(zk->getChildren(parent).size(), 251);
    }
    EXPECT_TRUE(zk->getChildren(parent).empty());

    {
        /// Another statement asks for a number before each request. If that was a drop between two of these numbers, it would remove only
        /// some of the new parts.
        Strings others;
        std::function<void()> ask_for_number = [&]
        {
            others.push_back(zk->create(parent + "/block-", "", zkutil::CreateMode::EphemeralSequential));
            keeper->before_write = ask_for_number;
        };
        keeper->before_write = ask_for_number;
        const auto commit = allocate_replace(view, 250);
        keeper->before_write = {};
        EXPECT_FALSE(others.empty());
        EXPECT_EQ(commit->blockNumbers().size(), 250);
        EXPECT_EQ(commit->blockNumbers().back() - commit->blockNumber(), 250);
        for (const auto & path : others)
            zk->remove(path);
    }
    EXPECT_TRUE(zk->getChildren(parent).empty());

    {
        /// A later drop takes the block numbers away. Then neither the new parts nor the removal of the old ones is committed.
        auto commit = allocate_replace(view, 2);
        const auto drop = table.allocateDrop(client, joined, "all", view.at("all"));
        table.removeEarlierFences(*drop, view.at("all"));
        EXPECT_EQ(zk->getChildren(parent).size(), 2);
        const auto refused = commit->send(make_replace(*commit), pin(0), {}, nullptr, &view);
        ASSERT_TRUE(std::holds_alternative<Refused>(refused));
        EXPECT_EQ(std::get<Refused>(refused).reason, Refused::Reason::Fence);
        for (const auto & old : old_parts)
            EXPECT_TRUE(zk->exists(table.partsPath() + "/" + old.name));
    }
    EXPECT_TRUE(zk->getChildren(parent).empty());

    auto commit = allocate_replace(view, 2);
    auto wrong = make_replace(*commit);
    wrong.added.pop_back();
    EXPECT_THROW(commit->send(wrong, pin(0), {}, nullptr, &view), Exception);
    wrong = make_replace(*commit);
    --wrong.void_ranges.front().last;
    EXPECT_THROW(commit->send(wrong, pin(0), {}, nullptr, &view), Exception);
    std::swap(wrong.added[0], wrong.added[1]);
    EXPECT_THROW(commit->send(wrong, pin(0), {}, nullptr, &view), Exception);
    EXPECT_FALSE(commit->mayBeCommitted());

    const auto replace = make_replace(*commit);
    ASSERT_TRUE(std::holds_alternative<Committed>(commit->send(replace, pin(0), {}, nullptr, &view)));
    Strings names;
    for (const auto & added : replace.added)
        names.push_back(added.part.name);
    auto parts = zk->getChildren(table.partsPath());
    std::ranges::sort(parts);
    EXPECT_EQ(parts, names);
    EXPECT_TRUE(zk->getChildren(parent).empty());
    EXPECT_FALSE(zk->exists(commit->fencePath()));
    EXPECT_EQ(parseRecord<BlockNumbers>(zk->get(parent)).void_ranges.front().last, commit->blockNumber() - 1);
}

TEST_F(SharedMergeTreeKeeperTest, AdditionsToSeveralPartitionsAreOneCommit)
{
    const auto old = insertParts(1).front();
    const Strings partitions{"a", "b", "a"};
    auto make_additions = [&](const auto & commit)
    {
        auto result = entry("replace", 'f', AttemptID::parse(zkutil::zooKeeperNodeName(commit.fencePath())).counter);
        for (size_t i = 0; i < partitions.size(); ++i)
        {
            auto & part = result.added.emplace_back().part;
            part = parseRecord<PartRecord>(zk->get(table.partsPath() + "/" + old.name));
            const AttemptID id{owner.epoch, 'c', i};
            part.uid = id.toString();
            part.name = fmt::format("{0}_{1}_{1}_2", partitions[i], commit.blockNumbers()[i]);
            part.blobs.front().key = id.blobKey(marker.incarnation, marker.shards, 0);
        }
        return result;
    };

    {
        auto commit = table.allocateAdditions(client, joined, AttemptID{owner.epoch, 'f', 10}, partitions);
        ASSERT_EQ(commit->blockNumbers().size(), 3);
        EXPECT_EQ(commit->blockNumber(), 0);
        EXPECT_LT(commit->blockNumbers()[0], commit->blockNumbers()[2]);
        EXPECT_EQ(zk->getChildren(table.blockNumbersPath("a")).size(), 2);
        EXPECT_EQ(zk->getChildren(table.blockNumbersPath("b")).size(), 1);

        /// A drop of one partition takes its block number away. Then nothing is added to the other one either.
        const auto view = table.readPartitions(*zk, joined, {"b"});
        const auto drop = table.allocateDrop(client, joined, "b", view.at("b"));
        table.removeEarlierFences(*drop, view.at("b"));
        const auto refused = commit->send(make_additions(*commit), pin(0));
        ASSERT_TRUE(std::holds_alternative<Refused>(refused));
        EXPECT_EQ(std::get<Refused>(refused).reason, Refused::Reason::Fence);
        EXPECT_EQ(zk->getChildren(table.partsPath()), Strings{old.name});
    }
    EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("a")).empty());
    EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("b")).empty());

    auto commit = table.allocateAdditions(client, joined, AttemptID{owner.epoch, 'f', 11}, partitions);
    /// The parts of two partitions are exchanged.
    auto wrong = make_additions(*commit);
    std::swap(wrong.added[0], wrong.added[1]);
    EXPECT_THROW(commit->send(wrong, pin(0)), Exception);
    /// Without a fence below the new parts, nothing can be removed.
    wrong = make_additions(*commit);
    wrong.void_ranges.push_back({{0, 0}, "a"});
    EXPECT_THROW(commit->send(wrong, pin(0)), Exception);
    EXPECT_FALSE(commit->mayBeCommitted());

    ASSERT_TRUE(std::holds_alternative<Committed>(commit->send(make_additions(*commit), pin(0))));
    EXPECT_EQ(zk->getChildren(table.partsPath()).size(), 4);
    EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("a")).empty());
    EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("b")).empty());
    EXPECT_FALSE(zk->exists(commit->fencePath()));
}

/// `MOVE PARTITION` from `table` to another one.
class SharedMergeTreeKeeperMoveTest : public SharedMergeTreeKeeperTest
{
protected:
    SharedMergeTreeKeeper::Creation reservation = reserve();
    SharedMergeTreeKeeper other = anotherTable("/other", reservation);
    Replica other_owner{String(32, '7'), String(32, 'd'), String(32, '8'), {}, {}};
    SharedMergeTreeKeeper::JoinedEpoch other_joined{};
    VectorWithMemoryTracking<RemovedPart> old_parts;
    SharedMergeTreeKeeper::PartitionViews view;
    std::unique_ptr<Commit> drop;
    std::unique_ptr<Commit> commit;
    LogEntry in;
    LogEntry out;

    void SetUp() override
    {
        SharedMergeTreeKeeperTest::SetUp();
        other.createTable(*zk, createEntry(), reservation);
        other_joined = other.join(*zk, other_owner, record, JoinMode::Create);
        old_parts = insertParts(2);
        view = readPartition();
        drop = table.allocateDrop(client, joined, "all", view.at("all"));
        prepare(1);
    }

    void prepare(UInt64 number)
    {
        out = entry("move out", 'f', number);
        in = out;
        in.type = "move in";
        in.epoch = other_owner.epoch;
        const AttemptID fence{other_owner.epoch, 'f', number};
        in.id = fence.toString();
        out.cross = {in.id, other.getMarker().incarnation};
        in.cross = {out.id, marker.incarnation};
        out.removed = old_parts;
        out.void_ranges.push_back({{0, drop->blockNumber() - 1}, "all"});

        commit.reset();
        commit = other.allocateReplace(client, other_joined, fence, "all", nullptr, old_parts.size(), "move in");
        for (const auto block : commit->blockNumbers())
        {
            auto & part = in.added.emplace_back().part;
            part = insertEntry(block).added.front().part;
            const AttemptID id{other_owner.epoch, 'c', number * 100 + static_cast<UInt64>(block)};
            part.uid = id.toString();
            part.blobs.front().key = id.blobKey(other.getMarker().incarnation, marker.shards, 0);
        }
    }

    auto send()
    {
        Commit::MoveSource source{std::move(drop), out, pin(2), view, 0};
        auto result = commit->send(in, pin(0), other.checkNoRecovery(*zk, table), nullptr, nullptr, /*metadata_version=*/ {}, &source);
        drop = std::move(source.commit);
        return result;
    }

    void expectMoved(bool is_moved) const
    {
        EXPECT_EQ(zk->getChildren(table.partsPath()).size(), is_moved ? 0 : 2);
        EXPECT_EQ(zk->getChildren(other.partsPath()).size(), is_moved ? 2 : 0);
        EXPECT_EQ(zk->exists(table.logPath(3)), is_moved);
        EXPECT_EQ(zk->exists(other.logPath(1)), is_moved);
        EXPECT_EQ(parseRecord<BlockNumbers>(zk->get(table.blockNumbersPath("all"))).void_ranges.empty(), !is_moved);
    }

    void expectNoFences() const
    {
        EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("all")).empty());
        EXPECT_TRUE(zk->getChildren(other.blockNumbersPath("all")).empty());
        EXPECT_TRUE(zk->getChildren(other.tablePath() + "/attempts").empty());
    }
};

TEST_F(SharedMergeTreeKeeperMoveTest, BothTablesChangeTogether)
{
    const auto result = send();
    ASSERT_TRUE(std::holds_alternative<Committed>(result));
    EXPECT_EQ(std::get<Committed>(result).sequence, 1);
    EXPECT_EQ(std::get<Committed>(result).source_sequence, 3);
    EXPECT_EQ(zk->get(table.logPath(3)), serializeRecord(out));
    EXPECT_EQ(zk->get(other.logPath(1)), serializeRecord(in));
    expectMoved(true);
    expectNoFences();
}

TEST_F(SharedMergeTreeKeeperMoveTest, NeitherSideAlone)
{
    EXPECT_THROW(commit->send(in, pin(0)), Exception);
    EXPECT_THROW(drop->send(out, pin(2), {}, nullptr, &view), Exception);
    auto wrong = [&](auto && change)
    {
        const auto old_in = in;
        const auto old_out = out;
        change();
        EXPECT_THROW(send(), Exception);
        in = old_in;
        out = old_out;
        drop = table.allocateDrop(client, joined, "all", view.at("all"));
        out.void_ranges.front().last = drop->blockNumber() - 1;
    };
    wrong([&] { in.cross->fence = AttemptID{owner.epoch, 'f', 55}.toString(); });
    wrong([&] { out.cross->incarnation = marker.incarnation; });
    wrong([&] { out.removed.pop_back(); });
    expectMoved(false);
}

TEST_F(SharedMergeTreeKeeperMoveTest, RefusalNamesTheTable)
{
    /// A merge in the source.
    const auto path = table.partsPath() + "/" + old_parts.front().name;
    const auto data = zk->get(path);
    zk->remove(path);
    auto result = send();
    ASSERT_TRUE(std::holds_alternative<Refused>(result));
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::MissingInput);
    EXPECT_TRUE(std::get<Refused>(result).is_in_source);
    zk->create(path, data, zkutil::CreateMode::Persistent);
    expectMoved(false);

    /// The block number in the source is still there, so it can be used again. A drop in the destination takes the other ones away.
    ASSERT_TRUE(drop);
    prepare(2);
    zk->remove(other.blockNumbersPath("all") + "/" + zk->getChildren(other.blockNumbersPath("all")).front());
    result = send();
    ASSERT_TRUE(std::holds_alternative<Refused>(result));
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Fence);
    EXPECT_FALSE(std::get<Refused>(result).is_in_source);
    expectMoved(false);

    prepare(3);
    ASSERT_TRUE(std::holds_alternative<Committed>(send()));
    expectMoved(true);
    expectNoFences();
}

TEST_F(SharedMergeTreeKeeperMoveTest, NoPartWithNewerSchema)
{
    /// The parts of the source can have columns now that the other table does not have.
    zk->set(table.metadataPath(), "new schema");
    const auto result = send();
    ASSERT_TRUE(std::holds_alternative<Refused>(result));
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Metadata);
    EXPECT_TRUE(std::get<Refused>(result).is_in_source);
    expectMoved(false);
}

TEST_F(SharedMergeTreeKeeperMoveTest, NoTableWithRecovery)
{
    /// Written by a newer version.
    const auto path = other.tablePath() + "/recovery";
    auto data = zk->get(path);
    data.replace(data.find("off"), 3, "on");
    zk->set(path, data);
    EXPECT_THROW(send(), Exception);
    expectMoved(false);
}

#if USE_LIBFIU
TEST_F(SharedMergeTreeKeeperMoveTest, LostRequestAndLostReply)
{
    FailPointInjection::enableFailPoint("smt_commit_partition_zk_fail_before_op");
    SCOPE_EXIT({ FailPointInjection::disableFailPoint("smt_commit_partition_zk_fail_before_op"); });
    ASSERT_TRUE(std::holds_alternative<Unknown>(send()));
    EXPECT_FALSE(drop);
    EXPECT_EQ(commit->resolve(*zk), std::nullopt);
    EXPECT_EQ(commit->getSourceSequence(), std::nullopt);
    expectMoved(false);
    commit.reset();
    expectNoFences();

    drop = table.allocateDrop(client, joined, "all", view.at("all"));
    prepare(2);
    FailPointInjection::enableFailPoint("smt_commit_partition_zk_fail_after_op");
    SCOPE_EXIT({ FailPointInjection::disableFailPoint("smt_commit_partition_zk_fail_after_op"); });
    ASSERT_TRUE(std::holds_alternative<Unknown>(send()));
    EXPECT_EQ(commit->resolve(*zk), 1);
    EXPECT_EQ(commit->getSourceSequence(), 3);
    expectMoved(true);
    commit.reset();
    expectNoFences();
}

TEST_F(SharedMergeTreeKeeperMoveTest, SourceIsGoneBeforeTheOutcomeIsKnown)
{
    FailPointInjection::enableFailPoint("smt_commit_partition_zk_fail_after_op");
    SCOPE_EXIT({ FailPointInjection::disableFailPoint("smt_commit_partition_zk_fail_after_op"); });
    ASSERT_TRUE(std::holds_alternative<Unknown>(send()));
    zk->removeRecursive(table.tablePath());
    /// The fence of the destination decides, so the outcome does not depend on the other table.
    EXPECT_EQ(commit->resolve(*zk), 1);
    EXPECT_EQ(commit->getSourceSequence(), std::nullopt);
    EXPECT_EQ(zk->getChildren(other.partsPath()).size(), 2);
}
#endif

/// A merge that leaves no rows only removes its sources. If a TTL has decided that, an `ALTER` in between refuses it.
TEST_F(SharedMergeTreeKeeperTest, MergeWithoutResult)
{
    auto merge = prepareMerge();
    merge.added.clear();
    Coordination::Stat stat;
    zk->get(table.metadataPath(), &stat);
    const auto version = stat.version;
    const Coordination::Requests extra{zkutil::makeCheckRequest(table.metadataPath(), version)};

    {
        auto job = acquireJob(merge, 1);
        auto other = merge;
        other.removed[0].name = "other_0_0_0";
        other.removed[1].name = "other_1_1_0";
        EXPECT_THROW(job->send(other, pin(2)), Exception);
        EXPECT_FALSE(job->mayBeCommitted());
    }

    zk->set(table.metadataPath(), zk->get(table.metadataPath()));
    {
        auto job = acquireJob(merge, 2);
        const auto result = std::get<Refused>(job->send(merge, pin(2), extra));
        EXPECT_EQ(result.reason, Refused::Reason::Other);
        EXPECT_EQ(result.extra_index, 0);
        EXPECT_EQ(result.code, Coordination::Error::ZBADVERSION);
        EXPECT_EQ(zk->getChildren(table.partsPath()).size(), 2);
        EXPECT_FALSE(zk->exists(table.logPath(3)));
    }

    auto job = acquireJob(merge, 3);
    const auto fence = job->fencePath();
    EXPECT_EQ(std::get<Committed>(job->send(merge, pin(2), {zkutil::makeCheckRequest(table.metadataPath(), version + 1)})).sequence, 3);
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
    EXPECT_FALSE(zk->exists(fence));
    EXPECT_TRUE(parseRecord<LogEntry>(zk->get(table.logPath(3))).added.empty());
}

TEST_F(SharedMergeTreeKeeperTest, ReferenceNeedsARemovedPart)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    auto & part = merge.added.front().part;
    const auto & source = merge.removed.front();
    /// The cleaner may have decided already to delete the objects of a part that is not in the table.
    const AttemptID owner_id{owner.epoch, 'i', 77};
    part.blobs.front().key = owner_id.blobKey(marker.incarnation, marker.shards, 0);
    part.own_bytes = 0;
    part.own_blobs = 0;
    part.deps.push_back({owner_id.toString(), marker.incarnation, source.own_blobs, source.own_bytes});
    ASSERT_NO_THROW(serializeRecord(merge));
    try
    {
        job->send(merge, pin(2));
        FAIL() << "Committed without protecting the owner";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
    }
    EXPECT_FALSE(job->mayBeCommitted());
    EXPECT_FALSE(zk->exists(table.referencesPath(owner_id.toString())));
    EXPECT_FALSE(zk->exists(table.logPath(3)));
}

TEST_F(SharedMergeTreeKeeperTest, ExtraRefusalHasRelativeIndex)
{
    auto insert = allocate();
    Coordination::Requests extra{
        zkutil::makeCheckRequest(table.metadataPath(), -1), zkutil::makeCheckRequest("/t/absent", -1)};
    auto result = std::get<Refused>(insert->send(insertEntry(0), pin(0), extra));
    EXPECT_EQ(result.reason, Refused::Reason::Other);
    EXPECT_EQ(result.extra_index, 1);
    EXPECT_EQ(result.path, "/t/absent");
    EXPECT_FALSE(insert->mayBeCommitted());
    EXPECT_TRUE(zk->exists(insert->fencePath()));
}

TEST_F(SharedMergeTreeKeeperTest, AttemptWithoutAnyAddedPart)
{
    auto change = entry("empty", 'f', 1);
    auto fence = "/t/attempts/" + change.id;
    zk->create(fence, serializeRecord(Attempt{"empty", 1, {}}), zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(table.adoptFence(client, zk, joined, "/t/log/log-0000000000"), Exception);
    EXPECT_THROW(table.adoptFence(client, zk, joined, "/t/attempts/" + String(32, 'f') + "-f1"), Exception);
    auto attempt = table.adoptFence(client, zk, joined, fence);
    EXPECT_EQ(std::get<Committed>(attempt->send(change, pin(0))).sequence, 1);
    EXPECT_FALSE(zk->exists(fence));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(change));
}

TEST_F(SharedMergeTreeKeeperTest, AttemptRequiresItsOwnEntry)
{
    auto merge = prepareMerge();
    auto change = entry("empty", 'f', 1);
    auto path = "/t/attempts/" + change.id;
    zk->create(path, serializeRecord(Attempt{"empty", 1, {}}), zkutil::CreateMode::Ephemeral);
    auto attempt = table.adoptFence(client, zk, joined, path);
    ASSERT_THROW(attempt->send(merge, pin(2)), Exception);
    ASSERT_THROW(attempt->send(insertEntry(2, 2), pin(2)), Exception);
    EXPECT_THROW(attempt->send(entry("empty", 'f', 2), pin(2)), Exception);
    EXPECT_FALSE(attempt->mayBeCommitted());
    EXPECT_FALSE(zk->exists(table.logPath(3)));
    EXPECT_TRUE(zk->exists(path));
    keeper->before_write = []
    {
        throw std::bad_alloc();
    };
    attempt.reset();
    EXPECT_FALSE(zk->expired());
    EXPECT_TRUE(zk->exists(path));
}

TEST_F(SharedMergeTreeKeeperTest, DropDetachedUsesUID)
{
    auto change = entry("drop", 'f', 1);
    auto detached = insertEntry(0).added.front().part;
    detached.uid = AttemptID{owner.epoch, 'c', 1}.toString();
    detached.blobs.front().key = AttemptID::parse(detached.uid).blobKey(marker.incarnation, marker.shards, 0);
    change.removed.push_back(detached);
    auto fence = "/t/attempts/" + change.id;
    auto path = "/t/detached/" + detached.uid;
    auto live = table.partsPath() + "/" + detached.name;
    zk->create(live, serializeRecord(insertEntry(0).added.front().part), zkutil::CreateMode::Persistent);
    zk->create(path, serializeRecord(detached), zkutil::CreateMode::Persistent);
    zk->create(fence, serializeRecord(Attempt{"drop", 1, {}}), zkutil::CreateMode::Ephemeral);
    auto attempt = table.adoptFence(client, zk, joined, fence);
    auto result = attempt->send(change, pin(0));
    EXPECT_EQ(std::get<Committed>(result).sequence, 1);
    EXPECT_FALSE(zk->exists(path));
    EXPECT_TRUE(zk->exists(live));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(change));
}

TEST_F(SharedMergeTreeKeeperTest, AttachDoesNotRemoveLivePartOfSameName)
{
    auto attempt = table.allocateAttach(client, joined, "all");
    auto change = insertEntry(attempt->blockNumber());
    change.type = "attach";
    auto & added = change.added.front().part;
    added.uid = change.id = AttemptID{owner.epoch, 'c', 1}.toString();
    added.blobs.front().key = AttemptID::parse(change.id).blobKey(marker.incarnation, marker.shards, 0);
    auto source = insertEntry(attempt->blockNumber() + 1).added.front().part;
    auto live = table.partsPath() + "/" + source.name;
    zk->create(live, serializeRecord(source), zkutil::CreateMode::Persistent);
    source.uid = AttemptID{owner.epoch, 'c', 0}.toString();
    change.removed.push_back(source);

    auto result = std::get<Refused>(attempt->send(change, pin(0)));
    EXPECT_EQ(result.reason, Refused::Reason::MissingInput);
    EXPECT_EQ(result.path, "/t/detached/" + source.uid);
    EXPECT_TRUE(zk->exists(live));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, JobFenceGoneBeforeSend)
{
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    zk->remove(job->fencePath());
    auto result = std::get<Refused>(job->send(merge, pin(2)));
    EXPECT_EQ(result.reason, Refused::Reason::Fence);
    EXPECT_EQ(result.path, job->fencePath());
    EXPECT_EQ(result.code, Coordination::Error::ZNONODE);
    EXPECT_FALSE(job->mayBeCommitted());
    EXPECT_EQ(zk->getChildren(table.partsPath()).size(), 2);
    EXPECT_FALSE(zk->exists(table.logPath(3)));
}

#if USE_LIBFIU
TEST_F(SharedMergeTreeKeeperTest, LostInsertInLiveSession)
{
    for (bool after : {false, true})
    {
        const String point = after ? "smt_commit_write_zk_fail_after_op" : "smt_commit_write_zk_fail_before_op";
        FailPointInjection::enableFailPoint(point);
        SCOPE_EXIT({ FailPointInjection::disableFailPoint(point); });
        auto insert = allocate();
        ASSERT_NO_FATAL_FAILURE(expectUnknown(*insert));
        ASSERT_FALSE(zk->expired());
        EXPECT_EQ(zk->exists(insert->fencePath()), !after);
        EXPECT_EQ(insert->resolve(*zk), after ? std::optional<Int64>(1) : std::nullopt);
        EXPECT_FALSE(zk->exists(insert->fencePath()));
    }
}

TEST_F(SharedMergeTreeKeeperTest, LostJobInLiveSession)
{
    FailPointInjection::enableFailPoint("smt_commit_merge_mutate_zk_fail_before_op");
    SCOPE_EXIT({ FailPointInjection::disableFailPoint("smt_commit_merge_mutate_zk_fail_before_op"); });
    auto merge = prepareMerge();
    auto job = acquireJob(merge);
    ASSERT_TRUE(std::holds_alternative<Unknown>(job->send(merge, pin(2))));
    ASSERT_TRUE(zk->exists(job->fencePath()));
    EXPECT_EQ(job->resolve(*zk), std::nullopt);
    FailPointInjection::enableFailPoint("smt_commit_merge_mutate_zk_fail_after_op");
    SCOPE_EXIT({ FailPointInjection::disableFailPoint("smt_commit_merge_mutate_zk_fail_after_op"); });
    auto retry = acquireJob(merge, 2);
    ASSERT_TRUE(std::holds_alternative<Unknown>(retry->send(merge, pin(2))));
    EXPECT_FALSE(zk->exists(retry->fencePath()));
    EXPECT_EQ(retry->resolve(*zk), 3);
    EXPECT_FALSE(zk->expired());
}
#endif

TEST_F(SharedMergeTreeKeeperTest, LostRefusalReleasesFenceOnDestruction)
{
    auto insert = allocate();
    const auto path = insert->fencePath();
    zk->set(table.metadataPath(), "new schema");
    keeper->fail_after_multi = true;
    keeper->expected_result = Coordination::Error::ZBADVERSION;
    expectUnknown(*insert);
    ASSERT_TRUE(zk->exists(path));
    insert.reset();
    EXPECT_FALSE(zk->expired());
    EXPECT_FALSE(zk->exists(path));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, FailedFenceReleaseEndsOnlyItsOwnSession)
{
    auto insert = allocate();
    std::unique_ptr<Coordination::IKeeper> impl = std::make_unique<Coordination::TestKeeper>(zkutil::ZooKeeperArgs{});
    auto replacement = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::move(impl));
    client->setKeeper(replacement);
    keeper->before_write = []
    {
        EXPECT_TRUE(LockMemoryExceptionInThread::isBlocked(VariableContext::Global, true));
        throw std::bad_alloc();
    };
    insert.reset();
    EXPECT_TRUE(zk->expired());
    EXPECT_FALSE(replacement->expired());
}

TEST_F(SharedMergeTreeKeeperTest, BlockNumberLostToLocalException)
{
    allocate();
    keeper->fail_after_multi = true;
    EXPECT_THROW(allocate(), std::bad_alloc);
    EXPECT_TRUE(keeper->protected_allocation);
    EXPECT_TRUE(zk->expired());
}

TEST_F(SharedMergeTreeKeeperTest, IncarnationLostToLocalException)
{
    keeper->fail_after_multi = true;
    EXPECT_THROW(reserve(), std::bad_alloc);
    EXPECT_TRUE(keeper->protected_allocation);
    ASSERT_FALSE(zk->expired());
    auto reservations = zk->getChildren("/smt/creating");
    ASSERT_EQ(reservations.size(), 1);
    auto next = reserve();
    EXPECT_NE(next.fencePath(), "/smt/creating/" + reservations.front());
    EXPECT_EQ(zk->getChildren("/smt/creating").size(), 2);
    next.cancel(*zk);
    EXPECT_EQ(zk->getChildren("/smt/creating"), reservations);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, RejectedAllocationKeepsSession)
{
    allocate();
    keeper->reject_multi = true;
    EXPECT_THROW(allocate(), Coordination::Exception);
    EXPECT_FALSE(zk->expired());
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_TRUE(zk->getChildren("/t/block_numbers/all").empty());

    keeper->reject_multi = true;
    EXPECT_THROW(reserve(), Coordination::Exception);
    EXPECT_FALSE(zk->expired());
    EXPECT_TRUE(zk->getChildren("/smt/creating").empty());
}

TEST_F(SharedMergeTreeKeeperTest, LostAllocationReplyExpiresFence)
{
    /// Populate the base cache, so the failure is at allocation itself.
    allocate();
    keeper->expire_after_multi = true;
    EXPECT_THROW(allocate(), Coordination::Exception);
    EXPECT_TRUE(zk->expired());
}

TEST_F(SharedMergeTreeKeeperTest, LostReplyThenPartRemoved)
{
    auto insert = allocate();
    client->forceFailureAfterOperation();
    expectUnknown(*insert);
    ASSERT_TRUE(zk->exists(table.logPath(1)));
    zk->remove("/t/parts/all_0_0_0");
    EXPECT_EQ(insert->resolve(*zk), 1);
    EXPECT_TRUE(insert->mayBeCommitted());
}

TEST_F(SharedMergeTreeKeeperTest, UnsentCommitLosesToFenceRemoval)
{
    auto insert = allocate();
    client->forceFailureBeforeOperation();
    expectUnknown(*insert);
    ASSERT_TRUE(zk->exists(insert->fencePath()));
    EXPECT_EQ(insert->resolve(*zk), std::nullopt);
    EXPECT_FALSE(zk->exists(insert->fencePath()));
    EXPECT_FALSE(insert->mayBeCommitted());
}

TEST_F(SharedMergeTreeKeeperTest, ExpiredClientReleasesFenceOnOriginalSession)
{
    allocate();
    client = std::make_shared<ZooKeeperWithFaultInjection>(zk, 0.0, 1, "test", nullptr);
    auto insert = allocate();
    auto path = insert->fencePath();
    client->forceFailureBeforeOperation();
    ASSERT_NO_FATAL_FAILURE(expectUnknown(*insert));
    ASSERT_TRUE(client->expired());
    EXPECT_TRUE(zk->exists(path));
    try
    {
        allocate();
        FAIL() << "Allocated through an expired client";
    }
    catch (const Coordination::Exception & e)
    {
        EXPECT_EQ(e.code, Coordination::Error::ZSESSIONEXPIRED);
    }
    insert.reset();
    EXPECT_FALSE(zk->expired());
    EXPECT_TRUE(zk->getChildren("/t/block_numbers/all").empty());
    client = std::make_shared<ZooKeeperWithFaultInjection>(zk);
    EXPECT_EQ(allocate()->blockNumber(), 2);
}

TEST_F(SharedMergeTreeKeeperTest, NoNegativeEvidenceWithGap)
{
    auto insert = allocate();
    client->forceFailureAfterOperation();
    expectUnknown(*insert);
    zk->remove(table.logPath(1));
    zk->create("/t/log/log-", serializeRecord(entry("empty", 'f', 2)), zkutil::CreateMode::PersistentSequential);
    EXPECT_THROW(insert->resolve(*zk), Exception);
    EXPECT_TRUE(insert->mayBeCommitted());
}

TEST_F(SharedMergeTreeKeeperTest, NoNegativeEvidenceAfterClosingEpoch)
{
    auto insert = allocate();
    client->forceFailureBeforeOperation();
    expectUnknown(*insert);
    zk->remove(insert->fencePath());
    auto next = owner;
    next.epoch = String(32, 'f');
    auto close = closeEntry(next.epoch);
    table.join(*zk, next, record, JoinMode::Attach, &close);
    EXPECT_THROW(insert->resolve(*zk), Exception);
    EXPECT_TRUE(insert->mayBeCommitted());
}

TEST_F(SharedMergeTreeKeeperTest, FencesCannotCrossIncarnations)
{
    auto insert = allocate();
    client->forceFailureBeforeOperation();
    expectUnknown(*insert);
    zk->remove(table.markerPath());
    zk->remove(insert->fencePath());
    zk->create(insert->fencePath(), "replacement", zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(insert->resolve(*zk), Exception);
    EXPECT_EQ(zk->get(insert->fencePath()), "replacement");
}

TEST_F(SharedMergeTreeKeeperTest, FaultAfterPathReuse)
{
    client = std::make_shared<ZooKeeperWithFaultInjection>(zk, 0.0, 1, "test", nullptr);
    auto pending = allocate();
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    table.finishDrop(*zk);

    auto reservation = reserve();
    auto next = anotherTable("/t", reservation);
    next.createTable(*zk, createEntry(), reservation);
    auto replacement = owner;
    replacement.epoch = next.newEpoch(*zk);
    auto active = next.join(*zk, replacement, record, JoinMode::Create);
    auto other = std::get<std::unique_ptr<Insert>>(next.allocateInsert(std::make_shared<ZooKeeperWithFaultInjection>(zk), active, "all", {}));
    ASSERT_EQ(other->fencePath(), pending->fencePath());
    ASSERT_TRUE(zk->exists(other->fencePath()));

    client->forceFailureBeforeOperation();
    ASSERT_NO_FATAL_FAILURE(expectUnknown(*pending));
    EXPECT_TRUE(zk->exists(other->fencePath()));
    pending.reset();
    EXPECT_TRUE(zk->exists(other->fencePath()));
    EXPECT_FALSE(zk->expired());
}

TEST_F(SharedMergeTreeKeeperTest, FaultAfterFenceRelease)
{
    client = std::make_shared<ZooKeeperWithFaultInjection>(zk, 0.0, 1, "test", nullptr);
    auto path = allocate()->fencePath();
    ASSERT_FALSE(zk->exists(path));
    zk->create(path, "replacement", zkutil::CreateMode::Ephemeral);
    client->forceFailureBeforeOperation();
    EXPECT_THROW(client->get(table.metadataPath()), Coordination::Exception);
    EXPECT_EQ(zk->get(path), "replacement");
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedMarkerCannotReleaseFences)
{
    auto unused = allocate();
    auto path = unused->fencePath();
    client = std::make_shared<ZooKeeperWithFaultInjection>(zk);
    auto pending = allocate();
    client->forceFailureBeforeOperation();
    expectUnknown(*pending);
    auto bytes = zk->get(table.markerPath());
    zk->remove(table.markerPath());
    zk->create(table.markerPath(), bytes, zkutil::CreateMode::Persistent);
    unused.reset();
    EXPECT_TRUE(zk->exists(path));
    EXPECT_THROW(pending->resolve(*zk), Exception);
    EXPECT_TRUE(zk->exists(pending->fencePath()));
    EXPECT_TRUE(pending->mayBeCommitted());
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedEpochCannotCommitOrAllocate)
{
    auto insert = allocate();
    closeForCleanup();
    zk->create(table.epochPath(owner.epoch), serializeRecord(record), zkutil::CreateMode::Persistent);
    EXPECT_THROW(allocate(), zkutil::KeeperMultiException);
    EXPECT_EQ(std::get<Refused>(insert->send(insertEntry(0), pin(0))).reason, Refused::Reason::Epoch);
    EXPECT_FALSE(insert->mayBeCommitted());
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedEpochCannotProveAbsence)
{
    auto insert = allocate();
    client->forceFailureBeforeOperation();
    expectUnknown(*insert);
    zk->remove(insert->fencePath());
    closeForCleanup();
    zk->create(table.epochPath(owner.epoch), serializeRecord(record), zkutil::CreateMode::Persistent);
    EXPECT_THROW(insert->resolve(*zk), Exception);
    EXPECT_TRUE(insert->mayBeCommitted());
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedMarkerCannotAdmitStaleJoin)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    auto stale = table.prepareJoin(*zk, next, record, JoinMode::Attach, &close);
    auto bytes = zk->get(table.markerPath());
    zk->remove(table.markerPath());
    zk->create(table.markerPath(), bytes, zkutil::CreateMode::Persistent);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_FALSE(zk->exists(table.epochPath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, RejectOtherTableAndTakeOverInactiveName)
{
    auto next = owner;
    next.epoch = String(32, 'f');
    next.table_uuid = String(32, '1');
    auto close = closeEntry(next.epoch);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close), Exception);
    zk->remove(table.epochPath(owner.epoch) + "/active");
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach, &close), Exception);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Create, &close), Exception);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::TakeOverInactive, &close), Exception);
    table.join(*zk, next, record, JoinMode::TakeOverInactive, &close, observe());
    ASSERT_FALSE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, close), DropResult::NotOwner);
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_THROW(allocate(), zkutil::KeeperMultiException);
}

TEST_F(SharedMergeTreeKeeperTest, AttachCannotTakeAnotherOrMissingName)
{
    closeForCleanup();
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, 'f');
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach), Exception);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Create), Exception);
    EXPECT_EQ(zk->get(table.replicaPath("r1")), serializeRecord(owner));
    zk->remove(table.replicaPath("r1"));
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach), Exception);
    EXPECT_FALSE(zk->exists(table.replicaPath("r1")));
    next.table_uuid = String(32, '0');
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Create), Exception);
    EXPECT_FALSE(zk->exists(table.replicaPath("r1")));
}

TEST_F(SharedMergeTreeKeeperTest, ValidateTableBeforeChangingMembership)
{
    EXPECT_THROW(SharedMergeTreeKeeper::initializeRoot(*zk, "/wrong/../root", marker.root_id), Exception);
    EXPECT_FALSE(zk->exists("/wrong"));
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    auto wrong = registry;
    wrong.bucket = "different";
    SharedMergeTreeKeeper misplaced(marker, wrong, /*has_recovery_=*/ false);
    EXPECT_THROW(misplaced.join(*zk, next, record, JoinMode::Attach, &close), Exception);
    EXPECT_THROW(dropCompared(misplaced, *zk, record.replica, owner, close), Exception);
    zk->set("/t/format", serializeRecord(Format{}) + "feature: unknown\n");
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach, &close), Exception);
    EXPECT_TRUE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.epochPath(next.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, DistinctEpochsAcrossIncarnationsAndSessions)
{
    auto other_marker = marker;
    auto other_registry = registry;
    other_marker.incarnation = other_registry.incarnation = String(32, '1');
    SharedMergeTreeKeeper other(other_marker, other_registry, /*has_recovery_=*/ false);
    const auto random = UUIDHelpers::generateV4();
    auto epoch = table.newEpoch(*zk, random);
    EXPECT_EQ(epoch, table.newEpoch(*zk, random));
    EXPECT_NE(epoch, other.newEpoch(*zk, random));

    struct AnotherSession final : Coordination::TestKeeper
    {
        using TestKeeper::TestKeeper;
        int64_t getSessionID() const override { return session_id + 1; }
    };
    auto other_session = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(
        std::unique_ptr<Coordination::IKeeper>(std::make_unique<AnotherSession>(zkutil::ZooKeeperArgs{})));
    EXPECT_NE(epoch, table.newEpoch(*other_session, random));
    EXPECT_EQ(AttemptID::parse(epoch + "-i0").epoch, epoch);
}

TEST_F(SharedMergeTreeKeeperTest, RestartWithExpiredSession)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto close = closeEntry(next.epoch);
    zk->remove(table.epochPath(owner.epoch) + "/active");
    zk->set(table.replicaPath("r1"), serializeRecord(owner) + "x-test: data\n");
    table.join(*zk, next, record, JoinMode::Attach, &close);
    EXPECT_TRUE(zk->exists(table.epochPath(next.epoch)));
    EXPECT_EQ(zk->get(table.replicaPath("r1")), serializeRecord(next) + "x-test: data\n");
    EXPECT_EQ(parseRecord<LogEntry>(zk->get(table.logPath(1))).closed, owner.epoch);
}

TEST_F(SharedMergeTreeKeeperTest, ReconnectWinsAgainstOtherOwner)
{
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, '1');
    auto close = closeEntry(next.epoch);
    const auto active = table.epochPath(owner.epoch) + "/active";
    auto bytes = zk->get(active);
    zk->remove(active);
    auto takeover = table.prepareJoin(*zk, next, record, JoinMode::TakeOverInactive, &close, observe());
    zk->create(active, bytes, zkutil::CreateMode::Ephemeral);
    EXPECT_THROW(zk->multi(takeover), zkutil::KeeperMultiException);
    EXPECT_TRUE(zk->exists(active));
    EXPECT_TRUE(zk->exists(table.positionPath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.epochPath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, CompetingJoinsOnClosedName)
{
    closeForCleanup();
    auto first = owner;
    first.epoch = table.newEpoch(*zk);
    auto second = owner;
    second.epoch = table.newEpoch(*zk);
    auto a = table.prepareJoin(*zk, first, record, JoinMode::Create);
    auto b = table.prepareJoin(*zk, second, record, JoinMode::Create);
    zk->multi(a);
    EXPECT_THROW(zk->multi(b), zkutil::KeeperMultiException);
    EXPECT_TRUE(zk->exists(table.epochPath(first.epoch)));
    EXPECT_FALSE(zk->exists(table.epochPath(second.epoch)));
    EXPECT_EQ(parseRecord<Replica>(zk->get(table.replicaPath("r1"))).epoch, first.epoch);
}

TEST_F(SharedMergeTreeKeeperTest, RecreatedNameAtVersionZero)
{
    closeForCleanup();
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    auto stale = table.prepareJoin(*zk, next, record, JoinMode::Create);
    const auto name = table.replicaPath("r1");
    zk->remove(name);
    zk->create(name, serializeRecord(owner), zkutil::CreateMode::Persistent);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_FALSE(zk->exists(table.epochPath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, MissingProofCannotCloseOrTakeName)
{
    closeForCleanup();
    zk->remove("/t/closed_epochs/" + owner.epoch);
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach), Exception);
    EXPECT_THROW(dropCompared(table, *zk, record.replica, owner, closeEntry()), Exception);
    EXPECT_EQ(zk->get(table.replicaPath("r1")), serializeRecord(owner));
    EXPECT_TRUE(zk->exists(table.markerPath()));
}

TEST_F(SharedMergeTreeKeeperTest, MissingPositionIsNotAConcurrentDrop)
{
    zk->remove(table.positionPath(owner.epoch));
    EXPECT_THROW(dropCompared(table, *zk, record.replica, owner, closeEntry()), Exception);
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_TRUE(zk->exists(table.epochPath(owner.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, CompactionCannotHideReusedEpoch)
{
    closeForCleanup();
    auto second = record;
    second.replica = "r2";
    auto stale = table.prepareJoin(*zk, owner, second, JoinMode::Create);
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    stale = table.prepareJoin(*zk, owner, second, JoinMode::Create);
    zk->multi({
        zkutil::makeRemoveRequest("/t/closed_epochs/" + owner.epoch, -1),
        zkutil::makeSetRequest("/t/closed_epochs", serializeRecord(ClosedEpochs{{owner.epoch}, {}}), -1)});
    EXPECT_THROW(zk->multi(stale), zkutil::KeeperMultiException);
    EXPECT_THROW(table.join(*zk, owner, second, JoinMode::Create), Exception);
    EXPECT_FALSE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
}

TEST_F(SharedMergeTreeKeeperTest, RestartDuringLastDrop)
{
    auto registry_path = "/smt/tables/" + marker.incarnation;
    auto data = zk->get(registry_path) + "x-test: bucket\n";
    zk->set(registry_path, data);
    auto close = closeEntry(table.newEpoch(*zk));

    /// A copy of the server has the same UUIDs. While it is connected, it keeps the name.
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch, observe()), DropResult::Active);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_TRUE(zk->exists(table.markerPath()));
    zk->remove(table.activePath(owner.epoch));

    auto another = owner;
    another.table_uuid = String(32, '1');
    EXPECT_EQ(dropCompared(table, *zk, "r1", another, close, DropAuthor::FreshEpoch, observe()), DropResult::NotOwner);
    another = owner;
    another.epoch = table.newEpoch(*zk);
    EXPECT_EQ(dropCompared(table, *zk, "r1", another, close, DropAuthor::FreshEpoch, observe()), DropResult::NotOwner);
    another.epoch.clear();
    EXPECT_THROW(dropCompared(table, *zk, "r1", another, close, DropAuthor::FreshEpoch, observe()), Exception);

    /// It was connected for a moment while nobody looked.
    EXPECT_THROW(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch), Exception);
    const auto before = observe();
    zk->create(table.activePath(owner.epoch), serializeRecord(Active{owner.server, {}}), zkutil::CreateMode::Ephemeral);
    zk->remove(table.activePath(owner.epoch));
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch, before), DropResult::Retry);
    EXPECT_TRUE(zk->exists(table.markerPath()));

    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch, observe()), DropResult::Dropping);
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + close.epoch));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_EQ(zk->get("/smt/dropped_tables/" + marker.incarnation), data);
}

TEST_F(SharedMergeTreeKeeperTest, CloseEntryRequiresAuthor)
{
    auto next = owner;
    next.epoch = createEntry().epoch;
    auto close = closeEntry(next.epoch);
    ASSERT_TRUE(zk->exists("/t/closed_epochs/" + next.epoch));
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach, &close), zkutil::KeeperMultiException);
    next.epoch = table.newEpoch(*zk);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach, &close), Exception);
    EXPECT_THROW(dropCompared(table, *zk, "r1", owner, close), Exception);

    zk->remove(table.activePath(owner.epoch));
    EXPECT_THROW(dropCompared(table, *zk, "r1", owner, close, DropAuthor::FreshEpoch, observe()), zkutil::KeeperMultiException);
    EXPECT_THROW(dropCompared(table, *zk, "r1", owner, closeEntry(owner.epoch), DropAuthor::FreshEpoch, observe()), zkutil::KeeperMultiException);
    auto fresh = closeEntry(next.epoch);
    fresh.resolved[0] = 1;
    EXPECT_THROW(dropCompared(table, *zk, "r1", owner, fresh, DropAuthor::FreshEpoch, observe()), Exception);
    zk->set("/t/closed_epochs", serializeRecord(ClosedEpochs{{next.epoch}, {}}));
    EXPECT_THROW(dropCompared(table, *zk, "r1", owner, closeEntry(next.epoch), DropAuthor::FreshEpoch, observe()), Exception);
    EXPECT_TRUE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
}

TEST_F(SharedMergeTreeKeeperTest, RemoveOnlyInactiveNameAndKeepTheTable)
{
    auto close = closeEntry(table.newEpoch(*zk));
    EXPECT_THROW(table.removeMember(*zk, "r1", "", close), Exception);
    EXPECT_EQ(table.removeMember(*zk, "r1", close.epoch, close), RemoveResult::NotFound);
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, close), RemoveResult::Active);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, close, nullptr, observe()), RemoveResult::Active);
    zk->remove(table.activePath(owner.epoch));
    /// The owner can be connected without `active`.
    EXPECT_THROW(table.removeMember(*zk, "r1", owner.epoch, close), Exception);
    EXPECT_TRUE(zk->exists(table.replicaPath("r1")));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    /// Another node shows that its server has come back.
    zk->create("/server_is_alive", "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, close, nullptr, observe(), "/server_is_alive"), RemoveResult::Active);
    EXPECT_TRUE(zk->exists(table.replicaPath("r1")));
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    zk->remove("/server_is_alive");
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, close, nullptr, observe(), "/server_is_alive"), RemoveResult::Removed);
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, close), RemoveResult::NotFound);
    EXPECT_TRUE(zk->getChildren("/t/members").empty());
    EXPECT_TRUE(zk->getChildren("/t/epochs").empty());
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + close.epoch));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(close));
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    EXPECT_THROW(table.join(*zk, next, record, JoinMode::Attach), Exception);
    table.join(*zk, next, record, JoinMode::Create);
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, close), RemoveResult::NotFound);
    EXPECT_TRUE(zk->exists(table.activePath(next.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, NamesOfADatabaseReplica)
{
    const DatabaseReplica wanted{"/databases/d", "s1", "1"};
    auto join = [&](const String & name, const std::optional<DatabaseReplica> & database_replica)
    {
        auto member = owner;
        member.epoch = table.newEpoch(*zk);
        member.database_replica = database_replica;
        auto member_record = record;
        member_record.replica = name;
        table.join(*zk, member, member_record, JoinMode::Create);
    };
    EXPECT_EQ(table.findMembers(*zk, wanted), Strings{});
    join("1", {});
    join("a", wanted);
    join("b", DatabaseReplica{"/databases/d", "s1", "2"});
    join("c", DatabaseReplica{"/databases/d", "s2", "1"});
    join("d", DatabaseReplica{"/databases/e", "s1", "1"});
    join("e", wanted);
    auto names = table.findMembers(*zk, wanted);
    std::ranges::sort(names);
    EXPECT_EQ(names, (Strings{"a", "e"}));

    /// It can be the one.
    zk->set(table.replicaPath("b"), "damaged");
    EXPECT_THROW(table.findMembers(*zk, wanted), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, RemoveWithJoinedAuthor)
{
    auto target = owner;
    target.epoch = table.newEpoch(*zk);
    auto second = record;
    second.replica = "r2";
    table.join(*zk, target, second, JoinMode::Create);
    zk->remove(table.activePath(target.epoch));
    auto close = closeEntry();
    close.closed = target.epoch;
    auto stale = joined;
    ++stale.epoch_czxid;
    const auto quiet = observe(target.epoch);
    EXPECT_THROW(table.removeMember(*zk, "r2", target.epoch, close, &joined), Exception);
    EXPECT_THROW(table.removeMember(*zk, "r2", target.epoch, close, &stale, quiet), zkutil::KeeperMultiException);
    EXPECT_TRUE(zk->exists(table.replicaPath("r2")));
    EXPECT_EQ(table.removeMember(*zk, "r2", target.epoch, close, &joined, quiet), RemoveResult::Removed);
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
    EXPECT_FALSE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + target.epoch));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(close));
}

TEST_F(SharedMergeTreeKeeperTest, OwnerShowsUpBeforeRemoval)
{
    auto target = owner;
    target.epoch = table.newEpoch(*zk);
    auto second = record;
    second.replica = "r2";
    const auto live = table.join(*zk, target, second, JoinMode::Create);
    const auto active = table.activePath(target.epoch);
    zk->remove(active);
    auto close = closeEntry();
    close.closed = target.epoch;

    auto sign = [&] { EXPECT_TRUE(table.signalLife(*zk, live)); };
    auto reconnect_briefly = [&]
    {
        EXPECT_EQ(table.reconnect(*zk, live), SharedMergeTreeKeeper::ReconnectResult::Active);
        zk->remove(active);
    };
    for (const auto & show_up : std::vector<std::function<void()>>{sign, reconnect_briefly})
    {
        const auto before = observe(target.epoch);
        /// After the last read by the statement.
        keeper->before_write = show_up;
        EXPECT_EQ(table.removeMember(*zk, "r2", target.epoch, close, &joined, before), RemoveResult::Retry);
        EXPECT_FALSE(keeper->before_write);
        EXPECT_NE(observe(target.epoch), before);
        EXPECT_FALSE(zk->exists(active));
        EXPECT_EQ(zk->get(table.replicaPath("r2")), serializeRecord(target));
        EXPECT_FALSE(zk->exists("/t/closed_epochs/" + target.epoch));
        EXPECT_FALSE(zk->exists(table.logPath(1)));
    }
    EXPECT_EQ(table.removeMember(*zk, "r2", target.epoch, close, &joined, observe(target.epoch)), RemoveResult::Removed);
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(close));
}

TEST_F(SharedMergeTreeKeeperTest, RemoveAlreadyClosedName)
{
    closeForCleanup();
    EXPECT_EQ(table.removeMember(*zk, "r1", owner.epoch, closeEntry(table.newEpoch(*zk))), RemoveResult::Removed);
    EXPECT_TRUE(zk->getChildren("/t/members").empty());
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_FALSE(zk->exists(table.logPath(2)));
}

TEST_F(SharedMergeTreeKeeperTest, ZeroUUIDCannotProveOwnership)
{
    auto ordinary = owner;
    ordinary.table_uuid = String(32, '0');
    auto damaged = serializeRecord(owner);
    constexpr std::string_view key = "table uuid: ";
    auto start = damaged.find(key);
    ASSERT_NE(start, String::npos);
    damaged.replace(start + key.size(), 32, ordinary.table_uuid);
    zk->set(table.replicaPath("r1"), damaged);
    auto restarting = ordinary;
    EXPECT_THROW(dropCompared(table, *zk, "r1", restarting, closeEntry(table.newEpoch(*zk)), DropAuthor::FreshEpoch, observe()), Exception);
    restarting.epoch = table.newEpoch(*zk);
    auto close = closeEntry();
    EXPECT_THROW(table.join(*zk, restarting, record, JoinMode::Attach, &close), Exception);
    EXPECT_TRUE(zk->exists(table.epochPath(owner.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, LastDropAndLostReply)
{
    auto other = owner;
    other.epoch = String(32, 'f');
    auto second = record;
    second.replica = "r2";
    table.join(*zk, other, second, JoinMode::Create);
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Left);
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::NotOwner);

    auto close = closeEntry();
    close.epoch = other.epoch;
    close.id = AttemptID{other.epoch, 'f', 1}.toString();
    close.closed = other.epoch;
    close.replica = "r2";
    zk->remove(table.epochPath(other.epoch) + "/active");
    EXPECT_EQ(dropCompared(table, *zk, "r2", other, close), DropResult::Dropping);
    EXPECT_FALSE(zk->exists(table.markerPath()));
    EXPECT_TRUE(zk->exists("/t/dropping-" + marker.incarnation));
    EXPECT_FALSE(zk->exists("/smt/tables/" + marker.incarnation));
    EXPECT_EQ(zk->get("/smt/dropped_tables/" + marker.incarnation), serializeRecord(registry));
    EXPECT_EQ(dropCompared(table, *zk, "r2", other, close), DropResult::NotOwner);
}

TEST_F(SharedMergeTreeKeeperTest, ReleaseFenceOnOverflow)
{
    BlockNumbers numbers;
    numbers.base = 2147483647;
    zk->create("/t/block_numbers/all", serializeRecord(numbers), zkutil::CreateMode::Persistent);
    EXPECT_EQ(allocate()->blockNumber(), 2147483647);
    EXPECT_THROW(allocate(), Exception);
    EXPECT_TRUE(zk->getChildren("/t/block_numbers/all").empty());
}

TEST_F(SharedMergeTreeKeeperTest, DiscoverWithoutChangingKeeper)
{
    auto discover = [&](const String & path)
    {
        return SharedMergeTreeKeeper::tryOpen(*zk, path, marker.root, record.replica);
    };
    EXPECT_EQ(discover("/free").state, OpenState::Missing);
    EXPECT_FALSE(zk->exists("/free"));
    zk->create("/free", "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(discover("/free").state, OpenState::Empty);
    zk->set("/free", "foreign");
    EXPECT_EQ(discover("/free").state, OpenState::Foreign);
    zk->set("/free", "");
    zk->create("/free/x", "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(discover("/free").state, OpenState::Foreign);
    EXPECT_TRUE(zk->exists("/free/x"));

    auto result = discover("/t");
    ASSERT_EQ(result.state, OpenState::Table);
    ASSERT_TRUE(result.table);
    EXPECT_EQ(result.table->getRegistry().bucket, registry.bucket);
    EXPECT_EQ(result.table->getMarker().incarnation, marker.incarnation);
    ASSERT_TRUE(result.member);
    EXPECT_EQ(result.member->table_uuid, owner.table_uuid);
    EXPECT_TRUE(result.member_open);
    EXPECT_EQ(result.observation, observe());
    EXPECT_TRUE(result.member_active);
    EXPECT_EQ(result.metadata, "metadata");
    EXPECT_EQ(result.columns, "columns");
    EXPECT_EQ(result.metadata_version, 0);
    EXPECT_FALSE(SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, "absent").member);
    zk->create("/free/recovering-" + marker.incarnation, "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(discover("/free").state, OpenState::Recovery);
    zk->create("/t/abandoning-" + marker.incarnation, "", zkutil::CreateMode::Persistent);
    result = discover("/t");
    EXPECT_EQ(result.state, OpenState::Damaged);
    EXPECT_FALSE(result.table);
    ASSERT_TRUE(result.error);
    EXPECT_THROW(std::rethrow_exception(result.error), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, DiscoveryNamesTheStoredRoot)
{
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/other");
    ASSERT_EQ(result.state, OpenState::Damaged);
    ASSERT_TRUE(result.error);
    try
    {
        std::rethrow_exception(result.error);
    }
    catch (const Exception & e)
    {
        EXPECT_TRUE(e.message().contains(marker.root));
        EXPECT_TRUE(e.message().contains("/other"));
    }
}

TEST_F(SharedMergeTreeKeeperTest, DiscoveryRefusesMalformedMarker)
{
    zk->create("/other", "", zkutil::CreateMode::Persistent);
    zk->create("/other/table-xyz", "", zkutil::CreateMode::Persistent);
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/other", marker.root);
    EXPECT_EQ(result.state, OpenState::Damaged);
    EXPECT_TRUE(result.error);
    EXPECT_TRUE(zk->exists("/other/table-xyz"));
}

TEST_F(SharedMergeTreeKeeperTest, DropAfterListingMarkers)
{
    keeper->first_path = table.markerPath();
    keeper->before_read = [&]
    {
        ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
    };
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    ASSERT_EQ(result.state, OpenState::Dropping);
    ASSERT_TRUE(result.table);
    EXPECT_FALSE(result.member);
    EXPECT_THROW(table.prepareJoin(*zk, owner, record, JoinMode::Create), Coordination::Exception);
}

TEST_F(SharedMergeTreeKeeperTest, CancelDiscoveryOnRetry)
{
    keeper->first_path = table.markerPath();
    keeper->before_read = [&]
    {
        ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
    };
    EXPECT_THROW(SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica, []
    {
        throw std::runtime_error("cancelled");
    }), std::runtime_error);
    EXPECT_EQ(SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root).state, OpenState::Dropping);
}

TEST_F(SharedMergeTreeKeeperTest, DropBetweenMemberAndEpoch)
{
    keeper->first_path = "/t/closed_epochs";
    keeper->before_read = [&]
    {
        ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
        table.finishDrop(*zk);
        createAnother("/t");
    };
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    ASSERT_EQ(result.state, OpenState::Table);
    ASSERT_TRUE(result.table);
    EXPECT_NE(result.table->getMarker().incarnation, marker.incarnation);
    EXPECT_FALSE(result.member);
}

TEST_F(SharedMergeTreeKeeperTest, DropBeforeReadingDroppingMarker)
{
    ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
    keeper->first_path = "/t/dropping-" + marker.incarnation;
    keeper->before_read = [&]
    {
        table.finishDrop(*zk);
        createAnother("/t");
    };
    table.finishDrop(*zk);
    EXPECT_FALSE(keeper->before_read);
    EXPECT_EQ(SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root).state, OpenState::Table);
}

TEST_F(SharedMergeTreeKeeperTest, ConcurrentLastReplicaLeavesFirst)
{
    keeper->first_path = "/t/closed_epochs";
    keeper->before_read = [&]
    {
        ASSERT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::Dropping);
        table.finishDrop(*zk);
    };
    EXPECT_EQ(dropCompared(table, *zk, record.replica, owner, closeEntry()), DropResult::NotOwner);
    EXPECT_FALSE(zk->exists("/t"));
}

TEST_F(SharedMergeTreeKeeperTest, DiscoverMemberState)
{
    auto active = table.activePath(owner.epoch);
    auto bytes = zk->get(active);
    zk->remove(active);
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    ASSERT_EQ(result.state, OpenState::Table);
    EXPECT_TRUE(result.member_open);
    EXPECT_EQ(result.observation, observe());
    EXPECT_FALSE(result.member_active);
    zk->create(active, bytes, zkutil::CreateMode::Ephemeral);
    closeForCleanup();
    result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    ASSERT_EQ(result.state, OpenState::Table);
    ASSERT_TRUE(result.member);
    EXPECT_FALSE(result.member_open);
    EXPECT_FALSE(result.observation);
    EXPECT_FALSE(result.member_active);
    zk->remove("/t/closed_epochs/" + owner.epoch);
    result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    EXPECT_EQ(result.state, OpenState::Damaged);
    EXPECT_FALSE(result.table);
    EXPECT_TRUE(result.error);
}

TEST_F(SharedMergeTreeKeeperTest, DiscoveryPreservesDamage)
{
    zk->remove("/t/closed_epochs/" + createEntry().epoch);
    zk->remove("/t/closed_epochs");
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, record.replica);
    ASSERT_EQ(result.state, OpenState::Damaged);
    EXPECT_FALSE(result.table);
    EXPECT_TRUE(result.error);
    EXPECT_FALSE(zk->exists("/t/closed_epochs"));
    EXPECT_TRUE(zk->exists(table.activePath(owner.epoch)));
}

TEST_F(SharedMergeTreeKeeperTest, DiscoveryPreservesInvalidEscapes)
{
    auto bytes = zk->get(table.markerPath()) + "x-data: trailing\\\n";
    zk->set(table.markerPath(), bytes);
    auto result = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root);
    ASSERT_EQ(result.state, OpenState::Damaged);
    EXPECT_FALSE(result.table);
    EXPECT_TRUE(result.error);
    EXPECT_EQ(zk->get(table.markerPath()), bytes);
}

TEST_F(SharedMergeTreeKeeperTest, DelayedCreateAfterAnotherTableWasDropped)
{
    auto stale = reserve();
    auto first = anotherTable("/reused", stale);
    auto delayed = first.prepareCreate(*zk, createEntry(), stale);
    auto reservation = reserve();
    auto second = anotherTable("/reused", reservation);
    second.createTable(*zk, createEntry(), reservation);
    ASSERT_FALSE(first.resolveCreate(*zk, stale));
    second.join(*zk, owner, record, JoinMode::Create);
    ASSERT_EQ(dropCompared(second, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    second.finishDrop(*zk);
    ASSERT_FALSE(zk->exists(first.tablePath()));
    EXPECT_THROW(zk->multi(delayed), zkutil::KeeperMultiException);
    EXPECT_FALSE(zk->exists(first.tablePath()));
    EXPECT_FALSE(zk->exists("/smt/tables/" + stale.incarnation()));
}

TEST_F(SharedMergeTreeKeeperTest, ResumeDropInBatches)
{
    auto insert = allocate();
    auto first = insertEntry(insert->blockNumber());
    ASSERT_EQ(std::get<Committed>(insert->send(first, pin(0))).sequence, 1);
    for (size_t i = 1; i < zkutil::MULTI_BATCH_SIZE + 2; ++i)
    {
        auto part = insertEntry(i, i).added.front().part;
        zk->create(table.partsPath() + "/" + part.name, serializeRecord(part), zkutil::CreateMode::Persistent);
    }
    auto leftover = allocate();
    ASSERT_TRUE(table.takeLease(*zk, joined));
    table.writeLastCleaning(*zk, joined, "r1", 1, "");
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);

    /// Cancel between two batches of records. A new process must need no
    /// memory from the one that started the drop.
    bool interrupted = false;
    EXPECT_THROW(table.finishDrop(*zk, [&]
    {
        if (zk->exists(table.partsPath()) && zk->getChildren(table.partsPath()).size() == 2)
        {
            interrupted = true;
            throw std::runtime_error("cancelled");
        }
    }), std::runtime_error);
    ASSERT_TRUE(interrupted);
    ASSERT_TRUE(zk->exists("/t/format"));
    auto pending = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root);
    ASSERT_EQ(pending.state, OpenState::Dropping);
    ASSERT_TRUE(pending.table);
    pending.table->finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
    EXPECT_FALSE(zk->exists(leftover->fencePath()));
    EXPECT_TRUE(zk->exists("/smt/dropped_tables/" + marker.incarnation));

    auto reservation = reserve();
    auto replacement = anotherTable("/t", reservation);
    replacement.createTable(*zk, createEntry(), reservation);
    table.finishDrop(*zk);
    EXPECT_TRUE(zk->exists(replacement.markerPath()));
    EXPECT_TRUE(zk->exists(replacement.logPath(0)));
}

TEST_F(SharedMergeTreeKeeperTest, DropRequiresOriginalIdentityAndKnownFormat)
{
    auto insert = allocate();
    ASSERT_EQ(std::get<Committed>(insert->send(insertEntry(0), pin(0))).sequence, 1);
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    auto dropped = "/smt/dropped_tables/" + marker.incarnation;
    auto wrong = registry;
    wrong.table_path = "/other";
    zk->set(dropped, serializeRecord(wrong));
    EXPECT_THROW(table.finishDrop(*zk), Exception);
    EXPECT_TRUE(zk->exists(table.logPath(1)));
    zk->set(dropped, serializeRecord(registry));
    zk->set("/t/format", serializeRecord(Format{}) + "feature: unknown\n");
    EXPECT_THROW(table.finishDrop(*zk), Exception);
    EXPECT_TRUE(zk->exists(table.logPath(1)));
    zk->set("/t/format", serializeRecord(Format{}));
    zk->set("/t/recovery", "format version: 1\ngeneration: 0\nstate: future\nposition: 0\n");
    EXPECT_THROW(table.finishDrop(*zk), Exception);
    EXPECT_TRUE(zk->exists(table.logPath(1)));
    zk->set("/t/recovery", serializeRecord(Recovery{}));

    bool replaced = false;
    table.finishDrop(*zk, [&]
    {
        if (replaced)
            return;
        auto path = "/t/dropping-" + marker.incarnation;
        zk->remove(path);
        zk->create(path, serializeRecord(marker), zkutil::CreateMode::Persistent);
        replaced = true;
    });
    EXPECT_TRUE(replaced);
    EXPECT_TRUE(zk->exists(table.logPath(1)));
    EXPECT_TRUE(zk->exists("/t/parts/all_0_0_0"));
}

TEST_F(SharedMergeTreeKeeperTest, DropPartitionRemovesPartsAndVoidsTokens)
{
    const auto parts = insertParts(2);
    auto late = allocate();
    auto view = readPartition();
    ASSERT_EQ(view.at("all").version, 0);
    auto drop = table.allocateDrop(client, joined, "all", view.at("all"));
    ASSERT_TRUE(drop);
    EXPECT_EQ(drop->blockNumber(), 3);
    EXPECT_EQ(zk->get(drop->fencePath()), "operation: 0\n");

    /// An insert that has a lower number can never be committed after this.
    table.removeEarlierFences(*drop, view.at("all"));
    const auto refused = late->send(insertEntry(late->blockNumber()), pin(0));
    ASSERT_TRUE(std::holds_alternative<Refused>(refused));
    EXPECT_EQ(std::get<Refused>(refused).reason, Refused::Reason::Fence);
    ASSERT_TRUE(zk->exists(drop->fencePath()));

    auto other = table.allocateDrop(client, joined, "all", view.at("all"));
    const auto entry = dropEntry(parts, {0, 2});
    const auto result = drop->send(entry, pin(0), {}, nullptr, &view);
    ASSERT_TRUE(std::holds_alternative<Committed>(result));
    EXPECT_EQ(zk->get(table.logPath(std::get<Committed>(result).sequence)), serializeRecord(entry));
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
    EXPECT_FALSE(zk->exists(drop->fencePath()));
    const auto after = readPartition().at("all");
    EXPECT_EQ(after.version, 1);
    ASSERT_EQ(after.numbers.void_ranges.size(), 1);
    EXPECT_EQ(after.numbers.void_ranges.front().first, 0);
    EXPECT_EQ(after.numbers.void_ranges.front().last, 2);
    for (const auto & token : readTokens({"all_0", "all_1"}).tokens)
        EXPECT_EQ(token.state, TokenState::Void) << token.hash;

    /// The second drop has read the partition before the first one was committed.
    const auto outdated = other->send(dropEntry({}, {0, 3}, 2), pin(0), {}, nullptr, &view);
    ASSERT_TRUE(std::holds_alternative<Refused>(outdated));
    EXPECT_EQ(std::get<Refused>(outdated).reason, Refused::Reason::Partition);
    EXPECT_EQ(readPartition().at("all").version, 1);
}

TEST_F(SharedMergeTreeKeeperTest, DropPartitionTakesItsPatchesAway)
{
    auto parts = insertParts(2);
    auto update = allocateUpdate({"all"});
    const Strings patches{patchPartition("all")};
    table.allocatePatches(*update, patches);
    const auto change = updateEntry(*update, patches);
    ASSERT_TRUE(std::holds_alternative<Committed>(update->send(change, pin(0), readPartition(), 0)));

    const auto view = readPartition();
    auto drop = table.allocateDrop(client, joined, "all", view.at("all"));
    ASSERT_TRUE(drop);
    const auto last_block = drop->blockNumber() - 1;
    table.removeEarlierFences(*drop, view.at("all"));
    auto & patch = parts.emplace_back(change.added.front().part);

    /// An update that is newer than the drop.
    const auto name = patch.name;
    patch.name = fmt::format("{}_0_0_0_{}", patches.front(), drop->blockNumber());
    EXPECT_THROW(std::ignore = drop->send(dropEntry(parts, {0, last_block}), pin(0), {}, nullptr, &view), Exception);
    patch.name = name;
    EXPECT_TRUE(std::holds_alternative<Committed>(drop->send(dropEntry(parts, {0, last_block}), pin(0), {}, nullptr, &view)));
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
}

TEST_F(SharedMergeTreeKeeperTest, DropPartitionWithNothingBelowIt)
{
    EXPECT_TRUE(readPartition().empty());
    EXPECT_TRUE(table.readAllPartitions(*zk, joined).empty());
    allocate();
    const auto path = table.blockNumbersPath("all");
    /// As after a recovery: the first number of the nodes is lower than the blocks of the parts.
    zk->set(path, serializeRecord(BlockNumbers{10, {}, {}}));
    auto view = table.readAllPartitions(*zk, joined);
    ASSERT_EQ(view.size(), 1);
    EXPECT_EQ(table.allocateDrop(client, joined, "all", view.at("all"))->blockNumber(), 11);

    zk->create(table.blockNumbersPath("p"), serializeRecord(BlockNumbers{}), zkutil::CreateMode::Persistent);
    view = table.readAllPartitions(*zk, joined);
    ASSERT_EQ(view.size(), 2);
    EXPECT_FALSE(table.allocateDrop(client, joined, "p", view.at("p")));
    EXPECT_TRUE(zk->getChildren(table.blockNumbersPath("p")).empty());

    closeForCleanup();
    EXPECT_THROW(readPartition(), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, DropPartitionKeepsFencesThatAddNoPart)
{
    allocate();
    const auto parent = table.blockNumbersPath("all") + "/block-";
    auto create = [&](CommittingBlock::Op op)
    {
        return zk->create(parent, serializeCommittingBlockOpToString(op), zkutil::CreateMode::EphemeralSequential);
    };
    const auto view = readPartition().at("all");
    const auto mutation = create(CommittingBlock::Op::Mutation);
    const auto update = create(CommittingBlock::Op::Update);
    auto earlier = table.allocateDrop(client, joined, "all", view);
    const auto insert = create(CommittingBlock::Op::NewPart);
    auto drop = table.allocateDrop(client, joined, "all", view);
    const auto later = create(CommittingBlock::Op::NewPart);
    table.removeEarlierFences(*drop, view);
    EXPECT_TRUE(zk->exists(mutation));
    EXPECT_FALSE(zk->exists(update));
    EXPECT_TRUE(zk->exists(earlier->fencePath()));
    EXPECT_FALSE(zk->exists(insert));
    EXPECT_TRUE(zk->exists(later));

    /// Nobody knows whether this one adds a part.
    const auto damaged = zk->create(parent, "operation: 1", zkutil::CreateMode::EphemeralSequential);
    auto last = table.allocateDrop(client, joined, "all", view);
    EXPECT_THROW(table.removeEarlierFences(*last, view), Exception);
    EXPECT_TRUE(zk->exists(damaged));
}

TEST_F(SharedMergeTreeKeeperTest, DropPartitionChecksItsEntry)
{
    const auto parts = insertParts(2);
    auto view = readPartition();
    auto drop = table.allocateDrop(client, joined, "all", view.at("all"));
    insertParts(1);
    auto above = insertEntry(3).added.front().part;
    for (const auto & entry : {dropEntry(parts, {0, 2}), dropEntry({}, {0, 0}), dropEntry({}, {1, 1}), dropEntry({above}, {0, 3})})
        EXPECT_THROW(drop->send(entry, pin(0), {}, nullptr, &view), Exception);

    /// A merge has replaced one of the parts since they were listed.
    zk->remove(table.partsPath() + "/" + parts[1].name);
    const auto refused = drop->send(dropEntry(parts, {0, 1}), pin(0), {}, nullptr, &view);
    ASSERT_TRUE(std::holds_alternative<Refused>(refused));
    EXPECT_EQ(std::get<Refused>(refused).reason, Refused::Reason::MissingInput);
    EXPECT_TRUE(zk->exists(table.partsPath() + "/" + parts[0].name));
    EXPECT_TRUE(readPartition().at("all").numbers.void_ranges.empty());
}

TEST_F(SharedMergeTreeKeeperTest, DropPartsJoinsVoidRanges)
{
    const auto parts = insertParts(5);
    const auto path = table.blockNumbersPath("all");
    zk->set(path, zk->get(path) + "x-future: 1\n");
    UInt64 number = 0;
    for (const size_t block : {3, 0, 4, 1})
    {
        auto view = readPartition();
        const AttemptID fence{owner.epoch, 'f', ++number};
        auto attempt = table.createAttempt(client, joined, fence, "drop");
        ASSERT_EQ(attempt->fencePath(), "/t/attempts/" + fence.toString());
        const auto range = BlockRange{static_cast<Int64>(block), static_cast<Int64>(block)};
        ASSERT_TRUE(std::holds_alternative<Committed>(attempt->send(dropEntry({parts[block]}, range, number), pin(0), {}, nullptr, &view)));
        EXPECT_FALSE(zk->exists(attempt->fencePath()));
    }
    EXPECT_EQ(zk->get(path), "format version: 1\nbase: 0\nvoid: 0\t1\nvoid: 3\t4\nx-future: 1\n");
    const auto tokens = readTokens({"all_0", "all_1", "all_2", "all_3", "all_4"}).tokens;
    for (size_t i = 0; i < tokens.size(); ++i)
        EXPECT_EQ(tokens[i].state, i == 2 ? TokenState::Duplicate : TokenState::Void) << i;
}

TEST_F(SharedMergeTreeKeeperTest, DropRefusesMalformedPartitionAndFenceNames)
{
    auto insert = allocate();
    const auto jobs = table.jobsPath("all");
    const auto invalid_partition = "/t/jobs/p.q";
    zk->create(invalid_partition, "", zkutil::CreateMode::Persistent);
    zk->create(jobs + "/bad", serializeRecord(Job{"merge", AttemptID{owner.epoch, 'm', 0}.toString(), "all_0_1_1",
        {"all_0_0_0", "all_1_1_0"}, 1, {}}), zkutil::CreateMode::Ephemeral);
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    auto refused = [&](const String & path)
    {
        try
        {
            table.finishDrop(*zk);
            FAIL() << "Dropped an unrecognized node";
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains(path));
        }
        EXPECT_TRUE(zk->exists(path));
        EXPECT_TRUE(zk->exists("/t/dropping-" + marker.incarnation));
    };
    zk->create("/t/foreign", "", zkutil::CreateMode::Persistent);
    refused("/t/foreign");
    zk->remove("/t/foreign");
    refused(invalid_partition);
    zk->remove(invalid_partition);
    refused(jobs + "/bad");
    zk->remove(jobs + "/bad");
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
}

TEST_F(SharedMergeTreeKeeperTest, DropGoesOnAfterDamagedRecords)
{
    auto part = insertEntry(0).added.front().part;
    const auto uid = AttemptID{owner.epoch, 'c', 1}.toString();
    Strings unknown{table.partsPath() + "/" + part.name, "/t/detached/" + uid, "/t/retired/" + uid, table.logPath(1)};
    for (const auto & path : unknown)
        zk->create(path, "format version: 2\n", zkutil::CreateMode::Persistent);
    /// These cannot hold a reference, so nobody looks at them.
    zk->create("/t/deduplication_hashes/all_1", "format version: 2\n", zkutil::CreateMode::Persistent);
    zk->create("/t/closed_epochs/" + String(32, '7'), "x", zkutil::CreateMode::Persistent);
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);

    /// A newer server can know more about each of these, so each one stops the drop. Everything else can be gone by then.
    while (!unknown.empty())
    {
        String message;
        try
        {
            table.finishDrop(*zk);
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::UNKNOWN_FORMAT_VERSION);
            message = e.message();
        }
        const auto found = std::ranges::find_if(unknown, [&](const auto & path) { return message.contains(path); });
        ASSERT_NE(found, unknown.end()) << message;
        for (const auto & path : unknown)
            EXPECT_TRUE(zk->exists(path)) << path;
        EXPECT_TRUE(zk->exists("/t/dropping-" + marker.incarnation));

        /// Damage does not stop it.
        zk->set(*found, "format version: 1\nuid: x");
        unknown.erase(found);
    }
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
}

TEST_F(SharedMergeTreeKeeperTest, NobodyUsesTableWithDamagedRecovery)
{
    for (const auto & [data, code] : {std::pair("", ErrorCodes::CORRUPTED_DATA), std::pair("format version: 1\ngeneration", ErrorCodes::CORRUPTED_DATA),
             std::pair("format version: 1\ngeneration: 0\nstate: future\nposition: 0\n", ErrorCodes::UNKNOWN_FORMAT_VERSION)})
    {
        zk->set("/t/recovery", data);
        const auto opened = SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root);
        ASSERT_EQ(opened.state, OpenState::Damaged) << data;
        try
        {
            std::rethrow_exception(opened.error);
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), code) << data;
        }
    }
}

TEST_F(SharedMergeTreeKeeperTest, DropDoesNotParseAnotherTablesRecords)
{
    auto insert = allocate();
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    keeper->first_path = insert->fencePath();
    keeper->before_read = [&]
    {
        table.finishDrop(*zk);
        zk->createAncestors(insert->fencePath());
        zk->create(insert->fencePath(), "foreign", zkutil::CreateMode::Persistent);
    };
    EXPECT_NO_THROW(table.finishDrop(*zk));
    EXPECT_FALSE(keeper->before_read);
    EXPECT_EQ(zk->get(insert->fencePath()), "foreign");
}

TEST_F(SharedMergeTreeKeeperTest, DropDoesNotValidateAnotherTablesChildren)
{
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    const auto path = table.partsPath() + "/foreign";
    keeper->first_path = table.partsPath();
    keeper->before_read = [&]
    {
        table.finishDrop(*zk);
        zk->createAncestors(path);
        zk->create(path, "", zkutil::CreateMode::Persistent);
    };
    EXPECT_NO_THROW(table.finishDrop(*zk));
    EXPECT_FALSE(keeper->before_read);
    EXPECT_TRUE(zk->exists(path));
}

TEST_F(SharedMergeTreeKeeperTest, DropChecksMarkerIdentityBeforeTopLevelNames)
{
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    auto dropping = "/t/dropping-" + marker.incarnation;
    keeper->first_path = table.tablePath();
    keeper->before_read = [&]
    {
        zk->remove(dropping);
        zk->create(dropping, "", zkutil::CreateMode::Persistent);
        zk->create("/t/foreign", "", zkutil::CreateMode::Persistent);
    };
    EXPECT_NO_THROW(table.finishDrop(*zk));
    EXPECT_FALSE(keeper->before_read);
    EXPECT_TRUE(zk->exists("/t/foreign"));
    EXPECT_TRUE(zk->exists(table.logPath(0)));
}

TEST_F(SharedMergeTreeKeeperTest, DropRereadsAfterFenceExpiry)
{
    auto first = allocate();
    auto second = allocate();
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    keeper->first_path = "/t/block_numbers/all/" + zk->getChildren("/t/block_numbers/all").front();
    bool expired = false;
    keeper->before_read = [&]
    {
        keeper->before_write = [&]
        {
            zk->remove(second->fencePath());
            expired = true;
        };
    };
    table.finishDrop(*zk);
    EXPECT_TRUE(expired);
    EXPECT_FALSE(zk->exists(first->fencePath()));
    EXPECT_FALSE(zk->exists("/t"));
}

TEST_F(SharedMergeTreeKeeperTest, DropChecksFormatAndRecordVersions)
{
    auto insert = allocate();
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    for (const auto & path : Strings{"/t/format", insert->fencePath()})
    {
        keeper->first_path = insert->fencePath();
        keeper->before_read = [&]
        {
            keeper->before_write = [&]
            {
                zk->set(path, zk->get(path));
            };
        };
        try
        {
            table.finishDrop(*zk);
            FAIL() << "Removed a changed node at " << path;
        }
        catch (const zkutil::KeeperMultiException & e)
        {
            EXPECT_EQ(e.code, Coordination::Error::ZBADVERSION);
            EXPECT_EQ(e.getPathForFirstFailedOp(), path);
        }
        EXPECT_TRUE(zk->exists(insert->fencePath()));
        EXPECT_TRUE(zk->exists("/t/dropping-" + marker.incarnation));
    }
}

TEST_F(SharedMergeTreeKeeperTest, ConcurrentDropCanFinishFirst)
{
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    bool completed = false;
    table.finishDrop(*zk, [&]
    {
        if (!completed)
        {
            table.finishDrop(*zk);
            completed = true;
        }
    });
    EXPECT_TRUE(completed);
    EXPECT_FALSE(zk->exists("/t"));
}

TEST_F(SharedMergeTreeKeeperTest, DetachedRecordsMustBeClones)
{
    auto part = insertEntry(0).added.front().part;
    const auto path = "/t/detached/" + part.uid;
    zk->create(path, serializeRecord(part), zkutil::CreateMode::Persistent);
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    EXPECT_THROW(table.finishDrop(*zk), Exception);
    EXPECT_EQ(zk->get(path), serializeRecord(part));
}

TEST_F(SharedMergeTreeKeeperTest, DropReleasesReferences)
{
    const auto source = insertEntry(0).added.front().part;
    auto part = source;
    part.deps.push_back({source.uid, marker.incarnation, source.own_blobs, source.own_bytes});
    part.uid = AttemptID{owner.epoch, 'c', 1}.toString();
    part.own_blobs = 0;
    part.own_bytes = 0;
    zk->create(table.partsPath() + "/" + part.name, serializeRecord(part), zkutil::CreateMode::Persistent);
    /// The entry of the log names the same part.
    auto change = entry("attach", 'c', 1);
    change.added.emplace_back().part = part;
    ASSERT_NO_THROW(serializeRecord(change));
    zk->create(table.logPath(1), serializeRecord(change), zkutil::CreateMode::Persistent);

    const Reference own{marker.incarnation, "/t", source.own_blobs, source.own_bytes, {}};
    auto foreign = own;
    foreign.incarnation = String(32, 'e');
    const auto frozen = AttemptID{String(32, 'e'), 'c', 1}.toString();
    zk->create(table.referencesPath(source.uid), "", zkutil::CreateMode::Persistent);
    zk->create(table.referencePath(source.uid, part.uid), serializeRecord(own), zkutil::CreateMode::Persistent);
    zk->create(table.referencePath(source.uid, frozen), serializeRecord(foreign), zkutil::CreateMode::Persistent);

    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
    EXPECT_EQ(zk->getChildren(table.referencesPath(source.uid)), Strings{frozen});
}

TEST_F(SharedMergeTreeKeeperTest, DropLeavesUnreadableReferences)
{
    const auto source = insertEntry(0).added.front().part;
    auto part = source;
    part.own_blobs = 0;
    part.own_bytes = 0;
    part.deps.push_back({source.uid, marker.incarnation, source.own_blobs, source.own_bytes});
    zk->create(table.referencesPath(source.uid), "", zkutil::CreateMode::Persistent);
    Strings referrers;
    for (UInt64 i = 0; i < 2; ++i)
    {
        part.uid = AttemptID{owner.epoch, 'c', i + 1}.toString();
        part.name = fmt::format("all_{}_{}_0", i, i);
        zk->create(table.partsPath() + "/" + part.name, serializeRecord(part), zkutil::CreateMode::Persistent);
        Reference reference{i ? String(32, 'e') : marker.incarnation, "/t", source.own_blobs, source.own_bytes, {}};
        const auto data = serializeRecord(reference);
        zk->create(table.referencePath(source.uid, part.uid), i ? data : data.substr(0, data.size() / 2), zkutil::CreateMode::Persistent);
        referrers.push_back(part.uid);
    }

    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
    auto left = zk->getChildren(table.referencesPath(source.uid));
    std::ranges::sort(left);
    std::ranges::sort(referrers);
    EXPECT_EQ(left, referrers);
}

TEST_F(SharedMergeTreeKeeperTest, Mutation)
{
    for (const auto * partition : {"all", "other", "patch-0-all"})
        createPartition(partition);
    /// Another base, as after a recovery, and an unknown field, as of a later version.
    zk->set(table.blockNumbersPath("other"), serializeRecord(BlockNumbers{100, {}, {}}));
    SharedMergeTreeKeeper fresh(marker, registry, /*has_recovery_=*/ false);
    auto insert = allocate();
    ASSERT_EQ(insert->blockNumber(), 1);

    auto view = fresh.readMutations(*zk);
    std::ranges::sort(view.partitions);
    ASSERT_EQ(view.partitions, (Strings{"all", "other"}));
    auto mutation = fresh.allocateMutation(client, joined, view, view.partitions, AttemptID{owner.epoch, 'f', 1});
    ASSERT_TRUE(mutation);
    EXPECT_EQ(mutation->mutationID(), "0000000000");
    EXPECT_EQ(mutation->blockNumbers(), (Mutation::BlockNumbers{{"all", 2}, {"other", 101}}));
    const auto path = table.blockNumbersPath("other") + "/block-0000000001";
    EXPECT_EQ(zk->get(path), serializeCommittingBlockOpToString(CommittingBlock::Op::Mutation));

    const auto change = mutationEntry(*mutation);
    EXPECT_THROW(mutation->send(entry("mutation", 'f', 1), pin(0), 0), Exception);
    EXPECT_EQ(std::get<Committed>(mutation->send(change, pin(0), 0)).sequence, 1);
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(change));
    EXPECT_EQ(zk->get(table.mutationsPath() + "/0000000000"), "text 0000000000");
    EXPECT_EQ(parseRecord<SharedMergeTree::Mutations>(zk->get(table.mutationsPath())).next, 1);
    EXPECT_TRUE(zk->getChildren("/t/attempts").empty());
    /// Only its own numbers are gone.
    EXPECT_EQ(countBlocks("all"), 1);
    EXPECT_EQ(countBlocks("other"), 0);
    EXPECT_EQ(allocateMutation(table.readMutations(*zk))->mutationID(), "0000000001");
}

TEST_F(SharedMergeTreeKeeperTest, MutationsKeepTheVersionOfTheLastAlter)
{
    createPartition("all");
    zk->set(table.mutationsPath(), "format version: 1\nnext: 0\naltered: 3\n");
    auto mutation = allocateMutation(table.readMutations(*zk));
    ASSERT_TRUE(std::holds_alternative<Committed>(mutation->send(mutationEntry(*mutation), pin(0), 0)));
    const String expected = "format version: 1\nnext: 1\naltered: 3\n";
    EXPECT_EQ(zk->get(table.mutationsPath()), expected);

    /// As `KILL MUTATION` does it.
    auto kill = entry("forget mutation", 'f', 2);
    kill.forget_mutations.push_back("0000000000");
    auto attempt = table.createAttempt(client, joined, AttemptID::parse(kill.id), kill.type);
    ASSERT_TRUE(std::holds_alternative<Committed>(
        attempt->send(kill, pin(0), {zkutil::makeRemoveRequest(table.mutationsPath() + "/0000000000", -1)})));
    EXPECT_TRUE(zk->getChildren(table.mutationsPath()).empty());
    EXPECT_EQ(zk->get(table.mutationsPath()), expected);
}

TEST_F(SharedMergeTreeKeeperTest, MutationsKeepTheirOrder)
{
    createPartition("all");
    const auto view = table.readMutations(*zk);
    auto slow = allocateMutation(view, 1);
    auto fast = allocateMutation(view, 2);
    ASSERT_TRUE(slow && fast);
    EXPECT_LT(slow->blockNumbers().at("all"), fast->blockNumbers().at("all"));
    ASSERT_TRUE(std::holds_alternative<Committed>(fast->send(mutationEntry(*fast, 2), pin(0), 0)));

    /// Its number is below the one of a committed mutation, so a part that has passed that one would never get it.
    auto result = slow->send(mutationEntry(*slow, 1), pin(0), 0);
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Mutations);
    EXPECT_EQ(countBlocks("all"), 1);
    slow.reset();
    EXPECT_EQ(countBlocks("all"), 0);

    EXPECT_FALSE(allocateMutation(view, 3));
    EXPECT_EQ(countBlocks("all"), 0);
    EXPECT_EQ(zk->getChildren(table.mutationsPath()).size(), 1);
}

TEST_F(SharedMergeTreeKeeperTest, MutationSeesEveryPartition)
{
    createPartition("all");
    const auto view = table.readMutations(*zk);
    /// Rows of this insert are older than the mutation, which did not see their partition.
    createPartition("other");
    EXPECT_FALSE(allocateMutation(view));
    EXPECT_EQ(countBlocks("all"), 0);
    EXPECT_TRUE(zk->getChildren("/t/attempts").empty());
    EXPECT_EQ(allocateMutation(table.readMutations(*zk))->blockNumbers().size(), 2);
}

TEST_F(SharedMergeTreeKeeperTest, MutationChecksMetadata)
{
    createPartition("all");
    auto mutation = allocateMutation(table.readMutations(*zk));
    zk->set(table.metadataPath(), "new metadata");
    auto result = mutation->send(mutationEntry(*mutation), pin(0), 0);
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Metadata);
    EXPECT_TRUE(zk->getChildren(table.mutationsPath()).empty());
}

TEST_F(SharedMergeTreeKeeperTest, MutationReleasesItsBlockNumbers)
{
    createPartition("all");
    createPartition("other");

    /// The commit was refused, but the reply was lost. `resolve` proves that it has not happened, and releases only the attempt.
    auto mutation = allocateMutation(table.readMutations(*zk));
    keeper->fail_after_multi = true;
    keeper->expected_result = Coordination::Error::ZBADVERSION;
    ASSERT_TRUE(std::holds_alternative<Unknown>(mutation->send(mutationEntry(*mutation), pin(0), 1)));
    EXPECT_FALSE(mutation->resolve(*zk));
    EXPECT_EQ(countBlocks("all"), 1);
    mutation.reset();
    EXPECT_EQ(countBlocks("all"), 0);
    EXPECT_EQ(countBlocks("other"), 0);

    /// It has happened, and the reply was lost.
    keeper->expected_result = Coordination::Error::ZOK;
    mutation = allocateMutation(table.readMutations(*zk), 2);
    keeper->fail_after_multi = true;
    ASSERT_TRUE(std::holds_alternative<Unknown>(mutation->send(mutationEntry(*mutation, 2), pin(0), 0)));
    EXPECT_EQ(mutation->resolve(*zk), 1);
    mutation.reset();

    /// The names of the numbers are lost. Nobody else could release them, so the session has to end.
    const auto view = table.readMutations(*zk);
    keeper->fail_after_multi = true;
    EXPECT_THROW(allocateMutation(view, 3), std::bad_alloc);
    EXPECT_TRUE(keeper->protected_allocation);
    EXPECT_TRUE(zk->expired());
}

TEST_F(SharedMergeTreeKeeperTest, DropTableWithMutations)
{
    createPartition("all");
    auto mutation = allocateMutation(table.readMutations(*zk));
    ASSERT_TRUE(std::holds_alternative<Committed>(mutation->send(mutationEntry(*mutation), pin(0), 0)));
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);

    zk->create(table.mutationsPath() + "/foreign", "", zkutil::CreateMode::Persistent);
    EXPECT_THROW(table.finishDrop(*zk), Exception);
    zk->remove(table.mutationsPath() + "/foreign");
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
}

TEST_F(SharedMergeTreeKeeperTest, Update)
{
    for (const auto * partition : {"all", "other", "untouched"})
        createPartition(partition);
    /// Another base, as after a recovery, and ranges that have to stay.
    const auto numbers = serializeRecord(BlockNumbers{100, {{100, 105}}, {}});
    zk->set(table.blockNumbersPath("other"), numbers);
    SharedMergeTreeKeeper fresh(marker, registry, /*has_recovery_=*/ false);

    auto update = fresh.allocateUpdate(client, joined, {"all", "other", "untouched"}, AttemptID{owner.epoch, 'f', 1});
    EXPECT_EQ(update->blockNumbers(), (Update::BlockNumbers{{"all", 1}, {"other", 101}, {"untouched", 1}}));
    EXPECT_EQ(zk->get(table.blockNumbersPath("all") + "/block-0000000001"), serializeCommittingBlockOpToString(CommittingBlock::Op::Update));

    /// Two parts for one partition, and none for the last one, where no row matched.
    const auto patch = patchPartition("all");
    const auto other_patch = patchPartition("other");
    const Strings patches{patch, other_patch, patch};
    fresh.allocatePatches(*update, patches);
    EXPECT_EQ(update->patchBlockNumbers(), (VectorWithMemoryTracking<Int64>{0, 0, 1}));
    EXPECT_TRUE(zk->exists(table.jobsPath(patch)));

    const auto view = fresh.readPartitions(*zk, joined, {"all", "other", "untouched"});
    const auto change = updateEntry(*update, patches);
    EXPECT_EQ(std::get<Committed>(update->send(change, pin(0), view, 0)).sequence, 1);
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(change));
    for (const auto & added : change.added)
        EXPECT_EQ(zk->get(table.partsPath() + "/" + added.part.name), serializeRecord(added.part));
    EXPECT_TRUE(zk->getChildren("/t/attempts").empty());
    for (const auto & partition : Strings{"all", "other", "untouched", patch, other_patch})
        EXPECT_EQ(countBlocks(partition), 0) << partition;

    /// Whoever has read the partitions before the update notices it.
    const auto after = fresh.readPartitions(*zk, joined, {"all", "other", "untouched"});
    EXPECT_EQ(after.at("all").version, view.at("all").version + 1);
    EXPECT_EQ(after.at("other").version, view.at("other").version + 1);
    EXPECT_EQ(after.at("untouched").version, view.at("untouched").version);
    EXPECT_EQ(zk->get(table.blockNumbersPath("other")), numbers);
}

TEST_F(SharedMergeTreeKeeperTest, UpdateChecksItsEntry)
{
    createPartition("all");
    createPartition("other");
    auto update = allocateUpdate({"all", "other"});
    table.allocatePatches(*update, {patchPartition("all"), patchPartition("other")});
    const auto view = table.readPartitions(*zk, joined, {"all", "other"});
    const auto right = updateEntry(*update, {patchPartition("all"), patchPartition("other")});

    auto expect_refused = [&](const LogEntry & wrong)
    {
        EXPECT_THROW(update->send(wrong, pin(0), view, 0), Exception);
    };
    auto wrong = right;
    wrong.added.pop_back();
    expect_refused(wrong);
    wrong = right;
    std::swap(wrong.added[0], wrong.added[1]);
    expect_refused(wrong);
    wrong = right;
    wrong.added[0].part.name = patchPartition("all") + "_0_0_0_2";
    expect_refused(wrong);
    wrong = right;
    wrong.added[0].part.name = patchPartition("all") + "_1_1_0_1";
    expect_refused(wrong);
    wrong = right;
    wrong.added[0].part.name = patchPartition("foreign") + "_0_0_0_1";
    expect_refused(wrong);
    wrong = right;
    wrong.added[1].part.metadata_version = 1;
    expect_refused(wrong);
    wrong = right;
    wrong.id = AttemptID{owner.epoch, 'f', 2}.toString();
    expect_refused(wrong);

    /// Nothing was sent, so the right one can still be committed.
    EXPECT_EQ(zk->getChildren("/t/log").size(), 1);
    EXPECT_TRUE(std::holds_alternative<Committed>(update->send(right, pin(0), view, 0)));

    /// Only an update has such an entry.
    auto attempt = table.createAttempt(client, joined, AttemptID{owner.epoch, 'f', 3}, "update");
    auto other = right;
    other.id = AttemptID{owner.epoch, 'f', 3}.toString();
    EXPECT_THROW(attempt->send(other, pin(0)), Exception);
}

TEST_F(SharedMergeTreeKeeperTest, UpdateIsSentAgainAfterARefusal)
{
    createPartition("all");
    auto update = allocateUpdate({"all"});
    table.allocatePatches(*update, {patchPartition("all")});
    const auto change = updateEntry(*update, {patchPartition("all")});

    /// `DROP PART` or another update has changed the partition since it was read.
    const auto old_view = readPartition();
    voidBlocks({{0, 0}});
    auto result = update->send(change, pin(0), old_view, 0);
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Partition);
    EXPECT_EQ(countBlocks("all"), 1);
    EXPECT_EQ(countBlocks(patchPartition("all")), 1);

    /// An `ALTER` commits after the last look at the version. The multi has to notice it.
    zk->set(table.metadataPath(), "new metadata");
    const auto view = readPartition();
    result = update->send(change, pin(0), view, 0);
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Metadata);
    EXPECT_EQ(zk->getChildren(table.logPath()).size(), 1);

    EXPECT_EQ(std::get<Committed>(update->send(change, pin(0), view, 1)).sequence, 1);
    EXPECT_EQ(parseRecord<BlockNumbers>(zk->get(table.blockNumbersPath("all"))).void_ranges.size(), 1);
    EXPECT_EQ(countBlocks("all"), 0);
}

TEST_F(SharedMergeTreeKeeperTest, UpdateBeginsAgainAfterADrop)
{
    insertParts(1);
    auto update = allocateUpdate({"all"});
    table.allocatePatches(*update, {patchPartition("all")});

    const auto view = readPartition().at("all");
    auto drop = table.allocateDrop(client, joined, "all", view);
    ASSERT_TRUE(drop);
    table.removeEarlierFences(*drop, view);

    /// Before the commit of the drop and after it. It must not be sent again with a new view of the partition.
    const auto change = updateEntry(*update, {patchPartition("all")});
    auto result = update->send(change, pin(1), readPartition(), 0);
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Fence);
    voidBlocks({{0, 1}});
    result = update->send(change, pin(1), {{"all", view}}, 0);
    EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Fence);
    update.reset();
    EXPECT_EQ(countBlocks(patchPartition("all")), 0);
    EXPECT_TRUE(zk->getChildren("/t/attempts").empty());
}

TEST_F(SharedMergeTreeKeeperTest, UpdateReleasesItsBlockNumbers)
{
    createPartition("all");
    const auto patch = patchPartition("all");

    /// The commit was refused, but the reply was lost.
    auto update = allocateUpdate({"all"});
    table.allocatePatches(*update, {patch, patch});
    auto view = readPartition();
    keeper->fail_after_multi = true;
    keeper->expected_result = Coordination::Error::ZBADVERSION;
    ASSERT_TRUE(std::holds_alternative<Unknown>(update->send(updateEntry(*update, {patch, patch}), pin(0), view, 1)));
    EXPECT_FALSE(update->resolve(*zk));
    EXPECT_EQ(countBlocks("all"), 1);
    EXPECT_EQ(countBlocks(patch), 2);
    update.reset();
    EXPECT_EQ(countBlocks("all"), 0);
    EXPECT_EQ(countBlocks(patch), 0);

    /// It has happened, and the reply was lost.
    keeper->expected_result = Coordination::Error::ZOK;
    update = allocateUpdate({"all"}, 2);
    table.allocatePatches(*update, {patch});
    view = readPartition();
    const auto change = updateEntry(*update, {patch}, 2);
    keeper->fail_after_multi = true;
    ASSERT_TRUE(std::holds_alternative<Unknown>(update->send(change, pin(0), view, 0)));
    EXPECT_EQ(update->resolve(*zk), 1);
    update.reset();
    EXPECT_EQ(countBlocks(patch), 0);

    /// An update without a matching row commits nothing.
    allocateUpdate({"all"}, 3).reset();
    EXPECT_EQ(countBlocks("all"), 0);

    /// The names of the numbers are lost. An open update holds up mutations for ever, so the session has to end.
    update = allocateUpdate({"all"}, 4);
    keeper->fail_after_multi = true;
    EXPECT_THROW(table.allocatePatches(*update, {patch}), std::bad_alloc);
    EXPECT_TRUE(zk->expired());
}

TEST_F(SharedMergeTreeKeeperTest, UpdateHasLimits)
{
    createPartition("all");
    auto update = allocateUpdate({"all"});
    try
    {
        table.allocatePatches(*update, Strings(max_parts_of_update + 1, patchPartition("all")));
        FAIL();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::LIMIT_EXCEEDED);
    }
    const Strings patches(max_parts_of_update, patchPartition("all"));
    table.allocatePatches(*update, patches);
    const auto view = readPartition();
    const auto change = updateEntry(*update, patches);

    /// Below the limit for the number of parts, but not the one for the size.
    auto large = change;
    large.replica = String(max_bytes_of_update, 'r');
    try
    {
        std::ignore = update->send(large, pin(0), view, 0);
        FAIL();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::LIMIT_EXCEEDED);
    }
    EXPECT_EQ(zk->getChildren(table.logPath()).size(), 1);
    EXPECT_TRUE(std::holds_alternative<Committed>(update->send(change, pin(0), view, 0)));
    EXPECT_EQ(zk->getChildren(table.partsPath()).size(), max_parts_of_update);
    EXPECT_EQ(countBlocks(patchPartition("all")), 0);
}

TEST_F(SharedMergeTreeKeeperTest, DropTableWithUpdates)
{
    createPartition("all");
    auto update = allocateUpdate({"all"});
    table.allocatePatches(*update, {patchPartition("all")});
    ASSERT_TRUE(std::holds_alternative<Committed>(update->send(updateEntry(*update, {patchPartition("all")}), pin(0), readPartition(), 0)));
    /// The parents of the locks of `update_parallel_mode`.
    zk->create("/t/lightweight_updates", "", zkutil::CreateMode::Persistent);
    zk->create("/t/lightweight_updates/in_progress", "", zkutil::CreateMode::Persistent);
    zk->create("/t/lightweight_updates/lock", "", zkutil::CreateMode::Ephemeral);
    zk->create("/t/lightweight_updates/in_progress/update-", "", zkutil::CreateMode::EphemeralSequential);
    ASSERT_EQ(dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);

    for (const auto * foreign : {"/t/lightweight_updates/foreign", "/t/lightweight_updates/in_progress/foreign"})
    {
        zk->create(foreign, "", zkutil::CreateMode::Persistent);
        EXPECT_THROW(table.finishDrop(*zk), Exception);
        zk->remove(foreign);
    }
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
}

/// The table was created with recovery on. At this level nobody checks the state before a join.
class SharedMergeTreeRecoverableKeeperTest : public SharedMergeTreeKeeperTest
{
protected:
    SharedMergeTreeRecoverableKeeperTest() : SharedMergeTreeKeeperTest(/*has_recovery=*/ true) { }

    auto open() const { return SharedMergeTreeKeeper::tryOpen(*zk, "/t", marker.root, "r1"); }

    Recovery getRecovery() const { return parseRecord<Recovery>(zk->get(table.recoveryPath())); }

    void replace() const { zk->create(table.replacedPath(), "", zkutil::CreateMode::Persistent); }

    size_t countEntries() const { return zk->getChildren(table.logPath()).size(); }
};

TEST_F(SharedMergeTreeRecoverableKeeperTest, TurnOnOnce)
{
    const auto opened = open();
    ASSERT_EQ(opened.state, OpenState::Table);
    EXPECT_TRUE(opened.table->hasRecovery());
    EXPECT_EQ(opened.recovery.state, "starting");
    EXPECT_EQ(opened.recovery.generation, 1);
    EXPECT_EQ(opened.recovery.position, 0);
    EXPECT_EQ(opened.recovery.id, createEntry().id);

    /// The table was dropped and created again. The version of the new record is the same.
    const auto data = zk->get(table.markerPath());
    zk->remove(table.markerPath());
    zk->create(table.markerPath(), data, zkutil::CreateMode::Persistent);
    table.setRecoveryOn(*zk, opened);
    EXPECT_EQ(getRecovery().state, "starting");

    const auto again = open();
    table.setRecoveryOn(*zk, again);
    EXPECT_EQ(getRecovery().state, "on");
    EXPECT_EQ(getRecovery().position, 0);
    EXPECT_EQ(getRecovery().id, createEntry().id);

    /// Another replica was faster, and the position has moved since.
    auto recovery = getRecovery();
    recovery.position = 5;
    zk->set(table.recoveryPath(), serializeRecord(recovery));
    table.setRecoveryOn(*zk, again);
    EXPECT_EQ(getRecovery().position, 5);
    EXPECT_EQ(open().recovery.state, "on");

    /// The feature keeps older servers away, so the state needs it.
    zk->set("/t/format", serializeRecord(Format{}));
    EXPECT_EQ(open().state, OpenState::Damaged);
}

/// The state in the object storage shows then if Keeper has started with a copy from before the join.
TEST_F(SharedMergeTreeRecoverableKeeperTest, FirstJoinIsInTheLog)
{
    ASSERT_EQ(countEntries(), 2);
    const auto joined_entry = parseRecord<LogEntry>(zk->get(table.logPath(1)));
    EXPECT_EQ(joined_entry.type, "empty");
    EXPECT_EQ(joined_entry.epoch, owner.epoch);
    EXPECT_EQ(joined_entry.replica, "r1");

    /// The owner of the name stays the same, so nobody has to know about this one.
    ASSERT_EQ(table.closeOwnEpoch(*zk, joined, closeEntry()), SharedMergeTreeKeeper::CloseResult::Closed);
    auto next = owner;
    next.epoch = table.newEpoch(*zk);
    const auto again = table.join(*zk, next, record, JoinMode::Attach);
    EXPECT_EQ(countEntries(), 3);

    auto close = closeEntry(next.epoch);
    close.closed = next.epoch;
    ASSERT_EQ(table.closeOwnEpoch(*zk, again, close), SharedMergeTreeKeeper::CloseResult::Closed);
    EXPECT_EQ(countEntries(), 4);

    /// Another table takes over the name, and its epoch is closed already.
    next.epoch = table.newEpoch(*zk);
    next.table_uuid = String(32, 'f');
    table.join(*zk, next, record, JoinMode::TakeOverInactive);
    ASSERT_EQ(countEntries(), 5);
    const auto taken = parseRecord<LogEntry>(zk->get(table.logPath(4)));
    EXPECT_EQ(taken.type, "empty");
    EXPECT_EQ(taken.epoch, next.epoch);
}

/// An insert from before a recovery that nobody knew to be confirmed.
TEST_F(SharedMergeTreeRecoverableKeeperTest, AttachCreatesTokens)
{
    const auto source = parseRecord<PartRecord>(zk->get(table.partsPath() + "/" + insertParts(1).front().name));
    const auto add_detached = [&](UInt64 counter)
    {
        auto part = source;
        part.uid = AttemptID{owner.epoch, 'c', counter}.toString();
        part.deps.push_back({source.uid, marker.incarnation, source.own_blobs, source.own_bytes});
        part.own_blobs = 0;
        part.own_bytes = 0;
        zk->create(table.detachedPath() + "/" + part.uid, serializeRecord(part), zkutil::CreateMode::Persistent);
        return part;
    };
    const auto make_attach = [&](const PartRecord & detached, const auto & commit, UInt64 counter, const TokenHashes & hashes)
    {
        auto attach = entry("attach", 'c', counter);
        attach.removed.push_back(detached);
        auto & part = attach.added.emplace_back().part;
        part = detached;
        part.uid = attach.id;
        part.name = fmt::format("all_{0}_{0}_0", commit.blockNumber());
        attach.tokens = hashes;
        return attach;
    };

    const auto first = add_detached(1);
    const auto second = add_detached(2);
    auto commit = table.allocateAttach(client, joined, "all");
    const auto attach = make_attach(first, *commit, 3, {"all_x", "all_y"});
    ASSERT_TRUE(std::holds_alternative<Committed>(commit->send(attach, pin(0))));
    EXPECT_EQ(readToken("all_x").uid, attach.id);
    EXPECT_EQ(readToken("all_y").block, commit->blockNumber());
    EXPECT_EQ(readTokens({"all_x"}).tokens.at(0).state, TokenState::Duplicate);

    /// Another attempt of the same insert.
    auto other = table.allocateAttach(client, joined, "all");
    const auto refused = other->send(make_attach(second, *other, 4, {"all_y"}), pin(0));
    ASSERT_TRUE(std::holds_alternative<Refused>(refused));
    EXPECT_EQ(std::get<Refused>(refused).reason, Refused::Reason::Token);
    EXPECT_TRUE(zk->exists(table.detachedPath() + "/" + second.uid));

    /// The rows of the first one were dropped.
    voidBlocks({{0, commit->blockNumber()}});
    const auto view = readTokens({"all_y"});
    auto next = table.allocateAttach(client, joined, "all");
    ASSERT_TRUE(std::holds_alternative<Committed>(next->send(make_attach(second, *next, 5, {"all_y"}), pin(0), {}, &view)));
    EXPECT_EQ(readToken("all_y").block, next->blockNumber());
    EXPECT_EQ(readToken("all_x").block, commit->blockNumber());

    /// A server without the feature could not read such a token.
    const SharedMergeTreeKeeper without_recovery(marker, registry, /*has_recovery_=*/ false);
    const auto third = add_detached(6);
    auto last = without_recovery.allocateAttach(client, joined, "all");
    EXPECT_THROW(last->send(make_attach(third, *last, 7, {"all_z"}), pin(0)), Exception);
}

TEST_F(SharedMergeTreeRecoverableKeeperTest, NothingIsCommittedAfterReplacement)
{
    auto expect_refused = [&](const SharedMergeTreeKeeper::CommitResult & result)
    {
        ASSERT_TRUE(std::holds_alternative<Refused>(result));
        EXPECT_EQ(std::get<Refused>(result).reason, Refused::Reason::Replaced);
        EXPECT_EQ(std::get<Refused>(result).path, table.replacedPath());
    };

    const auto merge = prepareMerge();
    auto job = acquireJob(merge);
    auto insert = allocate();
    auto mutation = allocateMutation(table.readMutations(*zk));
    auto view = readPartition();
    auto drop = table.allocateDrop(client, joined, "all", view.at("all"));
    const auto lease = table.takeLease(*zk, joined);
    ASSERT_TRUE(lease);
    const auto hashes = createTokens(1);
    const auto tokens = table.listTokens(*zk, [](const String &) { return false; });
    ASSERT_EQ(tokens.size(), 1);
    const auto entries = countEntries();
    const auto parts = zk->getChildren(table.partsPath());

    replace();
    expect_refused(insert->send(insertWithTokens(*insert, 7, {"all_x"}), pin(0)));
    expect_refused(job->send(merge, pin(0)));
    expect_refused(mutation->send(mutationEntry(*mutation), pin(0), 0));
    expect_refused(drop->send(dropEntry({}, {0, 3}), pin(0), {}, nullptr, &view));
    EXPECT_THROW(table.appendEmptyEntry(*zk, joined, entry("empty", 'f', 8), entries - 1), Coordination::Exception);
    EXPECT_THROW(table.removeTokens(*zk, joined, *lease, tokens), Coordination::Exception);
    EXPECT_THROW(table.closeOwnEpoch(*zk, joined, closeEntry()), Coordination::Exception);
    zk->remove(table.activePath(owner.epoch));
    EXPECT_THROW(
        table.removeMember(*zk, "r1", owner.epoch, closeEntry(table.newEpoch(*zk)), nullptr, observe()), Coordination::Exception);

    EXPECT_EQ(countEntries(), entries);
    EXPECT_EQ(zk->getChildren(table.partsPath()), parts);
    EXPECT_TRUE(zk->exists(table.tokenPath(hashes[0])));
    EXPECT_TRUE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_TRUE(zk->exists(table.replicaPath("r1")));

    /// The old side can still be removed, but the last replica only after a comparison with the object storage.
    EXPECT_EQ(table.dropReplica(*zk, "r1", owner, closeEntry()), DropResult::NotCompared);
    EXPECT_EQ(countEntries(), entries);
    EXPECT_TRUE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_TRUE(zk->exists(table.replicaPath("r1")));
    EXPECT_EQ(
        dropCompared(table, *zk, "r1", owner, closeEntry()), DropResult::Dropping);
    table.finishDrop(*zk);
    EXPECT_FALSE(zk->exists("/t"));
}

TEST(SharedMergeTreeSequences, Numbering)
{
    SharedMergeTreeBlockNumbers numbers("all", 41);
    EXPECT_EQ(numbers.fromNodeName("block-0000000001"), 42);
    auto block = numbers.parse("block-0000000001", "operation: 1\n");
    EXPECT_EQ(block.number, 42);
    EXPECT_EQ(block.op, CommittingBlock::Op::NewPart);
    EXPECT_THROW(numbers.parse("block-0000000001", "operation: 1\nx"), Exception);
    EXPECT_THROW(numbers.parse("block-0000000001", "operation: 12\n"), Exception);
    EXPECT_THROW(numbers.fromNodeName("block-9223372036854775807"), Exception);
    EXPECT_EQ(SharedMergeTreeKeeper::parseLogName("log-10000000000"), 10000000000LL);
    for (const auto * bad : {"log-", "log-0", "log-00000000001", "log--000000001", "log-9223372036854775808", "log-0000000001a"})
        EXPECT_THROW(SharedMergeTreeKeeper::parseLogName(bad), Exception);
}

}
}
}
