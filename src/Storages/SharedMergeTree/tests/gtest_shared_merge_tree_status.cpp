#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <gtest/gtest.h>


namespace DB::SharedMergeTree
{
namespace
{

using State = SharedMergeTreeKeeper::ReplicaStatus::State;

/// Counts the requests for the head of the log.
class CountingKeeper final : public Coordination::TestKeeper
{
public:
    using TestKeeper::TestKeeper;

    size_t multi_reads = 0;

    using TestKeeper::multi;
    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        ++multi_reads;
        TestKeeper::multi(requests, std::move(callback));
    }
};

class SharedMergeTreeStatusTest : public ::testing::Test
{
protected:
    zkutil::ZooKeeper::Ptr makeKeeper()
    {
        auto impl = std::make_unique<CountingKeeper>(zkutil::ZooKeeperArgs{});
        counting = impl.get();
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::unique_ptr<Coordination::IKeeper>(std::move(impl)));
    }

    /// Owned by `zk`.
    CountingKeeper * counting = nullptr;
    zkutil::ZooKeeper::Ptr zk = makeKeeper();
    RootID root = SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
    SharedMergeTreeKeeper::Creation creation = SharedMergeTreeKeeper::reserveIncarnation(*zk, "/smt", root.root_id);
    TableMarker marker{creation.incarnation(), "/smt", root.root_id, 16, {}};
    RegistryEntry registry{"/t", marker.incarnation, marker.root_id, "s3", "https://example.com", "test", "data/", 16, {}};
    SharedMergeTreeKeeper table{marker, registry};
    SharedMergeTreeKeeper::JoinedEpoch joined{};

    static String epochOf(size_t number) { return String(32, static_cast<char>('0' + number)); }

    void SetUp() override
    {
        LogEntry create;
        create.type = "create";
        create.epoch = String(32, 'e');
        create.id = AttemptID{create.epoch, 'f', 0}.toString();
        create.replica = "r1";
        create.created = 1;
        create.metadata = "metadata";
        create.columns = "columns";
        create.metadata_version = 0;
        table.createTable(*zk, create, creation);
        for (size_t i = 1; i <= 3; ++i)
        {
            Replica owner;
            owner.epoch = epochOf(i);
            owner.server = epochOf(i);
            owner.table_uuid = epochOf(i);
            const auto epoch = table.join(
                *zk, owner, {fmt::format("r{}", i), owner.server, "localhost", 1, {}, 1, 30000, {}, {}}, SharedMergeTreeKeeper::JoinMode::Create);
            if (i == 1)
                joined = epoch;
        }
    }

    /// Entries with the numbers up to `last`. Nobody reads what they contain.
    void appendUpTo(Int64 last) const
    {
        while (SharedMergeTreeKeeper::parseLogName(zkutil::zooKeeperNodeName(
            zk->create(table.logPath() + "/log-", "", zkutil::CreateMode::PersistentSequential))) < last) {}
    }

    void setPosition(size_t number, Int64 applied, VectorWithMemoryTracking<Int64> in_use = {}) const
    {
        Position position;
        position.applied = applied;
        position.in_use = std::move(in_use);
        zk->set(table.positionPath(epochOf(number)), serializeRecord(position));
    }

    auto read() const { return table.readReplicas(*zk, joined); }

    VectorWithMemoryTracking<std::optional<bool>> whoHoldsCleaning() const
    {
        VectorWithMemoryTracking<std::optional<bool>> result;
        for (const auto & status : read())
            result.push_back(status.holds_cleaning);
        return result;
    }
};

using Holds = VectorWithMemoryTracking<std::optional<bool>>;

TEST_F(SharedMergeTreeStatusTest, StatesOfReplicas)
{
    zk->remove(table.activePath(epochOf(2)));
    const auto closed = table.epochPath(epochOf(3));
    zk->remove(closed + "/active");
    zk->multi({
        zkutil::makeRemoveRequest(closed + "/alive", -1),
        zkutil::makeRemoveRequest(closed + "/position", -1),
        zkutil::makeRemoveRequest(closed, -1),
        zkutil::makeCreateRequest("/t/closed_epochs/" + epochOf(3), serializeRecord(ClosedEpoch{1, {}}), zkutil::CreateMode::Persistent)});
    setPosition(2, 0);

    const auto replicas = read();
    ASSERT_EQ(replicas.size(), 3);
    const State states[] = {State::Active, State::Silent, State::Closed};
    for (size_t i = 0; i < 3; ++i)
    {
        EXPECT_EQ(replicas[i].replica, fmt::format("r{}", i + 1));
        EXPECT_EQ(replicas[i].epoch, epochOf(i + 1));
        EXPECT_EQ(replicas[i].server, epochOf(i + 1));
        EXPECT_EQ(replicas[i].state, states[i]);
        EXPECT_EQ(replicas[i].position.has_value(), i != 2);
        EXPECT_EQ(replicas[i].last_sign_time != 0, i != 2);
        EXPECT_EQ(replicas[i].exception, "");
    }
}

TEST_F(SharedMergeTreeStatusTest, DamageDoesNotHideOthers)
{
    /// The epoch of the first one is still open, but no name refers to it.
    zk->set(table.replicaPath("r1"), "damaged");
    zk->set(table.positionPath(epochOf(2)), "damaged");
    zk->remove(table.activePath(epochOf(2)));
    zk->set(table.epochPath(epochOf(3)), "format version: 1\nreplica: \\\n");

    const auto replicas = read();
    ASSERT_EQ(replicas.size(), 4);
    EXPECT_EQ(replicas[0].replica, "r1");
    EXPECT_EQ(replicas[0].state, State::Unknown);
    EXPECT_TRUE(replicas[0].exception.contains(table.replicaPath("r1"))) << replicas[0].exception;
    /// Whoever looks for replicas that are silent must not miss this one.
    EXPECT_EQ(replicas[1].state, State::Silent);
    EXPECT_TRUE(replicas[1].exception.contains(table.positionPath(epochOf(2)))) << replicas[1].exception;
    EXPECT_EQ(replicas[2].state, State::Active);
    EXPECT_TRUE(replicas[2].position);
    EXPECT_TRUE(replicas[2].exception.contains(table.epochPath(epochOf(3)))) << replicas[2].exception;
    EXPECT_EQ(replicas[3].replica, "r1");
    EXPECT_EQ(replicas[3].epoch, epochOf(1));
    EXPECT_EQ(replicas[3].state, State::Active);
    EXPECT_TRUE(replicas[3].exception.contains("No name")) << replicas[3].exception;

    /// Nothing can be cleaned, because nobody knows what the second one needs.
    EXPECT_EQ(whoHoldsCleaning(), (Holds{{}, true, {}, {}}));
}

TEST_F(SharedMergeTreeStatusTest, AnotherTableAtThePath)
{
    zk->remove(table.markerPath());
    EXPECT_THROW(read(), Coordination::Exception);
    zk->create(table.markerPath(), "", zkutil::CreateMode::Persistent);
    EXPECT_THROW(read(), Coordination::Exception);
}

TEST_F(SharedMergeTreeStatusTest, WhoHoldsCleaning)
{
    appendUpTo(20);
    setPosition(1, 20);
    setPosition(2, 10);
    setPosition(3, 20, {7, 15});
    /// Nothing was cleaned yet, so this is not because of a replica.
    EXPECT_EQ(whoHoldsCleaning(), (Holds{false, false, false}));

    for (Int64 entry = 0; entry < 7; ++entry)
        zk->remove(table.logPath(entry));
    EXPECT_EQ(whoHoldsCleaning(), (Holds{false, false, true}));

    /// Two of them need the entry 11.
    setPosition(3, 20, {11});
    EXPECT_EQ(whoHoldsCleaning(), (Holds{false, false, false}));
    for (Int64 entry = 7; entry < 11; ++entry)
        zk->remove(table.logPath(entry));
    EXPECT_EQ(whoHoldsCleaning(), (Holds{false, true, true}));

    /// Everybody has applied everything.
    for (size_t i = 1; i <= 3; ++i)
        setPosition(i, 20);
    for (Int64 entry = 11; entry < 20; ++entry)
        zk->remove(table.logPath(entry));
    EXPECT_EQ(whoHoldsCleaning(), (Holds{false, false, false}));
}

TEST_F(SharedMergeTreeStatusTest, HeadOfTheLog)
{
    constexpr Int64 head = 3000;
    appendUpTo(head);
    for (Int64 position : {0, 1, 2, 7, 1499, 1500, 2487, 2488, 2489, 2967, 2968, 2998, 2999, 3000})
        EXPECT_EQ(table.findLogHead(*zk, joined, position), head) << position;

    /// A replica that is not behind needs one request.
    counting->multi_reads = 0;
    EXPECT_EQ(table.findLogHead(*zk, joined, head), head);
    EXPECT_EQ(counting->multi_reads, 1);
    counting->multi_reads = 0;
    EXPECT_EQ(table.findLogHead(*zk, joined, 0), head);
    EXPECT_LE(counting->multi_reads, 3);

    /// Then others can have removed any entry.
    auto closed = joined;
    ++closed.epoch_czxid;
    EXPECT_EQ(table.findLogHead(*zk, closed, 0), std::nullopt);
}

}
}
