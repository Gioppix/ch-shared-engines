#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <gtest/gtest.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int UNKNOWN_STATUS_OF_INSERT;
}

namespace SharedMergeTree
{
namespace
{

using DropResult = SharedMergeTreeKeeper::DropResult;

class SharedMergeTreeKeeperTest : public ::testing::Test
{
protected:
    TableMarker marker{String(32, 'a'), "/smt", String(32, 'b'), 16, {}};
    RegistryEntry registry{"/t", marker.incarnation, marker.root_id, "s3", "https://example.com", "test", "data/", 16, {}};
    SharedMergeTreeKeeper table{marker, registry};
    Replica owner{String(32, 'c'), String(32, 'd'), String(32, 'e'), {}};
    Epoch record{"r1", owner.server, "localhost", 1, {}, 1, {}};
    zkutil::ZooKeeper::Ptr zk;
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

    LogEntry closeEntry() const
    {
        auto result = entry("close epoch", 'f', 1);
        result.closed = owner.epoch;
        return result;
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
        part.own_blobs = 1;
        part.own_bytes = 100;
        part.blobs.push_back({AttemptID::parse(result.id).blobKey(marker.incarnation, marker.shards, 0), 100, "data.packed"});
        return result;
    }

    void SetUp() override
    {
        zkutil::ZooKeeperArgs args;
        args.implementation = "testkeeper";
        zk = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);
        client = std::make_shared<ZooKeeperWithFaultInjection>(zk);
        auto root = SharedMergeTreeKeeper::initializeRoot(*zk, marker.root, marker.root_id);
        ASSERT_EQ(root.root_id, marker.root_id);
        auto create = entry("create", 'f', 0);
        create.metadata = "metadata";
        create.columns = "columns";
        create.metadata_version = 0;
        table.createTable(*zk, create);
        table.join(*zk, owner, record);
    }

    auto allocate()
    {
        return table.allocateInsert(client, owner.epoch, "all");
    }

    void expectUnknown(SharedMergeTreeKeeper::Insert & insert, Int64 applied = 0)
    {
        try
        {
            insert.commit(insertEntry(insert.blockNumber()), applied);
            FAIL() << "Expected an unknown insert status";
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::UNKNOWN_STATUS_OF_INSERT);
        }
        ASSERT_TRUE(insert.mayBeCommitted());
    }
};

TEST_F(SharedMergeTreeKeeperTest, CreateJoinInsert)
{
    EXPECT_EQ(SharedMergeTreeKeeper::initializeRoot(*zk, marker.root, String(32, 'f')).root_id, marker.root_id);
    EXPECT_EQ(parseRecord<LogEntry>(zk->get(table.logPath(0))).type, "create");
    EXPECT_EQ(parseRecord<Position>(zk->get(table.positionPath(owner.epoch))).applied, -1);
    EXPECT_EQ(parseRecord<Replica>(zk->get(table.replicaPath("r1"))).table_uuid, owner.table_uuid);
    auto insert = allocate();
    EXPECT_EQ(insert->blockNumber(), 0);
    auto change = insertEntry(insert->blockNumber());
    ASSERT_TRUE(zk->exists(insert->fencePath()));
    EXPECT_EQ(insert->commit(change, 0), 1);
    EXPECT_FALSE(zk->exists(insert->fencePath()));
    EXPECT_EQ(zk->get("/t/parts/all_0_0_0"), serializeRecord(change.added[0].part));
    EXPECT_EQ(zk->get(table.logPath(1)), serializeRecord(change));
    EXPECT_EQ(allocate()->blockNumber(), 1);
}

TEST_F(SharedMergeTreeKeeperTest, StaleMetadataRollsBackFenceRemoval)
{
    auto insert = allocate();
    auto fence = insert->fencePath();
    zk->set("/t/metadata", "changed");
    EXPECT_THROW(insert->commit(insertEntry(0), 0), zkutil::KeeperMultiException);
    EXPECT_FALSE(insert->mayBeCommitted());
    EXPECT_FALSE(zk->exists(table.logPath(1)));
    EXPECT_TRUE(zk->getChildren(table.partsPath()).empty());
    EXPECT_TRUE(zk->exists(fence));
    insert.reset();
    EXPECT_FALSE(zk->exists(fence));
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

TEST_F(SharedMergeTreeKeeperTest, ExpiryRemovesEphemerals)
{
    /// With fault injection enabled from allocation, the wrapper remembers
    /// ephemeral nodes and removes them when simulating session expiry.
    client = std::make_shared<ZooKeeperWithFaultInjection>(zk, 0.0, 1, "test", nullptr);
    auto insert = allocate();
    client->forceFailureBeforeOperation();
    expectUnknown(*insert);
    ASSERT_FALSE(zk->exists(insert->fencePath()));
    EXPECT_EQ(insert->resolve(*zk), std::nullopt);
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
    auto close = closeEntry();
    table.join(*zk, next, record, &close);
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

TEST_F(SharedMergeTreeKeeperTest, RejectOtherTableAndTakeOverInactiveName)
{
    auto next = owner;
    next.epoch = String(32, 'f');
    next.table_uuid = String(32, '1');
    auto close = closeEntry();
    EXPECT_THROW(table.join(*zk, next, record, &close), Exception);
    zk->remove(table.epochPath(owner.epoch) + "/active");
    table.join(*zk, next, record, &close);
    ASSERT_FALSE(zk->exists(table.epochPath(owner.epoch)));
    EXPECT_TRUE(zk->exists("/t/closed_epochs/" + owner.epoch));
    EXPECT_EQ(table.dropReplica(*zk, "r1", owner, close), DropResult::NotOwner);
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_THROW(allocate(), zkutil::KeeperMultiException);
}

TEST_F(SharedMergeTreeKeeperTest, LastDropAndLostReply)
{
    auto other = owner;
    other.epoch = String(32, 'f');
    auto second = record;
    second.replica = "r2";
    table.join(*zk, other, second);
    EXPECT_EQ(table.dropReplica(*zk, "r1", owner, closeEntry()), DropResult::Left);
    EXPECT_TRUE(zk->exists(table.markerPath()));
    EXPECT_EQ(table.dropReplica(*zk, "r1", owner, closeEntry()), DropResult::NotOwner);

    auto close = closeEntry();
    close.epoch = other.epoch;
    close.id = AttemptID{other.epoch, 'f', 1}.toString();
    close.closed = other.epoch;
    close.replica = "r2";
    zk->remove(table.epochPath(other.epoch) + "/active");
    EXPECT_EQ(table.dropReplica(*zk, "r2", other, close), DropResult::Dropping);
    EXPECT_FALSE(zk->exists(table.markerPath()));
    EXPECT_TRUE(zk->exists("/t/dropping-" + marker.incarnation));
    EXPECT_FALSE(zk->exists("/smt/tables/" + marker.incarnation));
    EXPECT_EQ(zk->get("/smt/dropped/" + marker.incarnation), serializeRecord(registry));
    EXPECT_EQ(table.dropReplica(*zk, "r2", other, close), DropResult::NotOwner);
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
