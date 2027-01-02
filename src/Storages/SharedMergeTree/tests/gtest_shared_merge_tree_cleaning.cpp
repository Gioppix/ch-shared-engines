#include <Storages/SharedMergeTree/SharedMergeTreeGarbageReader.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <functional>
#include <set>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int TABLE_IS_READ_ONLY;
}

namespace DB::SharedMergeTree
{
namespace
{

using Garbage = SharedMergeTreeKeeper::Garbage;
using CleaningPlan = SharedMergeTreeKeeper::CleaningPlan;

/// Lets another cleaner act just before a write.
class HookedKeeper final : public Coordination::TestKeeper
{
public:
    using TestKeeper::TestKeeper;

    std::function<void()> before_write;
    size_t writes = 0;

    using TestKeeper::multi;
    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        if (!requests.empty() && dynamic_cast<const Coordination::CheckRequest *>(requests.front().get()))
        {
            ++writes;
            if (before_write)
                std::exchange(before_write, {})();
        }
        TestKeeper::multi(requests, std::move(callback));
    }
};

/// Two replicas. The commits and the positions are written directly.
class SharedMergeTreeCleaningTest : public ::testing::Test
{
protected:
    explicit SharedMergeTreeCleaningTest(bool has_recovery = false) : table(marker, registry, has_recovery) { }

    struct Member
    {
        Replica owner;
        Epoch record;
        SharedMergeTreeKeeper::JoinedEpoch joined{};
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

    /// Owned by `zk`.
    HookedKeeper * hooked = nullptr;
    zkutil::ZooKeeper::Ptr zk = makeKeeper();
    RootID root = SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
    SharedMergeTreeKeeper::Creation creation = SharedMergeTreeKeeper::reserveIncarnation(*zk, "/smt", root.root_id);
    TableMarker marker{creation.incarnation(), "/smt", root.root_id, 16, {}, {}};
    RegistryEntry registry{"/t", marker.incarnation, marker.root_id, "s3", "https://example.com", "test", "data/", 16, {}};
    SharedMergeTreeKeeper table;
    Member first = makeMember("r1", 'c');
    Member second = makeMember("r2", 'd');
    UInt64 attempts = 0;
    SharedMergeTreeKeeper::Holding holding;

    LogEntry makeEntry(const String & type, char kind)
    {
        LogEntry result;
        result.type = type;
        result.epoch = first.owner.epoch;
        result.id = AttemptID{result.epoch, kind, attempts++}.toString();
        result.replica = first.record.replica;
        result.created = 1;
        return result;
    }

    PartRecord makePart(const String & name, const String & uid) const
    {
        PartRecord part;
        part.name = name;
        part.uid = uid;
        part.checksum = String(32, 'A');
        part.storage = "packed";
        part.metadata_end = 10;
        part.index_end = 20;
        part.metadata_hash = String(32, '0');
        part.own_blobs = 1;
        part.own_bytes = 100;
        part.blobs.push_back({AttemptID::parse(uid).blobKey(marker.incarnation, marker.shards, 0), 100, "data.packed"});
        return part;
    }

    void SetUp() override
    {
        LogEntry create = makeEntry("create", 'f');
        create.epoch = String(32, '9');
        create.id = AttemptID{create.epoch, 'f', 0}.toString();
        create.metadata = "metadata";
        create.columns = "columns";
        create.metadata_version = 0;
        table.createTable(*zk, create, creation);
        for (auto * member : {&first, &second})
            member->joined = table.join(*zk, member->owner, member->record, SharedMergeTreeKeeper::JoinMode::Create);
    }

    Int64 append(const LogEntry & entry)
    {
        const auto path = zk->create(table.logPath() + "/log-", serializeRecord(entry), zkutil::CreateMode::PersistentSequential);
        return SharedMergeTreeKeeper::parseLogName(zkutil::zooKeeperNodeName(path));
    }

    RemovedPart insert(Int64 block)
    {
        auto entry = makeEntry("insert", 'i');
        entry.added.emplace_back().part = makePart(fmt::format("all_{}_{}_0", block, block), entry.id);
        append(entry);
        return entry.added.front().part;
    }

    Int64 merge(const VectorWithMemoryTracking<RemovedPart> & inputs, const String & target)
    {
        auto entry = makeEntry("merge", 'm');
        entry.added.emplace_back().part = makePart(target, entry.id);
        entry.removed = inputs;
        return append(entry);
    }

    void setPosition(const Member & member, Int64 applied, VectorWithMemoryTracking<Int64> in_use = {}) const
    {
        Position position;
        position.applied = applied;
        position.in_use = std::move(in_use);
        zk->set(table.positionPath(member.owner.epoch), serializeRecord(position));
    }

    void setPositions(Int64 applied) const
    {
        setPosition(first, applied);
        setPosition(second, applied);
    }

    LogEntry makeClose(const Member & member)
    {
        auto entry = makeEntry("close epoch", 'f');
        entry.closed = member.owner.epoch;
        return entry;
    }

    /// `active` is gone already.
    void closeInactive(const Member & member) const
    {
        const auto path = table.epochPath(member.owner.epoch);
        zk->multi({
            zkutil::makeRemoveRequest(path + "/alive", -1),
            zkutil::makeRemoveRequest(path + "/position", -1),
            zkutil::makeRemoveRequest(path, -1),
            zkutil::makeCreateRequest("/t/closed_epochs/" + member.owner.epoch, serializeRecord(ClosedEpoch{1, {}}), zkutil::CreateMode::Persistent)});
    }

    void closeEpoch(const Member & member) const
    {
        zk->remove(table.activePath(member.owner.epoch));
        closeInactive(member);
    }

    void addReference(const RemovedPart & owner, const String & referrer) const
    {
        zk->createIfNotExists(table.referencesPath(owner.uid), "");
        zk->create(table.referencesPath(owner.uid) + "/" + referrer,
            serializeRecord(Reference{marker.incarnation, "/t", owner.own_blobs, owner.own_bytes, {}}), zkutil::CreateMode::Persistent);
    }

    void setVoidRanges(const String & partition, const VectorWithMemoryTracking<BlockRange> & ranges) const
    {
        const auto path = table.blockNumbersPath(partition);
        zk->createIfNotExists(path, "");
        zk->set(path, serializeRecord(BlockNumbers{0, ranges, {}}));
    }

    void addToken(const String & hash, const String & partition, Int64 block)
    {
        const Token token{fmt::format("{}_{}_{}_0", partition, block, block), AttemptID{first.owner.epoch, 'i', attempts++}.toString(), block, {}};
        zk->create("/t/deduplication_hashes/" + hash, serializeRecord(token), zkutil::CreateMode::Persistent);
    }

    void setList(const VectorWithMemoryTracking<String> & uids) const
    {
        zk->set(table.cleaningPath(), serializeRecord(Cleaning{uids, {}}));
    }

    VectorWithMemoryTracking<String> getList() const
    {
        return parseRecord<Cleaning>(zk->get(table.cleaningPath())).uids;
    }

    auto find(size_t max_entries = 1000)
    {
        holding = {};
        return table.findGarbage(*zk, first.joined, max_entries, holding);
    }

    CleaningPlan beginAll(const VectorWithMemoryTracking<Garbage> & batch) const { return table.beginCleaning(*zk, first.joined, batch); }

    /// A batch of one record. Nothing if it is finished already.
    std::optional<CleaningPlan> begin(const Garbage & garbage) const
    {
        auto plan = beginAll({garbage});
        if (plan.records.empty())
            return {};
        return plan;
    }

    bool finish(const CleaningPlan & plan) const { return table.finishCleaning(*zk, first.joined, plan); }

    static VectorWithMemoryTracking<Int64> sequencesOf(const VectorWithMemoryTracking<Garbage> & garbage)
    {
        VectorWithMemoryTracking<Int64> result;
        for (const auto & item : garbage)
            result.push_back(item.sequence.value_or(-1));
        return result;
    }

    static VectorWithMemoryTracking<String> uidsOf(const VectorWithMemoryTracking<RemovedPart> & parts)
    {
        VectorWithMemoryTracking<String> result;
        for (const auto & part : parts)
            result.push_back(part.uid);
        return result;
    }

    static int errorOf(const std::function<void()> & call)
    {
        try
        {
            call();
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return 0;
    }
};

using Numbers = VectorWithMemoryTracking<Int64>;
using UIDs = VectorWithMemoryTracking<String>;

TEST_F(SharedMergeTreeCleaningTest, FindOnlyWhatEveryEpochHasPassed)
{
    const auto a = insert(1);
    const auto b = insert(2);
    ASSERT_EQ(merge({a, b}, "all_1_2_1"), 3);
    insert(3);

    /// A replica that is joining holds back everything.
    setPosition(first, 4);
    EXPECT_TRUE(find().garbage.empty());
    EXPECT_TRUE(find().empty_entries.empty());

    setPosition(second, 2);
    EXPECT_TRUE(find().garbage.empty());
    EXPECT_EQ(find().empty_entries, (Numbers{0, 1, 2}));

    /// It has applied the merge, and a query still reads the sources.
    setPosition(second, 3, {3});
    EXPECT_TRUE(find().garbage.empty());

    setPosition(second, 3);
    const auto found = find();
    ASSERT_EQ(sequencesOf(found.garbage), (Numbers{3}));
    EXPECT_EQ(uidsOf(found.garbage[0].parts), (UIDs{a.uid, b.uid}));
    EXPECT_EQ(found.empty_entries, (Numbers{0, 1, 2}));
    EXPECT_FALSE(found.is_newest_garbage);
}

TEST_F(SharedMergeTreeCleaningTest, EntriesInUseDoNotHoldBackOthers)
{
    /// A long query holds what these merges have removed.
    Numbers used;
    for (Int64 block = 0; block < 40; block += 2)
        used.push_back(merge({insert(block), insert(block + 1)}, fmt::format("all_{}_{}_1", block, block + 1)));
    const auto a = insert(100);
    const auto b = insert(101);
    const auto unused = merge({a, b}, "all_100_101_1");
    const auto newest = unused + 1;
    insert(102);
    /// The others were trimmed before.
    for (Int64 sequence = 0; sequence < used.back(); ++sequence)
        if (!std::ranges::contains(used, sequence))
            zk->remove(table.logPath(sequence));
    setPosition(first, newest);
    setPosition(second, newest, used);

    /// Something is left in the list, so the entries in use are read as well.
    setList({AttemptID{String(32, 'e'), 'i', 0}.toString()});
    const auto found = find(16);
    EXPECT_EQ(sequencesOf(found.garbage), (Numbers{unused}));
    EXPECT_EQ(found.empty_entries, (Numbers{unused - 2, unused - 1}));
}

TEST_F(SharedMergeTreeCleaningTest, AnotherSessionCannotBegin)
{
    merge({insert(1), insert(2)}, "all_1_2_1");
    insert(3);
    setPositions(4);
    auto garbage = find().garbage.at(0);
    EXPECT_EQ(garbage.session_id, zk->getClientID());
    ++garbage.session_id;
    EXPECT_THROW(begin(garbage), Coordination::Exception);
    EXPECT_TRUE(getList().empty());
    --garbage.session_id;
    EXPECT_TRUE(begin(garbage));
}

TEST_F(SharedMergeTreeCleaningTest, NewestEntryStays)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    setPositions(3);
    auto found = find();
    EXPECT_TRUE(found.garbage.empty());
    EXPECT_EQ(found.empty_entries, (Numbers{0, 1, 2}));
    EXPECT_TRUE(found.is_newest_garbage);

    insert(3);
    found = find();
    EXPECT_EQ(sequencesOf(found.garbage), (Numbers{3}));
    EXPECT_FALSE(found.is_newest_garbage);
}

TEST_F(SharedMergeTreeCleaningTest, EmptyEntryLetsTheLastOneGo)
{
    const auto part = insert(1);
    const auto last = merge({part, insert(2)}, "all_1_2_1");
    setPositions(last);
    auto found = find(100);
    table.removeEntries(*zk, first.joined, found.empty_entries);
    found = find(100);
    ASSERT_TRUE(found.garbage.empty() && found.empty_entries.empty());
    ASSERT_TRUE(found.is_newest_garbage);
    EXPECT_FALSE(found.is_finished);
    EXPECT_EQ(found.newest_entry, last);

    /// The second one comes from another cleaner, or it is the same one after a lost reply.
    for (size_t i = 0; i < 2; ++i)
        table.appendEmptyEntry(*zk, first.joined, makeEntry("empty", 'f'), found.newest_entry);
    EXPECT_EQ(zk->getChildren(table.logPath()).size(), 2);

    /// A replica that has not applied it yet still needs the entry before it.
    setPosition(first, last + 1);
    found = find(100);
    ASSERT_EQ(found.garbage.size(), 1);
    EXPECT_FALSE(found.is_finished);
    const auto plan = begin(found.garbage.front());
    ASSERT_TRUE(plan);
    EXPECT_TRUE(plan->has_changed_list);
    ASSERT_TRUE(table.finishCleaning(*zk, first.joined, *plan));

    found = find(100);
    EXPECT_FALSE(found.is_finished);
    setPosition(second, last + 1);
    found = find(100);
    EXPECT_TRUE(found.is_finished);
    EXPECT_FALSE(found.is_newest_garbage);
}

TEST_F(SharedMergeTreeCleaningTest, LostLeaseIsNoticed)
{
    const auto lease = table.takeLease(*zk, first.joined);
    ASSERT_TRUE(lease && lease->is_own);
    EXPECT_TRUE(table.isLeaseHeld(*zk, *lease));
    table.removeLease(*zk, second.joined, *lease);
    EXPECT_FALSE(table.isLeaseHeld(*zk, *lease));
    /// The node of the next holder is another one.
    ASSERT_TRUE(table.takeLease(*zk, second.joined));
    EXPECT_FALSE(table.isLeaseHeld(*zk, *lease));
}

TEST_F(SharedMergeTreeCleaningTest, VoidRangeGoesWithItsLastToken)
{
    const auto all = table.blockNumbersPath("all");
    setVoidRanges("all", {{0, 3}, {7, 7}, {9, 9}});
    setVoidRanges("p", {{0, 3}});
    addToken("all_a", "all", 1);
    addToken("all_b", "all", 3);
    addToken("all_c", "all", 9);
    /// Its rows are in the table, and the blocks of another partition have nothing to do with it.
    addToken("all_d", "all", 5);
    addToken("q_a", "q", 2);

    auto result = table.removeVoidRanges(*zk, first.joined);
    EXPECT_TRUE(result.is_finished);
    EXPECT_EQ(result.removed, 2);
    ASSERT_EQ(result.last_tokens.size(), 2);
    EXPECT_EQ(result.last_tokens[0].hash, "all_b");
    EXPECT_EQ(result.last_tokens[1].hash, "all_c");
    EXPECT_EQ(zk->get(all), "format version: 1\nbase: 0\nvoid: 0\t3\nvoid: 9\t9\n");
    EXPECT_EQ(zk->get(table.blockNumbersPath("p")), "format version: 1\nbase: 0\n");

    zk->remove("/t/deduplication_hashes/all_b");
    result = table.removeVoidRanges(*zk, first.joined);
    EXPECT_EQ(result.removed, 0);
    ASSERT_EQ(result.last_tokens.size(), 2);
    EXPECT_EQ(result.last_tokens[0].hash, "all_a");

    zk->remove("/t/deduplication_hashes/all_a");
    zk->remove("/t/deduplication_hashes/all_c");
    result = table.removeVoidRanges(*zk, first.joined);
    EXPECT_EQ(result.removed, 2);
    EXPECT_TRUE(result.last_tokens.empty());
    EXPECT_EQ(zk->get(all), "format version: 1\nbase: 0\n");
}

TEST_F(SharedMergeTreeCleaningTest, InsertAndDropBetweenRangesAndTokens)
{
    setVoidRanges("all", {{0, 0}});
    /// After the first of the two reads, whichever it is.
    bool is_first = true;
    auto insert_and_drop = [&]
    {
        if (!std::exchange(is_first, false))
            return;
        addToken("all_a", "all", 5);
        setVoidRanges("all", {{0, 0}, {5, 5}});
    };
    auto result = table.removeVoidRanges(*zk, first.joined, insert_and_drop);
    EXPECT_FALSE(is_first);
    EXPECT_FALSE(result.is_finished);
    EXPECT_EQ(result.removed, 0);

    result = table.removeVoidRanges(*zk, first.joined);
    EXPECT_TRUE(result.is_finished);
    EXPECT_EQ(result.removed, 1);
    EXPECT_EQ(zk->get(table.blockNumbersPath("all")), "format version: 1\nbase: 0\nvoid: 5\t5\n");
}

TEST_F(SharedMergeTreeCleaningTest, UnreadableTokenKeepsEachRange)
{
    setVoidRanges("all", {{0, 0}});
    const auto before = zk->get(table.blockNumbersPath("all"));
    zk->create("/t/deduplication_hashes/all_a", "x", zkutil::CreateMode::Persistent);
    EXPECT_NE(errorOf([&] { table.removeVoidRanges(*zk, first.joined); }), 0);
    EXPECT_EQ(zk->get(table.blockNumbersPath("all")), before);
}

TEST_F(SharedMergeTreeCleaningTest, FailedRoundKeepsTimeOfTheLastGoodOne)
{
    auto write = [&](Int64 now, const String & error) { table.writeLastCleaning(*zk, first.joined, "r1", now, error); };
    auto read = [&] { return parseRecord<LastCleaning>(zk->get("/t/last_cleaning")); };

    write(10, "Something\nis broken");
    EXPECT_EQ(zk->get("/t/last_cleaning"), "format version: 1\nreplica: r1\nerror: Something\\nis broken\n");
    write(20, "");
    EXPECT_EQ(zk->get("/t/last_cleaning"), "format version: 1\nfinished: 20\nreplica: r1\n");
    /// The limit is in the middle of a character of two bytes.
    write(30, String(999, 'x') + "\xc3\xa4");
    EXPECT_EQ(read().finished, 20);
    EXPECT_EQ(read().error, String(999, 'x'));
    write(40, "");
    EXPECT_EQ(read().finished, 40);
    EXPECT_FALSE(read().error);

    /// The next good round repairs it.
    zk->set("/t/last_cleaning", "x");
    EXPECT_NE(errorOf([&] { write(50, "error"); }), 0);
    write(60, "");
    EXPECT_EQ(read().finished, 60);

    /// The path belongs to another table now.
    zk->remove("/t/last_cleaning");
    zk->remove(table.markerPath());
    EXPECT_EQ(errorOf([&] { write(70, ""); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_FALSE(zk->exists("/t/last_cleaning"));
}

TEST_F(SharedMergeTreeCleaningTest, RenewedLeaseIsAnotherNode)
{
    auto lease = table.takeLease(*zk, first.joined);
    ASSERT_TRUE(lease && lease->is_own);
    const auto renewed = table.renewLease(*zk, first.joined, *lease);
    ASSERT_TRUE(renewed);
    EXPECT_NE(renewed->czxid, lease->czxid);
    EXPECT_TRUE(table.isLeaseHeld(*zk, *renewed));
    EXPECT_FALSE(table.isLeaseHeld(*zk, *lease));

    /// Nobody can replace the lease of the next holder.
    EXPECT_FALSE(table.renewLease(*zk, first.joined, *lease));
    table.removeLease(*zk, second.joined, *renewed);
    EXPECT_FALSE(table.renewLease(*zk, first.joined, *renewed));
    lease = table.takeLease(*zk, second.joined);
    ASSERT_TRUE(lease);
    EXPECT_FALSE(table.renewLease(*zk, first.joined, *renewed));
    EXPECT_TRUE(table.isLeaseHeld(*zk, *lease));
}

TEST_F(SharedMergeTreeCleaningTest, DroppedPartsStayLonger)
{
    const auto merged = merge({insert(1), insert(2)}, "all_1_2_1");
    auto drop = makeEntry("drop", 'f');
    /// Without a void range it is the second step of a deletion.
    drop.removed.push_back(makePart("all_3_3_0", AttemptID{first.owner.epoch, 'c', attempts++}.toString()));
    const auto dropped_again = append(drop);
    drop = makeEntry("drop", 'f');
    drop.removed.push_back(insert(4));
    auto & range = drop.void_ranges.emplace_back();
    range.partition = "all";
    range.first = 1;
    range.last = 4;
    const auto dropped = append(drop);
    setPositions(1000);

    auto read = [&] { return table.findGarbage(*zk, first.joined, 1000, holding); };
    holding.max_ctime_of_dropped = 0;
    auto found = read();
    EXPECT_EQ(sequencesOf(found.garbage), (Numbers{merged, dropped_again}));
    EXPECT_FALSE(found.is_finished);
    table.removeEntries(*zk, first.joined, found.empty_entries);
    for (const auto & garbage : found.garbage)
    {
        const auto plan = begin(garbage);
        ASSERT_TRUE(plan);
        ASSERT_TRUE(table.finishCleaning(*zk, first.joined, *plan));
    }

    /// Only the time is missing. Until then, no empty entry has to take the place of the newest one.
    found = read();
    EXPECT_TRUE(found.is_finished);
    EXPECT_FALSE(found.is_newest_garbage);
    ASSERT_EQ(holding.entries.size(), 1);
    EXPECT_GT(holding.getMissingAge(holding.entries.at(dropped)), 0);

    /// Somebody has to switch the deletion on again.
    holding.holds_all = true;
    EXPECT_FALSE(read().is_finished);
    holding.holds_all = false;

    holding.max_ctime_of_dropped = holding.entries.at(dropped).ctime;
    found = read();
    EXPECT_FALSE(found.is_finished);
    EXPECT_TRUE(found.is_newest_garbage);
}

TEST_F(SharedMergeTreeCleaningTest, HeldEntriesDoNotHoldBackOthers)
{
    Numbers merges;
    for (Int64 i = 0; i < 5; ++i)
        merges.push_back(merge({insert(2 * i), insert(2 * i + 1)}, fmt::format("all_{}_{}_1", 2 * i, 2 * i + 1)));
    /// The newest entry always stays.
    insert(100);
    setPositions(1000);
    table.removeEntries(*zk, first.joined, find().empty_entries);
    insert(101);

    auto ctime = [&](Int64 sequence)
    {
        Coordination::Stat stat;
        zk->exists(table.logPath(sequence), &stat);
        return stat.ctime;
    };
    auto read = [&] { return table.findGarbage(*zk, first.joined, 2, holding); };
    for (const bool is_switched_off : {true, false})
    {
        holding = {};
        holding.holds_all = is_switched_off;
        if (!is_switched_off)
            holding.max_ctime = ctime(merges.front()) - 1;
        for (const size_t held : {2, 4, 5})
        {
            const auto found = read();
            EXPECT_TRUE(found.garbage.empty());
            EXPECT_EQ(found.held, held);
            EXPECT_EQ(found.newly_held, held == 5 ? 1 : 2);
            EXPECT_FALSE(found.is_finished);
        }
        const auto found = read();
        EXPECT_EQ(found.newly_held, 0);
        EXPECT_FALSE(found.empty_entries.empty());
    }

    /// As soon as they may go, they are read again.
    holding.max_ctime = ctime(merges.back());
    EXPECT_EQ(sequencesOf(read().garbage), (Numbers{merges[0], merges[1]}));

    /// Another replica begins to delete an entry that is still too young here. This one has to finish it, unless the deletion is
    /// switched off.
    const auto garbage = find().garbage.back();
    holding = {};
    holding.max_ctime = 0;
    while (read().newly_held)
        ;
    ASSERT_TRUE(begin(garbage));
    auto read_all = [&]
    {
        Numbers result;
        SharedMergeTreeKeeper::GarbageList found;
        do
        {
            found = read();
            for (const auto sequence : sequencesOf(found.garbage))
                if (!std::ranges::contains(result, sequence))
                    result.push_back(sequence);
        } while (found.newly_held);
        return result;
    };
    EXPECT_EQ(read_all(), (Numbers{merges.back()}));
    holding.holds_all = true;
    EXPECT_TRUE(read_all().empty());
    holding.holds_all = false;
    EXPECT_EQ(read_all(), (Numbers{merges.back()}));
}

TEST_F(SharedMergeTreeCleaningTest, LostEpochIsClosed)
{
    const auto merged = merge({insert(1), insert(2)}, "all_1_2_1");
    append(makeEntry("empty", 'f'));
    setPosition(first, merged + 1);
    EXPECT_TRUE(table.findInactiveEpochs(*zk, first.joined, 100).empty());
    EXPECT_TRUE(table.findGarbage(*zk, first.joined, 100, holding).garbage.empty());

    zk->remove(table.activePath(second.owner.epoch));
    const auto inactive = table.findInactiveEpochs(*zk, first.joined, 100);
    ASSERT_EQ(inactive.size(), 1);
    EXPECT_EQ(inactive.front().epoch, second.owner.epoch);
    EXPECT_EQ(inactive.front().replica, "r2");
    EXPECT_EQ(inactive.front().session_timeout_ms, second.record.session_timeout_ms);
    /// It has never written a position.
    EXPECT_TRUE(inactive.front().is_behind);

    ASSERT_TRUE(table.closeInactiveEpoch(*zk, first.joined, inactive.front(), makeClose(second)));
    EXPECT_EQ(table.getEpochStatus(*zk, second.joined), SharedMergeTreeKeeper::EpochStatus::Closed);
    EXPECT_TRUE(zk->exists(table.replicaPath("r2")));
    EXPECT_TRUE(table.findInactiveEpochs(*zk, first.joined, 100).empty());
    EXPECT_EQ(table.findGarbage(*zk, first.joined, 100, holding).garbage.size(), 1);

    /// Once more, as after a lost reply.
    EXPECT_FALSE(table.closeInactiveEpoch(*zk, first.joined, inactive.front(), makeClose(second)));
    zk->remove(table.activePath(first.owner.epoch));
    closeInactive(first);
    EXPECT_EQ(ErrorCodes::TABLE_IS_READ_ONLY,
        errorOf([&] { table.closeInactiveEpoch(*zk, first.joined, inactive.front(), makeClose(second)); }));
}

TEST_F(SharedMergeTreeCleaningTest, UsedEpochIsNotClosed)
{
    insert(1);
    setPositions(1);
    const auto active = table.activePath(second.owner.epoch);
    const auto data = zk->get(active);
    zk->remove(active);
    auto find = [&](UInt64 max_log_entries)
    {
        auto inactive = table.findInactiveEpochs(*zk, first.joined, max_log_entries);
        EXPECT_EQ(inactive.size(), 1);
        return inactive.at(0);
    };
    auto close = [&](const SharedMergeTreeKeeper::InactiveEpoch & epoch)
    {
        return table.closeInactiveEpoch(*zk, first.joined, epoch, makeClose(second));
    };

    /// The replica is back.
    auto begin = find(100);
    EXPECT_FALSE(begin.is_behind);
    zk->create(active, data, zkutil::CreateMode::Ephemeral);
    EXPECT_TRUE(table.findInactiveEpochs(*zk, first.joined, 100).empty());
    EXPECT_FALSE(close(begin));
    /// It was back, and its session has ended again.
    zk->remove(active);
    EXPECT_FALSE(begin.isUnusedUntil(find(100)));
    EXPECT_FALSE(close(begin));

    /// It waits for Keeper and gives a sign of life.
    begin = find(100);
    EXPECT_TRUE(begin.isUnusedUntil(find(100)));
    zk->set(table.alivePath(second.owner.epoch), "");
    EXPECT_FALSE(begin.isUnusedUntil(find(100)));
    EXPECT_FALSE(close(begin));

    /// That does not count for a replica that is too far behind, but a new position does.
    for (Int64 block = 2; block < 5; ++block)
        insert(block);
    EXPECT_FALSE(find(3).is_behind);
    begin = find(2);
    EXPECT_TRUE(begin.is_behind);
    setPosition(second, 2);
    EXPECT_FALSE(begin.isUnusedUntil(find(2)));
    EXPECT_FALSE(close(begin));
    EXPECT_EQ(table.getEpochStatus(*zk, second.joined), SharedMergeTreeKeeper::EpochStatus::Open);
    begin = find(1);
    EXPECT_TRUE(begin.is_behind);
    zk->set(table.alivePath(second.owner.epoch), "");
    EXPECT_TRUE(begin.isUnusedUntil(find(1)));
    EXPECT_TRUE(close(begin));
    EXPECT_EQ(table.getEpochStatus(*zk, second.joined), SharedMergeTreeKeeper::EpochStatus::Closed);
}

TEST_F(SharedMergeTreeCleaningTest, ProofsMoveIntoList)
{
    using CompactResult = SharedMergeTreeKeeper::CompactResult;
    const String list = "/t/closed_epochs";
    zk->remove(table.activePath(second.owner.epoch));
    closeInactive(second);
    EXPECT_EQ(table.compactClosedEpochs(*zk, first.joined), CompactResult::Nothing);
    EXPECT_FALSE(zk->getChildren(list).empty());

    auto add_proofs = [&](size_t count)
    {
        for (size_t i = 0; i < count; ++i)
            zk->create(list + "/" + fmt::format("{:032x}", 1000 + i), serializeRecord(ClosedEpoch{1, {}}), zkutil::CreateMode::Persistent);
    };
    add_proofs(150);
    const auto nodes = zk->getChildren(list).size();
    /// Another cleaner is faster.
    hooked->before_write = [&] { EXPECT_EQ(table.compactClosedEpochs(*zk, first.joined), CompactResult::Moved); };
    EXPECT_EQ(table.compactClosedEpochs(*zk, first.joined), CompactResult::Nothing);
    EXPECT_EQ(zk->getChildren(list).size(), nodes - 100);
    EXPECT_EQ(parseRecord<ClosedEpochs>(zk->get(list)).epochs.size(), 100);
    EXPECT_EQ(table.compactClosedEpochs(*zk, first.joined), CompactResult::Nothing);

    /// All of them are still proven.
    auto proven = zk->getChildren(list);
    for (const auto & epoch : parseRecord<ClosedEpochs>(zk->get(list)).epochs)
        proven.push_back(epoch);
    std::ranges::sort(proven);
    EXPECT_EQ(std::ranges::unique(proven).size(), 0);
    EXPECT_EQ(proven.size(), nodes);
    EXPECT_EQ(table.getEpochStatus(*zk, second.joined), SharedMergeTreeKeeper::EpochStatus::Closed);

    /// The list has room for 30 more.
    auto closed = parseRecord<ClosedEpochs>(zk->get(list));
    while (closed.epochs.size() < 9970)
        closed.epochs.push_back(fmt::format("{:032x}", 100000 + closed.epochs.size()));
    zk->set(list, serializeRecord(closed));
    for (size_t i = 0; i < 100; ++i)
        zk->create(list + "/" + fmt::format("{:032x}", 5000 + i), serializeRecord(ClosedEpoch{1, {}}), zkutil::CreateMode::Persistent);
    const auto left = zk->getChildren(list).size();
    EXPECT_EQ(table.compactClosedEpochs(*zk, first.joined), CompactResult::Moved);
    EXPECT_EQ(parseRecord<ClosedEpochs>(zk->get(list)).epochs.size(), 10000);
    EXPECT_EQ(zk->getChildren(list).size(), left - 30);
    EXPECT_EQ(table.compactClosedEpochs(*zk, first.joined), CompactResult::Full);
}

TEST_F(SharedMergeTreeCleaningTest, OnlyOpenEpochsHoldBack)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPosition(first, 4);
    EXPECT_TRUE(find().garbage.empty());
    closeEpoch(second);
    EXPECT_EQ(sequencesOf(find().garbage), (Numbers{3}));

    /// A closed replica proves nothing any more.
    closeEpoch(first);
    EXPECT_EQ(errorOf([&] { find(); }), ErrorCodes::TABLE_IS_READ_ONLY);
}

TEST_F(SharedMergeTreeCleaningTest, UnknownRecoveryStateStopsCleaning)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    ASSERT_EQ(find().garbage.size(), 1);
    zk->set("/t/recovery", "format version: 1\ngeneration: 1\nstate: future\nposition: 0\n");
    EXPECT_THROW(find(), Exception);
}

TEST_F(SharedMergeTreeCleaningTest, AnnounceDeleteAndFinish)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);

    const auto cleaning = begin(find().garbage.at(0));
    ASSERT_TRUE(cleaning);
    EXPECT_EQ(uidsOf(cleaning->records.at(0).unreferenced), (UIDs{a.uid, b.uid}));
    EXPECT_TRUE(cleaning->records.at(0).referenced.empty());
    EXPECT_EQ(getList(), (UIDs{a.uid, b.uid}));

    /// The next cleaner after a crash takes it over, and writes nothing before it deletes.
    const auto writes = hooked->writes;
    const auto again = begin(find().garbage.at(0));
    ASSERT_TRUE(again);
    EXPECT_EQ(hooked->writes, writes);
    EXPECT_EQ(again->list_version, cleaning->list_version);
    EXPECT_EQ(uidsOf(again->records.at(0).unreferenced), (UIDs{a.uid, b.uid}));

    EXPECT_TRUE(finish(*again));
    EXPECT_FALSE(zk->exists(table.logPath(3)));
    EXPECT_TRUE(getList().empty());
    /// The first one was only slow. It looks again and finds nothing to do.
    EXPECT_FALSE(finish(*cleaning));
    EXPECT_FALSE(begin(cleaning->records.at(0).garbage));
    EXPECT_TRUE(getList().empty());
    EXPECT_TRUE(find().garbage.empty());
}

TEST_F(SharedMergeTreeCleaningTest, ReferencedPartIsRetired)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    const auto referrer = AttemptID{String(32, 'e'), 'm', 1}.toString();
    addReference(b, referrer);

    const auto cleaning = begin(find().garbage.at(0));
    ASSERT_TRUE(cleaning);
    EXPECT_EQ(uidsOf(cleaning->records.at(0).unreferenced), (UIDs{a.uid}));
    EXPECT_EQ(uidsOf(cleaning->records.at(0).referenced), (UIDs{b.uid}));
    EXPECT_EQ(getList(), (UIDs{a.uid}));
    EXPECT_TRUE(finish(*cleaning));
    EXPECT_FALSE(zk->exists(table.logPath(3)));
    EXPECT_EQ(parseRecord<Retired>(zk->get(table.retiredPath(b.uid))).name, b.name);
    EXPECT_TRUE(find().garbage.empty());

    zk->remove(table.referencesPath(b.uid) + "/" + referrer);
    const auto found = find();
    ASSERT_EQ(sequencesOf(found.garbage), (Numbers{-1}));
    const auto last = begin(found.garbage[0]);
    ASSERT_TRUE(last);
    EXPECT_EQ(getList(), (UIDs{b.uid}));
    EXPECT_TRUE(finish(*last));
    EXPECT_FALSE(zk->exists(table.retiredPath(b.uid)));
    EXPECT_TRUE(getList().empty());
}

TEST_F(SharedMergeTreeCleaningTest, TwoCleanersDivideAgain)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    const auto c = insert(3);
    const auto d = insert(4);
    merge({c, d}, "all_3_4_1");
    insert(5);
    setPositions(7);
    const auto referrer = AttemptID{String(32, 'e'), 'm', 1}.toString();
    addReference(b, referrer);
    const auto found = find();
    ASSERT_EQ(sequencesOf(found.garbage), (Numbers{3, 6}));

    /// The other one takes both entries after the first has seen the reference, and before it writes.
    std::optional<CleaningPlan> other;
    hooked->before_write = [&]
    {
        zk->remove(table.referencesPath(b.uid) + "/" + referrer);
        ASSERT_TRUE(begin(found.garbage[1]));
        other = begin(found.garbage[0]);
    };
    const auto cleaning = begin(found.garbage[0]);
    ASSERT_TRUE(cleaning && other);
    EXPECT_EQ(uidsOf(cleaning->records.at(0).unreferenced), (UIDs{a.uid, b.uid}));
    EXPECT_EQ(getList(), (UIDs{c.uid, d.uid, a.uid, b.uid}));

    /// What the other one is deleting stays in the list.
    EXPECT_TRUE(finish(*cleaning));
    EXPECT_EQ(getList(), (UIDs{c.uid, d.uid}));
    EXPECT_FALSE(zk->exists(table.retiredPath(b.uid)));
    EXPECT_FALSE(finish(*other));
    EXPECT_FALSE(begin(found.garbage[0]));
    EXPECT_EQ(getList(), (UIDs{c.uid, d.uid}));
}

TEST_F(SharedMergeTreeCleaningTest, OldDivisionCannotFinish)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    const auto referrer = AttemptID{String(32, 'e'), 'm', 1}.toString();
    addReference(b, referrer);
    const auto garbage = find().garbage.at(0);
    const auto slow = begin(garbage);
    ASSERT_TRUE(slow);

    /// The other one deletes the second part now, so it must not get a `retired` record.
    zk->remove(table.referencesPath(b.uid) + "/" + referrer);
    const auto fast = begin(garbage);
    ASSERT_TRUE(fast);
    EXPECT_EQ(uidsOf(fast->records.at(0).unreferenced), (UIDs{a.uid, b.uid}));
    EXPECT_FALSE(finish(*slow));
    EXPECT_TRUE(zk->exists(table.logPath(3)));
    EXPECT_FALSE(zk->exists(table.retiredPath(b.uid)));
    EXPECT_EQ(getList(), (UIDs{a.uid, b.uid}));
    EXPECT_TRUE(finish(*fast));
    EXPECT_TRUE(getList().empty());
}

TEST_F(SharedMergeTreeCleaningTest, SlowCleanerListsNothingWithoutRecord)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    const auto garbage = find().garbage.at(0);
    hooked->before_write = [&] { zk->remove(table.logPath(3)); };
    EXPECT_FALSE(begin(garbage));
    EXPECT_TRUE(getList().empty());
}

TEST_F(SharedMergeTreeCleaningTest, UseOfDeletedPartIsDamage)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    const auto garbage = find().garbage.at(0);
    ASSERT_TRUE(begin(garbage));

    setPosition(second, 4, {3});
    EXPECT_EQ(errorOf([&] { find(); }), ErrorCodes::CORRUPTED_DATA);
    setPosition(second, 4);
    addReference(a, AttemptID{String(32, 'e'), 'm', 1}.toString());
    EXPECT_EQ(errorOf([&] { begin(garbage); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(getList(), (UIDs{a.uid, b.uid}));
}

TEST_F(SharedMergeTreeCleaningTest, AnotherTableAtPath)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    const auto garbage = find().garbage.at(0);
    const auto cleaning = begin(garbage);
    ASSERT_TRUE(cleaning);

    /// The names of the entries begin again there, and the versions too.
    ++first.joined.marker_czxid;
    EXPECT_EQ(errorOf([&] { find(); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_EQ(errorOf([&] { begin(garbage); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_EQ(errorOf([&] { finish(*cleaning); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_EQ(errorOf([&] { table.removeEntries(*zk, first.joined, {1}); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_TRUE(zk->exists(table.logPath(1)));
    EXPECT_TRUE(zk->exists(table.logPath(3)));
}

TEST_F(SharedMergeTreeCleaningTest, DropDuringBegin)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(4);
    const auto garbage = find().garbage.at(0);
    hooked->before_write = [&] { zk->remove(table.markerPath()); };
    EXPECT_EQ(errorOf([&] { begin(garbage); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_TRUE(getList().empty());
}

TEST_F(SharedMergeTreeCleaningTest, OwnerGoesAfterTheLastPartThatUsesIt)
{
    /// Like two mutations one after the other: the second part uses the object of the first one, and so does the third.
    const auto a = insert(1);
    auto b = insert(2);
    b.deps.push_back({a.uid, marker.incarnation, a.own_blobs, a.own_bytes});
    const auto last = AttemptID{String(32, 'e'), 'm', 1}.toString();
    addReference(a, b.uid);
    addReference(a, last);
    merge({a}, "all_1_1_1");
    merge({b}, "all_2_2_1");
    insert(5);
    setPositions(5);

    auto clean_all = [&]
    {
        size_t count = 0;
        /// Unlike `find`, it does not forget what was seen before.
        const auto found = table.findGarbage(*zk, first.joined, 1000, holding);
        for (const auto & garbage : found.garbage)
        {
            const auto cleaning = begin(garbage);
            EXPECT_TRUE(cleaning && finish(*cleaning));
            ++count;
        }
        return count;
    };
    EXPECT_EQ(clean_all(), 2);
    EXPECT_TRUE(zk->exists(table.retiredPath(a.uid)));
    EXPECT_EQ(zk->getChildren(table.referencesPath(a.uid)), Strings{last});
    /// It is remembered and not read again, and waiting for it does not keep the cleaner busy.
    EXPECT_EQ(clean_all(), 0);
    EXPECT_TRUE(holding.referenced.contains(a.uid));

    zk->remove(table.referencePath(a.uid, last));
    EXPECT_EQ(clean_all(), 0);
    holding.referenced.erase(a.uid);
    EXPECT_EQ(clean_all(), 1);
    EXPECT_FALSE(zk->exists(table.retiredPath(a.uid)));
    EXPECT_FALSE(zk->exists(table.referencesPath(a.uid)));
    EXPECT_TRUE(getList().empty());
}

TEST_F(SharedMergeTreeCleaningTest, MissingReferenceStopsCleaning)
{
    const auto a = insert(1);
    auto b = insert(2);
    b.deps.push_back({a.uid, marker.incarnation, a.own_blobs, a.own_bytes});
    const auto sequence = merge({b}, "all_2_2_1");
    insert(4);
    setPositions(sequence + 1);

    /// Somebody could have deleted the object of the first part while the second one was in use.
    EXPECT_EQ(errorOf([&] { begin(find().garbage.at(0)); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_TRUE(getList().empty());

    /// It is not damage if another cleaner has finished the entry meanwhile.
    addReference(a, b.uid);
    const auto garbage = find().garbage.at(0);
    const auto other = begin(garbage);
    ASSERT_TRUE(other && finish(*other));
    EXPECT_FALSE(zk->exists(table.referencePath(a.uid, b.uid)));
    EXPECT_FALSE(begin(garbage));
}

TEST_F(SharedMergeTreeCleaningTest, BatchFinishesOnlyWhatIsGone)
{
    const auto a = insert(1);
    const auto b = insert(2);
    auto c = insert(3);
    c.deps.push_back({b.uid, marker.incarnation, b.own_blobs, b.own_bytes});
    addReference(b, c.uid);
    const auto d = insert(4);
    merge({a, b}, "all_1_2_1");
    merge({c}, "all_3_3_1");
    merge({d}, "all_4_4_1");
    insert(5);
    setPositions(8);
    const auto found = find();
    ASSERT_EQ(sequencesOf(found.garbage), (Numbers{5, 6, 7}));

    auto writes = hooked->writes;
    auto plan = beginAll(found.garbage);
    EXPECT_EQ(hooked->writes, writes + 1);
    ASSERT_EQ(plan.records.size(), 3);
    EXPECT_EQ(uidsOf(plan.records[0].referenced), (UIDs{b.uid}));
    EXPECT_EQ(getList(), (UIDs{a.uid, c.uid, d.uid}));

    /// An object of the last record is left.
    plan.records.pop_back();
    writes = hooked->writes;
    EXPECT_TRUE(finish(plan));
    EXPECT_EQ(hooked->writes, writes + 1);
    EXPECT_FALSE(zk->exists(table.logPath(5)));
    EXPECT_FALSE(zk->exists(table.logPath(6)));
    EXPECT_TRUE(zk->exists(table.logPath(7)));
    EXPECT_EQ(getList(), (UIDs{d.uid}));

    /// The reference has gone in the same write as the record of its owner has come.
    EXPECT_FALSE(zk->exists(table.referencePath(b.uid, c.uid)));
    const auto rest = find();
    ASSERT_EQ(sequencesOf(rest.garbage), (Numbers{7, -1}));
    plan = beginAll(rest.garbage);
    ASSERT_EQ(plan.records.size(), 2);
    EXPECT_EQ(getList(), (UIDs{d.uid, b.uid}));
    EXPECT_TRUE(finish(plan));
    EXPECT_TRUE(getList().empty());
    EXPECT_TRUE(zk->getChildren("/t/retired").empty());
}

TEST_F(SharedMergeTreeCleaningTest, FinishedRecordLeavesTheBatch)
{
    const auto a = insert(1);
    const auto b = insert(2);
    const auto c = insert(3);
    merge({a}, "all_1_1_1");
    merge({b}, "all_2_2_1");
    merge({c}, "all_3_3_1");
    insert(4);
    setPositions(7);
    const auto garbage = find().garbage;
    ASSERT_EQ(sequencesOf(garbage), (Numbers{4, 5, 6}));

    /// Before the first one writes, ...
    hooked->before_write = [&]
    {
        const auto other = begin(garbage[0]);
        ASSERT_TRUE(other && finish(*other));
    };
    const auto slow = beginAll(garbage);
    EXPECT_EQ(slow.finished_entries, (Numbers{4}));
    ASSERT_EQ(slow.records.size(), 2);
    EXPECT_EQ(getList(), (UIDs{b.uid, c.uid}));

    /// ... and while it deletes.
    const auto other = begin(garbage[2]);
    ASSERT_TRUE(other && finish(*other));
    EXPECT_FALSE(finish(slow));
    EXPECT_TRUE(zk->exists(table.logPath(5)));
    EXPECT_EQ(getList(), (UIDs{b.uid}));
    const auto again = beginAll(garbage);
    EXPECT_EQ(again.finished_entries, (Numbers{4, 6}));
    EXPECT_TRUE(finish(again));
    EXPECT_TRUE(getList().empty());
    EXPECT_TRUE(find().garbage.empty());
}

TEST_F(SharedMergeTreeCleaningTest, DamagedRecordStopsTheBatch)
{
    const auto a = insert(1);
    auto b = insert(2);
    b.deps.push_back({a.uid, marker.incarnation, a.own_blobs, a.own_bytes});
    const auto c = insert(3);
    merge({c}, "all_3_3_1");
    merge({b}, "all_2_2_1");
    merge({c}, "all_3_3_2");
    insert(4);
    setPositions(7);
    const auto garbage = find().garbage;
    ASSERT_EQ(garbage.size(), 3);

    const auto writes = hooked->writes;
    EXPECT_EQ(errorOf([&] { beginAll({garbage[0], garbage[1]}); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(errorOf([&] { beginAll({garbage[0], garbage[2]}); }), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(hooked->writes, writes);
    EXPECT_TRUE(getList().empty());
}

TEST_F(SharedMergeTreeCleaningTest, ListHasRoomForSomeOfTheBatch)
{
    const auto a = insert(1);
    const auto b = insert(2);
    const auto c = insert(3);
    const auto d = insert(4);
    merge({a, b}, "all_1_2_1");
    merge({c}, "all_3_3_1");
    merge({d}, "all_4_4_1");
    insert(5);
    setPositions(8);
    const auto garbage = find().garbage;
    ASSERT_EQ(garbage.size(), 3);
    auto fill = [&](size_t size)
    {
        UIDs uids;
        for (size_t i = 0; i < size; ++i)
            uids.push_back(AttemptID{String(32, 'e'), 'i', i}.toString());
        setList(uids);
    };

    fill(998);
    EXPECT_EQ(beginAll(garbage).records.size(), 1);
    EXPECT_EQ(getList().size(), 1000);

    /// The first one goes even if it does not fit, otherwise a large one would never go.
    fill(1000);
    EXPECT_EQ(beginAll(garbage).records.size(), 1);
    EXPECT_EQ(getList().size(), 1002);
    EXPECT_EQ(sequencesOf(find().garbage), (Numbers{5}));

    fill(1001);
    EXPECT_TRUE(beginAll(garbage).records.empty());
    EXPECT_EQ(getList().size(), 1001);

    /// It was begun while its second part had a reference.
    auto uids = getList();
    uids.push_back(a.uid);
    setList(uids);
    EXPECT_EQ(sequencesOf(find().garbage), (Numbers{5}));
    EXPECT_EQ(beginAll(garbage).records.size(), 1);
    EXPECT_EQ(getList().size(), 1003);
}

TEST_F(SharedMergeTreeCleaningTest, OrphanIsOnlyWhatNobodyCanOwn)
{
    auto uid_of = [](const Member & member, char kind, UInt64 counter) { return AttemptID{member.owner.epoch, kind, counter}.toString(); };
    auto set_marks = [&](const Member & member, Resolved resolved)
    {
        Position position;
        position.resolved = resolved;
        zk->set(table.positionPath(member.owner.epoch), serializeRecord(position));
    };
    SharedMergeTreeKeeper::UIDs live;
    auto find_orphans = [&](const Strings & candidates)
    {
        const auto found = table.findOrphans(*zk, first.joined, {candidates.begin(), candidates.end()}, [&] { return live; });
        EXPECT_EQ(found.session_id, zk->getClientID());
        return std::pair{std::set<String>(found.uids.begin(), found.uids.end()), std::set<String>(found.unknown.begin(), found.unknown.end())};
    };
    using Set = std::set<String>;

    /// The marks count for each kind alone, in the order `i`, `u`, `m`, `c`.
    set_marks(first, {100, 0, 3, 0});
    const Strings unowned{uid_of(first, 'i', 99), uid_of(first, 'i', 100), uid_of(first, 'm', 2), uid_of(first, 'm', 3), uid_of(first, 'u', 0), uid_of(first, 'c', 0)};
    EXPECT_EQ(find_orphans(unowned), std::pair(Set{uid_of(first, 'i', 99), uid_of(first, 'm', 2)}, Set{}));

    /// An open epoch protects what is above its marks, and a closed one nothing.
    const auto other = uid_of(second, 'i', 7);
    EXPECT_EQ(find_orphans({other}).first, Set{});
    closeEpoch(second);
    EXPECT_EQ(find_orphans({other}).first, Set{other});
    /// The same if the proof has moved into the list.
    zk->remove("/t/closed_epochs/" + second.owner.epoch);
    EXPECT_EQ(find_orphans({other}), std::pair(Set{}, Set{other}));
    auto closed = parseRecord<ClosedEpochs>(zk->get("/t/closed_epochs"));
    closed.epochs.push_back(second.owner.epoch);
    zk->set("/t/closed_epochs", serializeRecord(closed));
    EXPECT_EQ(find_orphans({other}).first, Set{other});

    /// Each place that can name an owner.
    const auto part = insert(1);
    zk->create(table.partsPath() + "/" + part.name, serializeRecord(makePart(part.name, part.uid)), zkutil::CreateMode::Persistent);
    EXPECT_EQ(errorOf([&] { find_orphans({part.uid}); }), ErrorCodes::CORRUPTED_DATA);
    live.insert(part.uid);
    EXPECT_EQ(find_orphans({part.uid}).first, Set{});
    live.clear();
    zk->remove(table.partsPath() + "/" + part.name);
    EXPECT_EQ(find_orphans({part.uid}).first, Set{part.uid});
    zk->create(table.detachedPath() + "/" + part.uid, "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(find_orphans({part.uid}).first, Set{});
    zk->remove(table.detachedPath() + "/" + part.uid);
    const auto entry = table.logPath(merge({part}, "all_1_1_1"));
    EXPECT_EQ(find_orphans({part.uid}).first, Set{});
    zk->remove(entry);
    zk->create(table.retiredPath(part.uid), "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(find_orphans({part.uid}).first, Set{});
    zk->remove(table.retiredPath(part.uid));

    /// A clone that uses the objects of an owner without a record is damage.
    auto clone = makePart("all_2_2_0", part.uid);
    clone.uid = uid_of(second, 'c', 1);
    clone.deps.push_back({part.uid, marker.incarnation, part.own_blobs, part.own_bytes});
    clone.own_blobs = 0;
    clone.own_bytes = 0;
    for (const auto & path : {table.partsPath() + "/" + clone.name, table.detachedPath() + "/" + clone.uid})
    {
        zk->create(path, serializeRecord(clone), zkutil::CreateMode::Persistent);
        EXPECT_EQ(errorOf([&] { find_orphans({part.uid}); }), ErrorCodes::CORRUPTED_DATA);
        zk->remove(path);
    }

    /// A reference without a record of its owner is damage.
    addReference(part, other);
    EXPECT_EQ(errorOf([&] { find_orphans({part.uid}); }), ErrorCodes::CORRUPTED_DATA);
    zk->remove(table.referencesPath(part.uid) + "/" + other);
    EXPECT_EQ(find_orphans({part.uid}).first, Set{part.uid});

    /// A drop at the same time removes records.
    EXPECT_EQ(errorOf([&]
    {
        table.findOrphans(*zk, first.joined, {part.uid}, [&]
        {
            zk->remove(table.markerPath());
            return live;
        });
    }), ErrorCodes::TABLE_IS_READ_ONLY);
}

TEST_F(SharedMergeTreeCleaningTest, MergeWithoutRowsOwnsNothing)
{
    const auto part = insert(1);
    /// No row was left, for example after a TTL. If the server is killed before it deletes what it has written for the new part, only
    /// the `id` of the entry names the uid.
    auto entry = makeEntry("merge", 'm');
    entry.removed = {part};
    append(entry);
    closeEpoch(first);
    const auto found = table.findOrphans(*zk, second.joined, {part.uid, entry.id}, [] { return SharedMergeTreeKeeper::UIDs{}; });
    EXPECT_EQ(found.uids, SharedMergeTreeKeeper::UIDs{entry.id});
}

TEST_F(SharedMergeTreeCleaningTest, FeatureStopsSweep)
{
    const auto uid = insert(1).uid;
    auto find_orphans = [&] { return table.findOrphans(*zk, first.joined, {uid}, [] { return SharedMergeTreeKeeper::UIDs{}; }).uids; };
    closeEpoch(first);
    EXPECT_EQ(find_orphans().size(), 1);

    const auto format = zk->get("/t/format");
    zk->set("/t/format", format + "feature: recovery\n");
    EXPECT_EQ(find_orphans().size(), 1);
    EXPECT_FALSE(table.readSweepTimes(*zk, first.joined).feature_without_sweep);

    /// The parts of the recovered table use the objects of this one.
    zk->create("/t/replaced", "format version: 1\ngeneration: 1\n", zkutil::CreateMode::Persistent);
    EXPECT_EQ(errorOf([&] { find_orphans(); }), ErrorCodes::TABLE_IS_READ_ONLY);
    zk->remove("/t/replaced");
    EXPECT_EQ(find_orphans().size(), 1);

    /// The records of patch parts are where all the others are.
    for (const auto * features : {"feature: lightweight updates\n", "feature: lightweight updates\nfeature: recovery\n"})
    {
        zk->set("/t/format", format + features);
        EXPECT_EQ(find_orphans().size(), 1);
        EXPECT_FALSE(table.readSweepTimes(*zk, first.joined).feature_without_sweep);
    }

    /// A newer server can keep objects for reasons that this one does not know.
    zk->set("/t/format", format + "feature: future\n");
    EXPECT_NE(errorOf([&] { find_orphans(); }), 0);
    EXPECT_NE(errorOf([&] { table.readSweepTimes(*zk, first.joined); }), 0);
    Format future;
    future.features = {String(Format::recovery), "future"};
    EXPECT_EQ(SharedMergeTreeKeeper::findFeatureWithoutSweep(future), "future");
}

TEST_F(SharedMergeTreeCleaningTest, TimesOfSweep)
{
    auto write = [&](const String & error, const std::optional<SharedMergeTreeKeeper::Sweep> & sweep)
    {
        table.writeLastCleaning(*zk, first.joined, "r1", 10, error, sweep);
    };
    auto read = [&] { return parseRecord<LastCleaning>(zk->get("/t/last_cleaning")); };
    EXPECT_FALSE(table.readSweepTimes(*zk, first.joined).swept);
    write("", {});
    EXPECT_FALSE(table.readSweepTimes(*zk, first.joined).swept);

    /// A round without a sweep keeps the result of the last one, whether it was a good one or not.
    write("", SharedMergeTreeKeeper::Sweep{5, "too many"});
    for (const auto * error : {"", "error", ""})
    {
        write(error, {});
        EXPECT_EQ(table.readSweepTimes(*zk, first.joined).swept, 5);
        EXPECT_EQ(read().sweep_error, "too many");
        EXPECT_TRUE(table.readSweepTimes(*zk, first.joined).has_error);
    }
    write("error", SharedMergeTreeKeeper::Sweep{6, ""});
    EXPECT_EQ(read().swept, 6);
    EXPECT_FALSE(read().sweep_error);
    EXPECT_EQ(read().error, "error");
    EXPECT_FALSE(table.readSweepTimes(*zk, first.joined).has_error);

    Coordination::Stat stat;
    zk->get(table.positionPath(second.owner.epoch), &stat);
    EXPECT_GE(table.readSweepTimes(*zk, first.joined).last_change, stat.mtime / 1000);

    zk->remove(table.markerPath());
    EXPECT_EQ(errorOf([&] { table.readSweepTimes(*zk, first.joined); }), ErrorCodes::TABLE_IS_READ_ONLY);
}

TEST_F(SharedMergeTreeCleaningTest, RemoveEmptyEntries)
{
    for (Int64 i = 1; i <= 250; ++i)
        insert(i);
    setPositions(250);
    EXPECT_EQ(find(20).empty_entries.size(), 20);
    auto entries = find().empty_entries;
    ASSERT_EQ(entries.size(), 250);

    /// Another cleaner was faster with some of them.
    for (Int64 sequence : {0, 7, 99, 100, 249})
        zk->remove(table.logPath(sequence));
    table.removeEntries(*zk, first.joined, entries);
    EXPECT_EQ(zk->getChildren(table.logPath()), Strings{"log-0000000250"});
    EXPECT_TRUE(find().empty_entries.empty());
}

TEST_F(SharedMergeTreeCleaningTest, NothingNewWhileListIsLong)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    const auto c = insert(3);
    const auto d = insert(4);
    merge({c, d}, "all_3_4_1");
    insert(5);
    setPositions(7);
    ASSERT_TRUE(begin(find().garbage.at(1)));
    /// What has begun comes first.
    EXPECT_EQ(sequencesOf(find().garbage), (Numbers{6, 3}));

    auto uids = getList();
    for (UInt64 i = 0; i < 1000; ++i)
        uids.push_back(AttemptID{String(32, 'e'), 'i', i}.toString());
    setList(uids);
    EXPECT_EQ(sequencesOf(find().garbage), (Numbers{6}));
}

class SharedMergeTreeRecoverableCleaningTest : public SharedMergeTreeCleaningTest
{
protected:
    /// The joins of both replicas are entries, too, so the first insert has the number 3.
    SharedMergeTreeRecoverableCleaningTest() : SharedMergeTreeCleaningTest(/*has_recovery=*/ true) { }

    void setRecovery(Int64 position) const
    {
        zk->set(table.recoveryPath(), serializeRecord(Recovery{1, "on", position, String(32, '9') + "-f0", {}}));
    }
};

/// Otherwise the newest state in the object storage could name objects that are gone.
TEST_F(SharedMergeTreeRecoverableCleaningTest, NothingAboveTheRecoveryPosition)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(6);
    EXPECT_TRUE(find().garbage.empty());
    setRecovery(4);
    EXPECT_TRUE(find().garbage.empty());
    setRecovery(5);
    EXPECT_EQ(sequencesOf(find().garbage), (Numbers{5}));
}

TEST_F(SharedMergeTreeRecoverableCleaningTest, NothingIsDeletedAfterReplacement)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    const auto c = insert(3);
    const auto d = insert(4);
    merge({c, d}, "all_3_4_1");
    insert(5);
    setPositions(9);
    setRecovery(9);

    const auto found = find();
    ASSERT_EQ(sequencesOf(found.garbage), (Numbers{5, 8}));
    const auto begun = begin(found.garbage[0]);
    ASSERT_TRUE(begun);
    const auto list = getList();
    const auto entries = zk->getChildren(table.logPath()).size();

    zk->create(table.replacedPath(), "", zkutil::CreateMode::Persistent);
    /// Its parts are in the list already, so nothing would be written before the objects are deleted.
    EXPECT_EQ(errorOf([&] { begin(found.garbage[0]); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_EQ(errorOf([&] { begin(found.garbage[1]); }), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_THROW(finish(*begun), Coordination::Exception);
    EXPECT_THROW(table.removeEntries(*zk, first.joined, found.empty_entries), Coordination::Exception);
    EXPECT_EQ(getList(), list);
    EXPECT_EQ(zk->getChildren(table.logPath()).size(), entries);
}

TEST_F(SharedMergeTreeRecoverableCleaningTest, EpochsAndRangesStayAfterReplacement)
{
    const String proofs = "/t/closed_epochs";
    setVoidRanges("all", {{0, 3}});
    const auto numbers = zk->get(table.blockNumbersPath("all"));
    for (size_t i = 0; i < 150; ++i)
        zk->create(proofs + "/" + fmt::format("{:032x}", 1000 + i), serializeRecord(ClosedEpoch{1, {}}), zkutil::CreateMode::Persistent);
    zk->remove(table.activePath(second.owner.epoch));
    const auto inactive = table.findInactiveEpochs(*zk, first.joined, 100);
    ASSERT_EQ(inactive.size(), 1);
    const auto entries = zk->getChildren(table.logPath()).size();
    const auto closed = zk->getChildren(proofs).size();

    zk->create(table.replacedPath(), "", zkutil::CreateMode::Persistent);
    EXPECT_THROW(table.closeInactiveEpoch(*zk, first.joined, inactive.front(), makeClose(second)), Coordination::Exception);
    EXPECT_THROW(table.compactClosedEpochs(*zk, first.joined), Coordination::Exception);
    EXPECT_THROW(table.removeVoidRanges(*zk, first.joined), Coordination::Exception);
    EXPECT_EQ(table.getEpochStatus(*zk, second.joined), SharedMergeTreeKeeper::EpochStatus::Open);
    EXPECT_EQ(zk->getChildren(proofs).size(), closed);
    EXPECT_EQ(zk->get(table.blockNumbersPath("all")), numbers);
    EXPECT_EQ(zk->getChildren(table.logPath()).size(), entries);
}

TEST_F(SharedMergeTreeRecoverableCleaningTest, RecoveryLog)
{
    for (size_t i = 1; i <= 10; ++i)
        insert(i);
    setRecovery(0);
    const auto czxid = first.joined.marker_czxid;
    const auto last = static_cast<Int64>(zk->getChildren(table.logPath()).size()) - 1;
    auto get_size = [&](Int64 number) { return zk->get(table.logPath(number)).size(); };

    const auto read = table.readRecoveryLog(*zk, czxid, 1 << 20);
    ASSERT_EQ(read.entries.size(), last);
    for (Int64 i = 0; i < last; ++i)
    {
        EXPECT_EQ(read.entries[i].number, i + 1);
        EXPECT_EQ(read.entries[i].text, zk->get(table.logPath(i + 1)));
    }

    /// At least one, also if it is larger than the limit.
    EXPECT_EQ(table.readRecoveryLog(*zk, czxid, 1).entries.size(), 1);
    EXPECT_EQ(table.readRecoveryLog(*zk, czxid, get_size(1) + get_size(2)).entries.size(), 2);
    EXPECT_EQ(table.readRecoveryLog(*zk, czxid, get_size(1) + get_size(2) + get_size(3) - 1).entries.size(), 2);
    EXPECT_EQ(table.readRecoveryLog(*zk, czxid, 1, /*last_entry=*/ 7).entries.size(), 7);
    EXPECT_EQ(table.readRecoveryLog(*zk, czxid, 1, /*last_entry=*/ last + 5).entries.size(), last);
    EXPECT_EQ(errorOf([&] { table.readRecoveryLog(*zk, czxid + 1, 1); }), ErrorCodes::TABLE_IS_READ_ONLY);

    /// Whatever the caller expects, the entries are right, and all are there that the caller knows.
    auto expect = [&](Int64 position, Int64 last_entry)
    {
        const SharedMergeTreeKeeper::ExpectedRecoveryLog expected{.position = position, .last_entry = last_entry};
        const auto found = table.readRecoveryLog(*zk, czxid, 1 << 20, {}, SharedMergeTreeKeeper::LogOf::Table, expected);
        ASSERT_LE(found.entries.size(), read.entries.size()) << position << " " << last_entry;
        EXPECT_GE(found.entries.size(), last_entry ? std::min(last_entry, last) : last) << position << " " << last_entry;
        /// With the right position, not one more.
        if (!position && last_entry)
            EXPECT_EQ(found.entries.size(), std::min(last_entry, last)) << last_entry;
        for (size_t i = 0; i < found.entries.size(); ++i)
        {
            EXPECT_EQ(found.entries[i].number, read.entries[i].number);
            EXPECT_EQ(found.entries[i].text, read.entries[i].text);
        }
        EXPECT_EQ(found.version, read.version);
    };
    for (const auto & [position, last_entry] : std::vector<std::pair<Int64, Int64>>{
        {0, last}, {0, last - 3}, {0, last + 5}, {0, 0}, {2, last}, {last, last}, {last + 1, 1}, {0, 1000}})
        expect(position, last_entry);

    const auto id = parseRecord<LogEntry>(read.entries[2].text).id;
    /// A key of a later version can say something about the earlier position.
    auto with_key = read;
    with_key.recovery.extensions.emplace_back("x-about: the earlier position");
    EXPECT_TRUE(table.advanceRecovery(*zk, czxid, with_key, 3, id));
    /// Another replica with the same delta is too late.
    EXPECT_FALSE(table.advanceRecovery(*zk, czxid, read, 3, id));
    EXPECT_EQ(errorOf([&] { table.advanceRecovery(*zk, czxid, read, 0, id); }), ErrorCodes::CORRUPTED_DATA);
    const auto next = table.readRecoveryLog(*zk, czxid, 1);
    EXPECT_EQ(next.recovery.position, 3);
    EXPECT_EQ(next.recovery.id, id);
    EXPECT_TRUE(next.recovery.extensions.empty());
    ASSERT_EQ(next.entries.size(), 1);
    EXPECT_EQ(next.entries[0].number, 4);

    /// What comes before a lost entry is still there, unless somebody needs a later one.
    zk->remove(table.logPath(5));
    EXPECT_EQ(table.readRecoveryLog(*zk, czxid, 1 << 20).entries.size(), 1);
    EXPECT_EQ(errorOf([&] { table.readRecoveryLog(*zk, czxid, 1 << 20, /*last_entry=*/ 6); }), ErrorCodes::CORRUPTED_DATA);
}

TEST_F(SharedMergeTreeRecoverableCleaningTest, LostLogEntry)
{
    for (size_t i = 1; i <= 10; ++i)
        insert(i);
    setRecovery(3);
    const auto czxid = first.joined.marker_czxid;
    const auto last = static_cast<Int64>(zk->getChildren(table.logPath()).size()) - 1;
    auto get_time = [&](Int64 number)
    {
        Coordination::Stat stat;
        EXPECT_TRUE(zk->exists(table.logPath(number), &stat));
        return stat.ctime;
    };
    auto expect_found = [&](Int64 position, Int64 number)
    {
        const auto found = table.findEntryAfter(*zk, position);
        ASSERT_TRUE(found);
        EXPECT_EQ(found->number, number);
        EXPECT_EQ(found->time_ms, get_time(number));
    };

    expect_found(3, 4);
    EXPECT_FALSE(table.findEntryAfter(*zk, last));
    EXPECT_NO_THROW(table.checkHasEntryAfter(*zk, czxid, 3, last));

    zk->remove(table.logPath(4));
    zk->remove(table.logPath(5));
    expect_found(3, 6);
    EXPECT_THROW(table.readRecoveryLog(*zk, czxid, 1 << 20), LostLogEntryException);
    EXPECT_THROW(table.checkHasEntryAfter(*zk, czxid, 3, last), LostLogEntryException);
    /// Somebody has written a delta meanwhile, or the table is another one.
    EXPECT_NO_THROW(table.checkHasEntryAfter(*zk, czxid, 4, last));
    EXPECT_NO_THROW(table.checkHasEntryAfter(*zk, czxid + 1, 3, last));
    /// The table has stopped.
    table.setReplaced(*zk, czxid, 1);
    EXPECT_NO_THROW(table.checkHasEntryAfter(*zk, czxid, 3, last));
    /// Somebody is removing the table.
    zk->removeRecursive(table.logPath());
    EXPECT_FALSE(table.findEntryAfter(*zk, 3));
}

TEST_F(SharedMergeTreeRecoverableCleaningTest, NothingIsWrittenAfterReplacement)
{
    insert(1);
    setRecovery(0);
    const auto czxid = first.joined.marker_czxid;
    const auto read = table.readRecoveryLog(*zk, czxid, 1 << 20);
    ASSERT_FALSE(read.is_replaced);
    ASSERT_FALSE(read.entries.empty());

    /// A request that comes late must not stop another generation.
    table.setReplaced(*zk, czxid, 2);
    EXPECT_FALSE(zk->exists(table.replacedPath()));
    table.setReplaced(*zk, czxid, 1);
    table.setReplaced(*zk, czxid, 1);
    EXPECT_EQ(parseRecord<Replaced>(zk->get(table.replacedPath())).generation, 1);

    const auto after = table.readRecoveryLog(*zk, czxid, 1 << 20);
    EXPECT_TRUE(after.is_replaced);
    EXPECT_TRUE(after.entries.empty());
    EXPECT_THROW(table.advanceRecovery(*zk, czxid, read, 1, read.entries.front().number == 1 ? String(32, '8') + "-f0" : ""), Coordination::Exception);
    EXPECT_EQ(after.recovery.position, 0);
}

/// The node appears after the last look, and before the write.
TEST_F(SharedMergeTreeRecoverableCleaningTest, ReplacementBeforeAnnouncement)
{
    const auto a = insert(1);
    const auto b = insert(2);
    merge({a, b}, "all_1_2_1");
    insert(3);
    setPositions(6);
    setRecovery(6);

    const auto found = find();
    ASSERT_EQ(found.garbage.size(), 1);
    hooked->before_write = [&] { zk->create(table.replacedPath(), "", zkutil::CreateMode::Persistent); };
    EXPECT_THROW(begin(found.garbage[0]), Coordination::Exception);
    EXPECT_TRUE(getList().empty());
}

/// What `system.shared_merge_tree_garbage` shows.
TEST_F(SharedMergeTreeCleaningTest, StatesOfGarbage)
{
    using Reader = SharedMergeTreeGarbageReader;
    using State = Reader::State;
    constexpr Int64 hour = 3600 * 1000;

    const auto kept_by_other = insert(1);
    const auto plain = insert(2);
    const auto merged = merge({kept_by_other, plain}, "all_1_2_1");
    auto drop = makeEntry("drop", 'f');
    drop.void_ranges.emplace_back().partition = "all";
    drop.void_ranges.back().last = 100;
    drop.removed.push_back(insert(3));
    const auto dropped = append(drop);
    addReference(kept_by_other, String(32, 'f') + "-c0");

    auto read = [&](Reader::Lifetimes lifetimes)
    {
        auto joined = std::make_shared<SharedMergeTreeSession::Joined>();
        joined->keeper = zk;
        joined->table = std::make_shared<const SharedMergeTreeKeeper>(marker, registry, /*has_recovery_=*/ false);
        joined->epoch = first.joined;
        Reader reader(joined, lifetimes);
        Reader::Rows result;
        while (auto rows = reader.readBatch())
            result.insert(result.end(), rows->begin(), rows->end());
        return result;
    };
    auto states = [](const Reader::Rows & rows)
    {
        VectorWithMemoryTracking<State> result;
        for (const auto & row : rows)
            result.push_back(row.state);
        return result;
    };
    using States = VectorWithMemoryTracking<State>;

    /// One replica has not passed the second entry, and the other one still reads the parts of the first.
    setPosition(first, dropped, {merged});
    setPosition(second, merged);
    auto rows = read({0, 0});
    ASSERT_EQ(rows.size(), 3);
    EXPECT_EQ(states(rows), (States{State::WaitsForReplicas, State::WaitsForReplicas, State::WaitsForReplicas}));
    EXPECT_EQ(rows[0].waits_for, Strings{"r1"});
    EXPECT_EQ(rows[2].waits_for, Strings{"r2"});
    EXPECT_EQ(rows[0].entry, merged);
    EXPECT_EQ(rows[0].part.uid, kept_by_other.uid);
    EXPECT_EQ(rows[0].references, 1);

    setPositions(dropped);
    EXPECT_EQ(states(read({0, 0})), (States{State::WaitsForReferences, State::Ready, State::Ready}));

    /// Dropped parts have the longer one of both times.
    rows = read({0, hour});
    EXPECT_EQ(states(rows), (States{State::WaitsForReferences, State::Ready, State::WaitsForAge}));
    EXPECT_EQ(rows[2].ready_time, rows[2].remove_time + hour);
    rows = read({2 * hour, hour});
    EXPECT_EQ(states(rows), (States{State::WaitsForReferences, State::WaitsForAge, State::WaitsForAge}));
    EXPECT_EQ(rows[2].ready_time, rows[2].remove_time + 2 * hour);

    Cleaning cleaning;
    cleaning.uids.push_back(plain.uid);
    zk->set(table.cleaningPath(), serializeRecord(cleaning));
    EXPECT_EQ(states(read({hour, hour})), (States{State::WaitsForReferences, State::Deleting, State::WaitsForAge}));

    /// The entry of a `retired` record is gone, so nothing but the references counts.
    Retired retired;
    static_cast<RemovedPart &>(retired) = kept_by_other;
    zk->create(table.retiredPath(retired.uid), serializeRecord(retired), zkutil::CreateMode::Persistent);
    zk->remove(table.logPath(merged));
    zk->set(table.cleaningPath(), serializeRecord(Cleaning{}));
    setPosition(second, -1);
    rows = read({hour, hour});
    EXPECT_EQ(states(rows), (States{State::WaitsForReplicas, State::WaitsForReferences}));
    EXPECT_FALSE(rows[1].entry);
    EXPECT_FALSE(rows[1].ready_time);

    /// Damage of one record does not hide the others.
    zk->set(table.positionPath(second.owner.epoch), "x");
    rows = read({0, 0});
    EXPECT_EQ(states(rows), (States{State::WaitsForReplicas, State::WaitsForReferences}));
    EXPECT_EQ(rows[0].waits_for, Strings{"r2"});
    EXPECT_NE(rows[0].exception.find(table.positionPath(second.owner.epoch)), String::npos);
    zk->set(table.logPath(dropped), "x");
    rows = read({0, 0});
    EXPECT_EQ(states(rows), (States{State::Unknown, State::WaitsForReferences}));
    EXPECT_EQ(rows[0].entry, dropped);
    EXPECT_NE(rows[0].exception.find(table.logPath(dropped)), String::npos);

    /// The path belongs to another table by now.
    ++first.joined.marker_czxid;
    EXPECT_THROW(read({0, 0}), Coordination::Exception);
}

}
}
