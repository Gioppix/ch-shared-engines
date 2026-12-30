#include <gtest/gtest.h>

#include <Storages/SharedMergeTree/SharedMergeTreeDroppedTable.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>
#include <functional>
#include <set>
#include <span>
#include <utility>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int METADATA_MISMATCH;
}

using namespace DB;
using namespace DB::SharedMergeTree;

namespace
{

/// Lets another client do something right before a certain request.
class KeeperWithHook : public Coordination::TestKeeper
{
public:
    using TestKeeper::TestKeeper;
    using TestKeeper::multi;

    void multi(const Coordination::Requests & requests, Coordination::MultiCallback callback) override
    {
        callHook(requests);
        TestKeeper::multi(requests, std::move(callback));
    }

    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        callHook(requests);
        TestKeeper::multi(requests, std::move(callback));
    }

    String hooked_path;
    std::function<void()> hook;

private:
    void callHook(std::span<const Coordination::RequestPtr> requests)
    {
        if (hook && std::ranges::any_of(requests, [&](const auto & request)
            { return dynamic_cast<const Coordination::GetRequest *>(request.get()) && request->getPath() == hooked_path; }))
            std::exchange(hook, {})();
    }
};

/// The nodes are written directly, as the last multi of a drop leaves them.
class SharedMergeTreeDroppedTableTest : public ::testing::Test
{
protected:
    using UIDs = SharedMergeTreeKeeper::UIDs;

    KeeperWithHook * impl = nullptr;
    zkutil::ZooKeeper::Ptr zk = [this]
    {
        auto keeper = std::make_unique<KeeperWithHook>(zkutil::ZooKeeperArgs{});
        impl = keeper.get();
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::unique_ptr<Coordination::IKeeper>(std::move(keeper)));
    }();
    RootID root = SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b'));
    const String incarnation = String(32, 'a');
    const String holder = String(32, 'c');
    RegistryEntry registry{"/tables/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1", incarnation, root.root_id, "s3", "https://example.com", "test", "data/", 16, {}};

    void SetUp() override { zk->create(node(), serializeRecord(registry), zkutil::CreateMode::Persistent); }

    String node() const { return "/smt/dropped_tables/" + incarnation; }

    SharedMergeTreeDroppedTable open() const
    {
        Coordination::Stat stat;
        const auto data = zk->get(node(), &stat);
        return SharedMergeTreeDroppedTable("/smt", root.root_id, incarnation, parseRecord<RegistryEntry>(data), stat);
    }

    static String uid(char digit, UInt64 counter) { return AttemptID{String(32, digit), 'i', counter}.toString(); }

    void addReference(const String & owner, const String & referrer, const String & content) const
    {
        zk->createIfNotExists("/smt/refs/" + owner, "");
        zk->create("/smt/refs/" + owner + "/" + referrer, content, zkutil::CreateMode::Persistent);
    }

    static String referenceOf(const String & referrer_incarnation)
    {
        return serializeRecord(Reference{referrer_incarnation, "/t", 1, 100, {}});
    }

    static bool nobodyHasGivenUp(const String &, bool) { return false; }

    std::set<String> findUnused(
        const UIDs & uids, const SharedMergeTreeDroppedTable::HasGivenUp & has_given_up = nobodyHasGivenUp,
        const std::optional<String> & last_incarnation = {}) const
    {
        const auto found = open().findUnused(*zk, uids, has_given_up, last_incarnation);
        return {found.begin(), found.end()};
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

}

TEST_F(SharedMergeTreeDroppedTableTest, OnlyACompletelyDroppedTable)
{
    const UIDs uids{uid('1', 0)};
    EXPECT_EQ(findUnused(uids), (std::set<String>{uid('1', 0)}));

    /// The drop has stopped in the middle, or the table lives: its records can still need the objects of others and the own ones.
    for (const auto & path : {registry.table_path + "/dropping-" + incarnation, registry.table_path + "/table-" + incarnation, "/smt/tables/" + incarnation})
    {
        zk->createAncestors(path);
        zk->create(path, "", zkutil::CreateMode::Persistent);
        EXPECT_EQ(errorOf([&] { findUnused(uids); }), ErrorCodes::CORRUPTED_DATA) << path;
        const auto table = open();
        const auto lease = table.takeLease(*zk, holder);
        ASSERT_TRUE(lease && lease->is_own);
        EXPECT_EQ(errorOf([&] { table.remove(*zk, *lease); }), ErrorCodes::CORRUPTED_DATA) << path;
        table.removeLease(*zk, *lease);
        zk->remove(path);
    }

    /// Another Keeper with the same bucket.
    zk->set("/smt/id", serializeRecord(RootID{String(32, 'd'), {}}));
    EXPECT_EQ(errorOf([&] { findUnused(uids); }), ErrorCodes::METADATA_MISMATCH);
    zk->set("/smt/id", serializeRecord(root));

    /// The node was removed, and another one is there.
    const auto table = open();
    zk->remove(node());
    zk->create(node(), serializeRecord(registry), zkutil::CreateMode::Persistent);
    EXPECT_EQ(errorOf([&] { table.findUnused(*zk, uids, nobodyHasGivenUp, {}); }), ErrorCodes::METADATA_MISMATCH);

    auto wrong = registry;
    wrong.incarnation = String(32, 'e');
    zk->set(node(), serializeRecord(wrong));
    EXPECT_EQ(errorOf([&] { open(); }), ErrorCodes::METADATA_MISMATCH);
}

TEST_F(SharedMergeTreeDroppedTableTest, ReferencesOfOthersKeepObjects)
{
    const auto free = uid('1', 0);
    const auto own = uid('1', 1);
    const auto shared = uid('1', 2);
    const auto both = uid('1', 3);
    const auto damaged = uid('1', 4);
    const auto empty = uid('1', 5);
    const String other(32, 'f');
    addReference(own, uid('1', 6), referenceOf(incarnation));
    addReference(shared, uid('2', 0), referenceOf(other));
    addReference(both, uid('1', 7), referenceOf(incarnation));
    addReference(both, uid('2', 1), referenceOf(other));
    addReference(damaged, uid('1', 8), "x");
    zk->create("/smt/refs/" + empty, "", zkutil::CreateMode::Persistent);

    const UIDs uids{free, own, shared, both, damaged, empty};
    EXPECT_EQ(findUnused(uids), (std::set<String>{free, own, empty}));
    /// The own references are released, all others stay.
    EXPECT_FALSE(zk->exists("/smt/refs/" + own));
    EXPECT_FALSE(zk->exists("/smt/refs/" + empty));
    EXPECT_EQ(zk->getChildren("/smt/refs/" + shared), Strings{uid('2', 0)});
    EXPECT_EQ(zk->getChildren("/smt/refs/" + both), Strings{uid('2', 1)});
    EXPECT_EQ(zk->getChildren("/smt/refs/" + damaged), Strings{uid('1', 8)});

    /// The other table does not need it any more.
    zk->remove("/smt/refs/" + shared + "/" + uid('2', 0));
    EXPECT_EQ(findUnused(uids), (std::set<String>{free, own, shared, empty}));
}

TEST_F(SharedMergeTreeDroppedTableTest, TableOfAnotherRoot)
{
    auto foreign = registry;
    foreign.root_id = String(32, 'd');
    zk->set(node(), serializeRecord(foreign));
    EXPECT_EQ(errorOf([&] { open(); }), ErrorCodes::METADATA_MISMATCH);
    foreign.foreign = 1;
    zk->set(node(), serializeRecord(foreign));
    EXPECT_EQ(findUnused({uid('1', 0)}), std::set<String>{uid('1', 0)});
}

TEST_F(SharedMergeTreeDroppedTableTest, ReferencesThatWereGivenUp)
{
    const String table(32, 'd');
    const String dropped(32, 'e');
    const String gone(32, 'f');
    zk->create("/smt/tables/" + table, "", zkutil::CreateMode::Persistent);
    zk->create("/smt/dropped_tables/" + dropped, "", zkutil::CreateMode::Persistent);
    addReference(uid('1', 0), uid('2', 0), referenceOf(table));
    addReference(uid('1', 1), uid('2', 1), referenceOf(dropped));
    addReference(uid('1', 2), uid('2', 2), referenceOf(gone));
    addReference(uid('1', 3), uid('2', 3), referenceOf(gone));
    addReference(uid('1', 3), uid('2', 4), referenceOf(table));

    const UIDs uids{uid('1', 0), uid('1', 1), uid('1', 2), uid('1', 3)};
    std::set<std::pair<String, bool>> asked;
    EXPECT_EQ(findUnused(uids, [&](const String & other, bool is_registered)
    {
        asked.emplace(other, is_registered);
        return other == gone;
    }), std::set<String>{uid('1', 2)});
    /// Nobody asks about a table that is in use, so it does not matter what is missing in the object storage.
    EXPECT_EQ(asked, (std::set<std::pair<String, bool>>{{dropped, true}, {gone, false}}));
    EXPECT_EQ(zk->getChildren("/smt/refs/" + uid('1', 3)), Strings{uid('2', 4)});
    EXPECT_EQ(findUnused(uids, [](const String &, bool) { return true; }), (std::set<String>{uid('1', 1), uid('1', 2)}));
}

TEST_F(SharedMergeTreeDroppedTableTest, OlderCopyOfKeeper)
{
    /// Another table goes on with this one, but this Keeper has never had it. So it does not have its references either.
    const String last(32, 'd');
    const auto own = uid('1', 0);
    addReference(own, uid('1', 1), referenceOf(incarnation));
    auto find = [&] { return findUnused({own, uid('1', 2)}, nobodyHasGivenUp, last); };
    EXPECT_EQ(errorOf(find), ErrorCodes::METADATA_MISMATCH);
    EXPECT_TRUE(zk->exists("/smt/refs/" + own + "/" + uid('1', 1)));

    for (const String list : {"/smt/tables/", "/smt/dropped_tables/"})
    {
        zk->create(list + last, "", zkutil::CreateMode::Persistent);
        EXPECT_EQ(find(), (std::set<String>{own, uid('1', 2)}));
        zk->remove(list + last);
        EXPECT_EQ(errorOf(find), ErrorCodes::METADATA_MISMATCH);
    }
    /// Nobody goes on with it, or it is the last one itself.
    EXPECT_EQ(findUnused({own}), std::set<String>{own});
    EXPECT_EQ(findUnused({own}, nobodyHasGivenUp, incarnation), std::set<String>{own});
}

TEST_F(SharedMergeTreeDroppedTableTest, RegisterOthers)
{
    auto other = registry;
    other.incarnation = String(32, 'e');
    other.foreign = 1;
    const auto table = open();
    for (size_t i = 0; i < 2; ++i)
        table.registerOthers(*zk, {other});
    EXPECT_EQ(zk->get("/smt/dropped_tables/" + other.incarnation), serializeRecord(other));

    zk->remove("/smt/dropped_tables/" + other.incarnation);
    zk->create("/smt/tables/" + other.incarnation, "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(errorOf([&] { table.registerOthers(*zk, {other}); }), ErrorCodes::METADATA_MISMATCH);
    zk->remove("/smt/tables/" + other.incarnation);
    zk->remove(node());
    EXPECT_NE(errorOf([&] { table.registerOthers(*zk, {other}); }), 0);
    EXPECT_FALSE(zk->exists("/smt/dropped_tables/" + other.incarnation));
}

TEST_F(SharedMergeTreeDroppedTableTest, ReferenceIsHandedOnMeanwhile)
{
    const auto owner = uid('1', 0);
    const auto refs = "/smt/refs/" + owner + "/";
    addReference(owner, uid('2', 0), referenceOf(String(32, 'e')));
    /// After the list of referrers was read, another table clones the part, and the first one drops it.
    impl->hooked_path = refs + uid('2', 0);
    impl->hook = [&]
    {
        zk->create(refs + uid('3', 0), referenceOf(String(32, 'f')), zkutil::CreateMode::Persistent);
        zk->remove(refs + uid('2', 0));
    };
    EXPECT_EQ(findUnused({owner}), std::set<String>{});
    EXPECT_FALSE(impl->hook) << "nothing has happened in between";
    EXPECT_EQ(findUnused({owner}), std::set<String>{});
    EXPECT_TRUE(zk->exists(refs + uid('3', 0)));
}

TEST_F(SharedMergeTreeDroppedTableTest, LeaseAndEnd)
{
    const auto table = open();
    const auto lease = table.takeLease(*zk, holder);
    ASSERT_TRUE(lease && lease->is_own);
    const auto other = table.takeLease(*zk, String(32, 'd'));
    ASSERT_TRUE(other);
    EXPECT_FALSE(other->is_own);
    EXPECT_EQ(other->czxid, lease->czxid);

    const auto renewed = table.renewLease(*zk, holder, *lease);
    ASSERT_TRUE(renewed && renewed->is_own);
    EXPECT_NE(renewed->czxid, lease->czxid);
    EXPECT_FALSE(table.renewLease(*zk, holder, *lease));
    table.removeLease(*zk, *lease);
    EXPECT_TRUE(zk->exists(node() + "/cleaner"));

    EXPECT_FALSE(table.remove(*zk, *lease));
    EXPECT_TRUE(zk->exists(node()));
    EXPECT_TRUE(table.remove(*zk, *renewed));
    EXPECT_FALSE(zk->exists(node()));
    EXPECT_TRUE(SharedMergeTreeDroppedTable::list(*zk, "/smt").empty());
}

TEST_F(SharedMergeTreeDroppedTableTest, EmptyParentsOfTheOwnPath)
{
    auto remove = [&](const String & path, const String & owned) { SharedMergeTreeDroppedTable::removeEmptyParents(*zk, path, owned); };

    zk->createAncestors("/a/u/b/s1");
    remove("/a/u/b/s1", "/a/u");
    EXPECT_FALSE(zk->exists("/a/u"));
    EXPECT_TRUE(zk->exists("/a"));

    /// An earlier try has ended after the first one.
    zk->createAncestors("/a/u/b");
    remove("/a/u/b/s1", "/a/u");
    EXPECT_FALSE(zk->exists("/a/u"));

    /// Another shard is still there.
    zk->createAncestors("/a/u/s2/x");
    remove("/a/u/s1", "/a/u");
    EXPECT_TRUE(zk->exists("/a/u/s2"));

    /// The path was written by hand, so nobody knows whom the parent belongs to.
    zk->createAncestors("/c/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1");
    remove("/c/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1", "/c/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1");
    remove("/c/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1", "/c/5f3a");
    remove("/c/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11/s1", "");
    EXPECT_TRUE(zk->exists("/c/5f3a7c1e-2b64-4d09-9e1a-7c0d2b8f6a11"));

    /// Somebody keeps a value there.
    zk->createAncestors("/d/u/b/s1");
    zk->set("/d/u", "theirs");
    remove("/d/u/b/s1", "/d/u");
    EXPECT_FALSE(zk->exists("/d/u/b"));
    EXPECT_EQ(zk->get("/d/u"), "theirs");

    remove("/gone/u/s1", "/gone/u");
}
