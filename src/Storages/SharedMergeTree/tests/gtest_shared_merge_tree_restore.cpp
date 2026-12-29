#include <Storages/SharedMergeTree/PartRecord.h>
#include <Storages/SharedMergeTree/RecoveredTree.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Common/Exception.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <gtest/gtest.h>

#include <future>
#include <set>


namespace DB::SharedMergeTree
{
namespace
{

using BuildResult = SharedMergeTreeKeeper::BuildResult;
using OpenState = SharedMergeTreeKeeper::OpenState;
using Reservation = SharedMergeTreeKeeper::Reservation;

const String source(32, 'a');
/// Another table whose objects the lost one uses.
const String other(32, 'c');

/// Loses the next multi that is not a read.
class LossyKeeper final : public Coordination::TestKeeper
{
public:
    using TestKeeper::TestKeeper;

    enum class Fault : uint8_t
    {
        None,
        /// It was applied, but nobody gets the answer.
        LostReply,
        /// It arrives when `deliver` is called.
        Late,
    };
    Fault fault = Fault::None;
    Coordination::Requests late;

    using TestKeeper::multi;
    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        const bool is_read = !requests.empty() && dynamic_cast<const Coordination::GetRequest *>(requests.front().get());
        switch (is_read ? Fault::None : std::exchange(fault, Fault::None))
        {
            case Fault::None:
                TestKeeper::multi(requests, std::move(callback));
                return;
            case Fault::LostReply:
                EXPECT_EQ(apply(requests), Coordination::Error::ZOK);
                break;
            case Fault::Late:
                late.assign(requests.begin(), requests.end());
                break;
        }
        throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS);
    }

    Coordination::Error deliver() { return apply(late); }

private:
    Coordination::Error apply(std::span<const Coordination::RequestPtr> requests)
    {
        auto applied = std::make_shared<std::promise<Coordination::Error>>();
        auto future = applied->get_future();
        TestKeeper::multi(requests, [applied](const Coordination::MultiResponse & response) { applied->set_value(response.error); });
        return future.get();
    }
};

class SharedMergeTreeRestoreTest : public ::testing::Test
{
protected:
    LossyKeeper * keeper = nullptr;
    zkutil::ZooKeeper::Ptr zk = makeKeeper();
    const String root_id = SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", String(32, 'b')).root_id;

    zkutil::ZooKeeper::Ptr makeKeeper()
    {
        auto impl = std::make_unique<LossyKeeper>(zkutil::ZooKeeperArgs{});
        keeper = impl.get();
        return zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::unique_ptr<Coordination::IKeeper>(std::move(impl)));
    }

    SharedMergeTreeKeeper::Creation newIncarnation() const { return SharedMergeTreeKeeper::reserveIncarnation(*zk, "/smt", root_id); }

    SharedMergeTreeKeeper makeTable(const String & path, const String & incarnation) const
    {
        return {
            TableMarker{incarnation, "/smt", root_id, 16, {}},
            RegistryEntry{path, incarnation, root_id, "s3", "https://example.com", "test", "data/", 16, {}}, /*has_recovery_=*/ true};
    }

    std::optional<Reservation> read(const String & path = "/t") const { return SharedMergeTreeKeeper::readReservation(*zk, path, "/smt"); }

    /// A path that is reserved, and the tree that has to be built there.
    struct Attempt
    {
        std::unique_ptr<SharedMergeTreeKeeper> table;
        Reservation reservation;
        String epoch;
        RecoveredTree tree;
    };

    Attempt start(const String & path = "/t", size_t parts = 250) const
    {
        auto creation = newIncarnation();
        auto table = std::unique_ptr<SharedMergeTreeKeeper>(new SharedMergeTreeKeeper(makeTable(path, creation.incarnation())));
        table->reserveRecovery(*zk, source, creation);
        auto reservation = read(path).value();
        auto epoch = table->registerRecoveryEpoch(*zk, reservation, 7).value();
        const RecoveryWriter writer{.epoch = epoch, .author = String(32, 'e'), .created = 1234, .replica = "r9"};
        const auto state = makeRecoveredState(lost(parts), reservation.record, writer);
        const StateName first{.is_first = true, .generation = 1, .position = 0, .id = String(32, 'd')};
        auto tree = makeRecoveredTree(reservation.record, path, first, state);
        return {std::move(table), std::move(reservation), std::move(epoch), std::move(tree)};
    }

    /// The last part also uses objects of the table `other`.
    static FoldedState lost(size_t parts)
    {
        FoldedState result;
        auto & state = result.state;
        state.incarnation = source;
        state.generation = 3;
        state.position = 1000;
        state.id = String(32, 'f') + "-f1";
        state.metadata = "metadata";
        state.columns = "columns";
        /// More than fit into one multi.
        state.metadata_version = 250;
        state.partitions.push_back({"all", static_cast<Int64>(parts)});
        for (size_t i = 0; i < parts; ++i)
        {
            PartRecord record;
            record.name = fmt::format("all_{}_{}_0", i, i);
            record.uid = fmt::format("{}-i{}", String(32, 'f'), i);
            record.rows = 1;
            record.bytes = 100;
            record.uncompressed_bytes = 200;
            record.checksum = String(32, 'A');
            record.created = 1;
            record.storage = "packed";
            record.metadata_end = 8;
            record.index_end = 16;
            record.metadata_hash = String(32, '0');
            record.own_blobs = 1;
            record.own_bytes = 100;
            record.blobs.emplace_back(AttemptID::parse(record.uid).blobKey(source, 16, 0), 100, "data.packed");
            if (i + 1 == parts)
            {
                const auto uid = String(32, '8') + "-i0";
                record.deps.push_back({uid, other, 1, 10});
                record.blobs.emplace_back(AttemptID::parse(uid).blobKey(other, 16, 0), 10, "p.proj");
            }
            state.parts.push_back({record.name, record.uid});
            result.records.push_back(std::move(record));
        }
        return result;
    }

    std::set<String> list(const String & path) const
    {
        std::set<String> result;
        std::vector<String> left{""};
        while (!left.empty())
        {
            const auto parent = std::move(left.back());
            left.pop_back();
            for (const auto & child : zk->getChildren(path + parent))
                left.push_back(*result.insert(parent + "/" + child).first);
        }
        return result;
    }

    size_t countReferences() const
    {
        size_t result = 0;
        for (const auto & owner : zk->getChildren("/smt/refs"))
            result += zk->getChildren("/smt/refs/" + owner).size();
        return result;
    }

    void expectComplete(const Attempt & attempt, const String & marker) const
    {
        const auto & path = attempt.table->tablePath();
        std::set<String> expected{
            "/" + marker + "-" + attempt.reservation.record.incarnation, "/format", "/closed_epochs/" + attempt.epoch, "/log", "/log/log-0000000000"};
        size_t references = 0;
        for (const auto & node : attempt.tree.nodes)
        {
            expected.insert("/" + node.path);
            EXPECT_EQ(zk->get(path + "/" + node.path), node.data) << node.path;
            for (const auto & reference : node.references)
                EXPECT_EQ(zk->get(attempt.table->referencePath(reference.owner, reference.uid)), reference.data);
            references += node.references.size();
        }
        EXPECT_EQ(list(path), expected);
        EXPECT_EQ(countReferences(), references);
        EXPECT_EQ(zk->get(attempt.table->logPath(0)), attempt.tree.first_entry);
        Coordination::Stat stat;
        zk->get(attempt.table->metadataPath(), &stat);
        EXPECT_EQ(stat.version, attempt.tree.metadata_version);
    }

    void removePath(const Attempt & attempt) const
    {
        ASSERT_TRUE(SharedMergeTreeKeeper::abandonRecovery(*zk, attempt.table->tablePath(), attempt.reservation));
        SharedMergeTreeKeeper::finishAbandoning(*zk, attempt.table->tablePath(), read(attempt.table->tablePath()).value());
        EXPECT_FALSE(zk->exists(attempt.table->tablePath()));
        EXPECT_EQ(countReferences(), 0);
    }
};

struct Stopped {};

using AtMoment = std::function<void(const std::function<void()> &)>;

/// Calls `run` once for each moment between two requests of a build. It has to call its argument in the callback of the build, and the action
/// that it passes is done at this moment only. Returns the number of moments.
size_t forEachMoment(const std::function<void(const AtMoment &)> & run)
{
    for (size_t moment = 0;; ++moment)
    {
        size_t calls = 0;
        bool is_reached = false;
        run([&](const std::function<void()> & action)
        {
            if (calls++ != moment)
                return;
            is_reached = true;
            action();
        });
        if (!is_reached)
            return moment;
    }
}

TEST_F(SharedMergeTreeRestoreTest, WorkerStopsAndAnotherGoesOn)
{
    const auto moments = forEachMoment([&](const AtMoment & at_moment)
    {
        const auto attempt = start();
        try
        {
            attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, [&] { at_moment([] { throw Stopped{}; }); });
        }
        catch (const Stopped &)
        {
            /// The log is the last node, so nobody publishes a part of the tree.
            if (!zk->exists(attempt.table->logPath()))
                EXPECT_THROW(attempt.table->publishRecoveredTable(*zk, attempt.reservation), Exception);
            EXPECT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
        }
        expectComplete(attempt, "recovering");
        removePath(attempt);
    });
    EXPECT_GE(moments, 6);
}

TEST_F(SharedMergeTreeRestoreTest, TwoWorkersAtOnce)
{
    forEachMoment([&](const AtMoment & at_moment)
    {
        const auto attempt = start();
        const auto build = [&](const std::function<void()> & callback)
        {
            return attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, callback);
        };
        EXPECT_EQ(build([&] { at_moment([&] { EXPECT_EQ(build({}), BuildResult::Complete); }); }), BuildResult::Complete);
        expectComplete(attempt, "recovering");
        removePath(attempt);
    });
}

TEST_F(SharedMergeTreeRestoreTest, GivenUpWhileAnotherBuilds)
{
    forEachMoment([&](const AtMoment & at_moment)
    {
        const auto attempt = start();
        bool given_up = false;
        const auto result = attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, [&]
        {
            at_moment([&]
            {
                removePath(attempt);
                given_up = true;
            });
        });
        if (given_up)
        {
            EXPECT_EQ(result, BuildResult::NoReservation);
            /// Nothing came back.
            EXPECT_FALSE(zk->exists("/t"));
            EXPECT_EQ(countReferences(), 0);
            EXPECT_FALSE(attempt.table->publishRecoveredTable(*zk, attempt.reservation));
            EXPECT_FALSE(attempt.table->registerRecoveryEpoch(*zk, attempt.reservation, 1));
            EXPECT_FALSE(SharedMergeTreeKeeper::abandonRecovery(*zk, "/t", attempt.reservation));
        }
        else
            removePath(attempt);
    });
}

/// The table is in use when the slower worker goes on, so its nodes change.
TEST_F(SharedMergeTreeRestoreTest, PublishedWhileAnotherBuilds)
{
    size_t number = 0;
    forEachMoment([&](const AtMoment & at_moment)
    {
        const auto attempt = start("/t" + std::to_string(number++));
        bool is_published = false;
        const auto result = attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, [&]
        {
            at_moment([&]
            {
                ASSERT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
                ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation));
                for (const auto * node : {"metadata", "recovery", "cleaning", "parts/all_7_7_0", "log/log-0000000000"})
                    zk->set(attempt.table->tablePath() + "/" + node, "changed");
                zk->remove(attempt.table->partsPath() + "/all_200_200_0");
                is_published = true;
            });
        });
        EXPECT_EQ(result, is_published ? BuildResult::NoReservation : BuildResult::Complete);
        EXPECT_EQ(zk->exists(attempt.table->partsPath() + "/all_200_200_0"), !is_published);
    });
}

TEST_F(SharedMergeTreeRestoreTest, Publish)
{
    const auto attempt = start();
    EXPECT_EQ(SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/smt").state, OpenState::Recovery);
    ASSERT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
    ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation));
    expectComplete(attempt, "table");

    /// Other workers of the attempt come too late.
    EXPECT_FALSE(read());
    EXPECT_FALSE(attempt.table->publishRecoveredTable(*zk, attempt.reservation));
    EXPECT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::NoReservation);
    EXPECT_FALSE(SharedMergeTreeKeeper::abandonRecovery(*zk, "/t", attempt.reservation));

    const auto opened = SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/smt", "r1");
    ASSERT_EQ(opened.state, OpenState::Table);
    EXPECT_EQ(opened.recovery.state, "on");
    EXPECT_EQ(opened.metadata_version, 250);
    const Replica owner{String(32, '1'), String(32, '2'), String(32, '3'), {}, {}};
    const Epoch record{"r1", owner.server, "localhost", 1, {}, 1, zk->getNegotiatedSessionTimeoutMS(), String(32, '4'), {}};
    EXPECT_NO_THROW(opened.table->join(*zk, owner, record, SharedMergeTreeKeeper::JoinMode::Create));
}

/// Whoever adds a node to every new table has to add it to a recovered one too.
TEST_F(SharedMergeTreeRestoreTest, SameNodesAsCreate)
{
    auto creation = newIncarnation();
    const auto created = makeTable("/created", creation.incarnation());
    LogEntry entry;
    entry.type = "create";
    entry.epoch = String(32, '9');
    entry.id = entry.epoch + "-f0";
    entry.replica = "r1";
    entry.created = 1;
    entry.metadata = "metadata";
    entry.columns = "columns";
    entry.metadata_version = 0;
    created.createTable(*zk, entry, creation);

    const auto attempt = start("/t", 1);
    ASSERT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
    ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation));

    auto names = [&](const String & path)
    {
        std::set<String> result;
        for (const auto & name : zk->getChildren(path))
            result.insert(name.starts_with("table-") ? "table" : name);
        return result;
    };
    EXPECT_EQ(names("/created"), names("/t"));
    for (const auto * name : {"format", "cleaning", "closed_epochs", "parts", "epochs", "members"})
        EXPECT_EQ(zk->get("/created/" + String(name)), zk->get("/t/" + String(name))) << name;
}

TEST_F(SharedMergeTreeRestoreTest, AnotherState)
{
    const auto attempt = start();
    ASSERT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
    for (size_t i : {size_t(0), attempt.tree.nodes.size() / 2, attempt.tree.nodes.size() - 1})
    {
        auto changed = attempt.tree;
        changed.nodes[i].data += " ";
        EXPECT_THROW(attempt.table->buildRecoveredTree(*zk, attempt.reservation, changed), Exception) << changed.nodes[i].path;
    }
    auto changed = attempt.tree;
    changed.first_entry += " ";
    EXPECT_THROW(attempt.table->buildRecoveredTree(*zk, attempt.reservation, changed), Exception);
    changed = attempt.tree;
    changed.nodes.back().references.back().data += " ";
    EXPECT_THROW(attempt.table->buildRecoveredTree(*zk, attempt.reservation, changed), Exception);

    const auto & reference = attempt.tree.nodes.back().references.back();
    zk->remove(attempt.table->referencePath(reference.owner, reference.uid));
    EXPECT_THROW(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), Exception);
}

/// This Keeper is from an old snapshot. It still has a table that was dropped, and its cleaner can delete the objects.
TEST_F(SharedMergeTreeRestoreTest, OwnerDropped)
{
    const auto attempt = start();
    EXPECT_TRUE(attempt.table->findDroppedTables(*zk, {source, other}).empty());
    zk->create("/smt/dropped_tables/" + other, "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(attempt.table->findDroppedTables(*zk, {source, other}), Strings{other});
    EXPECT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::OwnerDropped);
    EXPECT_FALSE(zk->exists("/smt/refs/" + String(32, '8') + "-i0"));
    removePath(attempt);
}

TEST_F(SharedMergeTreeRestoreTest, ReservedPath)
{
    const auto attempt = start();
    for (const auto * path : {"/t", "/t/below"})
    {
        auto creation = newIncarnation();
        EXPECT_THROW(makeTable(path, creation.incarnation()).reserveRecovery(*zk, source, creation), Exception) << path;
    }
    EXPECT_EQ(read()->record.incarnation, attempt.reservation.record.incarnation);

    /// Every worker has its own epoch.
    EXPECT_NE(attempt.table->registerRecoveryEpoch(*zk, attempt.reservation, 7), attempt.epoch);
    removePath(attempt);
    start();
}

TEST_F(SharedMergeTreeRestoreTest, ForeignReservation)
{
    const auto incarnation = newIncarnation().incarnation();
    const auto create = [&](const String & path, const String & data)
    {
        zk->create(path, "", zkutil::CreateMode::Persistent);
        zk->create(path + "/format", "", zkutil::CreateMode::Persistent);
        zk->create(path + "/abandoning-" + incarnation, data, zkutil::CreateMode::Persistent);
        EXPECT_THROW(read(path), Exception) << data;
        EXPECT_TRUE(zk->exists(path + "/abandoning-" + incarnation));
    };
    create("/a", "");
    create("/b", serializeRecord(Recovering{source, incarnation, "/smt", String(32, '5'), 16, {}}));
    create("/c", serializeRecord(Recovering{source, incarnation, "/another", root_id, 16, {}}));
    create("/d", serializeRecord(Recovering{source, other, "/smt", root_id, 16, {}}));
}

TEST_F(SharedMergeTreeRestoreTest, NoAnswerToTheReservation)
{
    auto creation = newIncarnation();
    const auto table = makeTable("/t", creation.incarnation());
    keeper->fault = LossyKeeper::Fault::LostReply;
    EXPECT_THROW(table.reserveRecovery(*zk, source, creation), Coordination::Exception);
    SharedMergeTreeKeeper::disarmReservation(*zk, creation);
    ASSERT_TRUE(read());
    EXPECT_EQ(read()->record.incarnation, creation.incarnation());

    auto late = newIncarnation();
    const auto other_table = makeTable("/other", late.incarnation());
    keeper->fault = LossyKeeper::Fault::Late;
    EXPECT_THROW(other_table.reserveRecovery(*zk, source, late), Coordination::Exception);
    SharedMergeTreeKeeper::disarmReservation(*zk, late);
    EXPECT_FALSE(read("/other"));
    /// Now somebody else can take the path.
    EXPECT_NE(keeper->deliver(), Coordination::Error::ZOK);
    EXPECT_FALSE(zk->exists("/other"));
}

}
}
