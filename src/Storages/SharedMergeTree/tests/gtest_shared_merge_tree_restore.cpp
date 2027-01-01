#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/SharedThreadPools.h>
#include <Storages/SharedMergeTree/PartRecord.h>
#include <Storages/SharedMergeTree/RecoveredTree.h>
#include <Storages/SharedMergeTree/RecoveryIndex.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRestore.h>
#include <Storages/SharedMergeTree/SharedMergeTreeSignOfLife.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <future>
#include <set>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int TABLE_IS_READ_ONLY;
}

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
    /// Called once, when the next one arrives and before it is applied.
    std::function<void()> on_arrival;

    using TestKeeper::multi;
    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        const auto * first = requests.empty() ? nullptr : requests.front().get();
        const bool is_read = dynamic_cast<const Coordination::GetRequest *>(first) || dynamic_cast<const Coordination::ListRequest *>(first);
        if (!is_read)
            if (const auto action = std::exchange(on_arrival, {}))
                action();
        switch (is_read ? Fault::None : std::exchange(fault, Fault::None))
        {
            case Fault::None:
                TestKeeper::multi(requests, std::move(callback));
                return;
            case Fault::LostReply:
                EXPECT_EQ(apply(requests).error, Coordination::Error::ZOK);
                break;
            case Fault::Late:
                late.assign(requests.begin(), requests.end());
                break;
        }
        throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS);
    }

    Coordination::MultiResponse deliver() { return apply(late); }

private:
    Coordination::MultiResponse apply(std::span<const Coordination::RequestPtr> requests)
    {
        auto applied = std::make_shared<std::promise<Coordination::MultiResponse>>();
        auto future = applied->get_future();
        TestKeeper::multi(requests, [applied](const Coordination::MultiResponse & response) { applied->set_value(response); });
        return future.get();
    }
};

struct Stopped {};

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
            TableMarker{incarnation, "/smt", root_id, 16, {}, {}},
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

    Attempt start(const String & path = "/t", size_t parts = 250, bool has_patch = false) const
    {
        auto creation = newIncarnation();
        auto table = std::unique_ptr<SharedMergeTreeKeeper>(new SharedMergeTreeKeeper(makeTable(path, creation.incarnation())));
        table->reserveRecovery(*zk, source, creation);
        auto reservation = read(path).value();
        auto epoch = table->registerRecoveryEpoch(*zk, reservation, 7).value();
        const RecoveryWriter writer{.epoch = epoch, .author = String(32, 'e'), .created = 1234, .replica = "r9"};
        const auto state = makeRecoveredState(lost(parts, has_patch), reservation.record, writer, {});
        const StateName first{.is_first = true, .generation = 1, .position = 0, .id = String(32, 'd')};
        auto tree = makeRecoveredTree(reservation.record, path, first, state);
        return {std::move(table), std::move(reservation), std::move(epoch), std::move(tree)};
    }

    /// The writer of the state has registered its epoch at another server of Keeper, or in a Keeper that was restored. So a build creates it.
    Attempt startWithoutEpoch() const
    {
        auto attempt = start();
        zk->remove("/t/closed_epochs/" + attempt.epoch);
        return attempt;
    }

    /// The last part also uses objects of the table `other`.
    static FoldedState lost(size_t parts, bool has_patch = false)
    {
        FoldedState result;
        auto & state = result.state;
        state.incarnation = source;
        state.features = {String(Format::recovery)};
        if (has_patch)
            state.features.emplace_back(Format::lightweight_updates);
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
            /// The first part gets the patch of an update with the number `parts`.
            record.name = has_patch && i == 1 ? fmt::format("patch-{}-all_0_0_0_{}", String(32, 'b'), parts) : fmt::format("all_{}_{}_0", i, i);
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

    /// `references_left`: those that other tables hold.
    void removePath(const Attempt & attempt, size_t references_left = 0) const
    {
        ASSERT_TRUE(SharedMergeTreeKeeper::abandonRecovery(*zk, attempt.table->tablePath(), attempt.reservation));
        SharedMergeTreeKeeper::finishAbandoning(*zk, attempt.table->tablePath(), read(attempt.table->tablePath()).value());
        EXPECT_FALSE(zk->exists(attempt.table->tablePath()));
        EXPECT_EQ(countReferences(), references_left);
    }

    /// `run` has to pass on its argument as the callback between two requests. The call with the number `moment` does `action`. Returns
    /// false if there are fewer.
    static bool stopAt(size_t moment, const std::function<void()> & action, const std::function<void(const std::function<void()> &)> & run)
    {
        size_t calls = 0;
        try
        {
            run([&]
            {
                if (calls++ == moment)
                    action();
            });
        }
        catch (const Stopped &)
        {
            /// Thrown by `action`.
        }
        catch (const Coordination::Exception & e)
        {
            EXPECT_EQ(e.code, Coordination::Error::ZCONNECTIONLOSS) << e.message();
        }
        return calls > moment;
    }

    /// The next write after this moment is on its way when `run` ends. Returns false if there is none.
    bool loseWriteAt(size_t moment, const std::function<void(const std::function<void()> &)> & run) const
    {
        const bool is_reached = stopAt(moment, [&] { keeper->fault = LossyKeeper::Fault::Late; }, run);
        return std::exchange(keeper->fault, LossyKeeper::Fault::None) == LossyKeeper::Fault::None && is_reached;
    }

    /// The write arrives now, in what is at the path `/t` after its attempt has ended. The check of the reservation has to refuse it.
    /// Returns whether everything else in it would be applied. Afterwards the path is free again.
    bool isRefusedOnlyByReservation() const
    {
        const auto before = std::pair{list("/t"), list("/smt")};
        const auto response = keeper->deliver();
        if (response.error == Coordination::Error::ZNONODE || response.error == Coordination::Error::ZBADVERSION)
            EXPECT_EQ(zkutil::getFailedOpIndex(response.error, response.responses), 0);
        else
            ADD_FAILURE() << "Not refused by a check: " << Coordination::errorMessage(response.error);
        EXPECT_EQ(before, std::pair(list("/t"), list("/smt")));

        keeper->late.erase(keeper->late.begin());
        const bool result = keeper->deliver().error == Coordination::Error::ZOK;
        zk->removeRecursive("/t");
        zk->removeChildrenRecursive("/smt/refs");
        return result;
    }
};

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
                EXPECT_THROW(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree), Exception);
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

/// The other worker is faster between the read and the write of the first one.
TEST_F(SharedMergeTreeRestoreTest, OvertakenBeforeAWrite)
{
    size_t overtaken = 0;
    forEachMoment([&](const AtMoment & at_moment)
    {
        const auto attempt = startWithoutEpoch();
        const auto build = [&](const std::function<void()> & callback)
        {
            return attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, callback);
        };
        const auto other_builds = [&]
        {
            ++overtaken;
            EXPECT_EQ(build({}), BuildResult::Complete);
        };
        EXPECT_EQ(build([&] { at_moment([&] { keeper->on_arrival = other_builds; }); }), BuildResult::Complete);
        keeper->on_arrival = {};
        expectComplete(attempt, "recovering");
        removePath(attempt);
    });
    EXPECT_GE(overtaken, 6);
}

/// A worker stops for so long that its request arrives after the attempt has ended. The next attempt at this path has the same nodes, so
/// what the worker has read before proves nothing.
TEST_F(SharedMergeTreeRestoreTest, LateWriteOfABuild)
{
    size_t writes = 0;
    for (size_t moment = 0;; ++moment)
    {
        const auto build = [&](const Attempt & attempt)
        {
            return [&](const std::function<void()> & callback)
            {
                attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, callback);
            };
        };
        const auto slow = startWithoutEpoch();
        if (!loseWriteAt(moment, build(slow)))
            break;
        ++writes;
        removePath(slow);
        const auto next = startWithoutEpoch();
        ASSERT_TRUE(stopAt(moment, [] { throw Stopped{}; }, build(next)));
        EXPECT_TRUE(isRefusedOnlyByReservation()) << moment;
    }
    EXPECT_GE(writes, 6);
}

/// The same, but another worker has finished the attempt, and the table is in use.
TEST_F(SharedMergeTreeRestoreTest, LateWriteIntoAPublishedTable)
{
    size_t applicable = 0;
    for (size_t moment = 0;; ++moment)
    {
        const auto attempt = startWithoutEpoch();
        const auto build = [&](const std::function<void()> & callback)
        {
            return attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree, callback);
        };
        if (!loseWriteAt(moment, build))
            break;
        ASSERT_EQ(build({}), BuildResult::Complete);
        ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
        /// As if the table did not need any of these nodes any more.
        for (const auto & request : keeper->late)
            if (dynamic_cast<const Coordination::CreateRequest *>(request.get()))
                zk->tryRemoveRecursive(request->getPath());
        applicable += isRefusedOnlyByReservation();
    }
    EXPECT_GE(applicable, 4);
}

/// The same for the other two that change the tree.
TEST_F(SharedMergeTreeRestoreTest, LatePublishAndRemoval)
{
    const auto build = [&]
    {
        auto attempt = start();
        EXPECT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
        return attempt;
    };
    const auto slow = build();
    keeper->fault = LossyKeeper::Fault::Late;
    EXPECT_THROW(slow.table->publishRecoveredTable(*zk, slow.reservation, slow.tree), Coordination::Exception);
    removePath(slow);
    build();
    isRefusedOnlyByReservation();

    size_t applicable = 0;
    for (size_t moment = 0;; ++moment)
    {
        const auto attempt = build();
        ASSERT_TRUE(SharedMergeTreeKeeper::abandonRecovery(*zk, "/t", attempt.reservation));
        const auto reservation = read().value();
        const bool is_lost = loseWriteAt(moment, [&](const std::function<void()> & callback)
        {
            SharedMergeTreeKeeper::finishAbandoning(*zk, "/t", reservation, callback);
        });
        if (!is_lost)
            break;
        SharedMergeTreeKeeper::finishAbandoning(*zk, "/t", reservation);
        ASSERT_FALSE(zk->exists("/t"));
        build();
        applicable += isRefusedOnlyByReservation();
    }
    EXPECT_GE(applicable, 1);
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
            EXPECT_FALSE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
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
                ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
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
    ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
    expectComplete(attempt, "table");

    /// Other workers of the attempt come too late.
    EXPECT_FALSE(read());
    EXPECT_FALSE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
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

/// The reservation has written the features before anybody knew those of the lost table.
TEST_F(SharedMergeTreeRestoreTest, PublishFeatures)
{
    auto attempt = start("/t", 1);
    attempt.tree.format += "feature: future\n";
    ASSERT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
    EXPECT_NE(zk->get("/t/format"), attempt.tree.format);
    ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
    EXPECT_EQ(zk->get("/t/format"), attempt.tree.format);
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
    ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));

    auto names = [&](const String & path)
    {
        std::set<String> result;
        for (const auto & name : zk->getChildren(path))
            result.insert(name.starts_with("table-") ? "table" : name);
        return result;
    };
    EXPECT_EQ(names("/created"), names("/t"));
    EXPECT_FALSE(zk->exists("/t/lightweight_updates"));
    for (const auto * name : {"format", "cleaning", "closed_epochs", "parts", "epochs", "members"})
        EXPECT_EQ(zk->get("/created/" + String(name)), zk->get("/t/" + String(name))) << name;
}

/// Without the feature, a server that does not know lightweight updates would read the old values.
TEST_F(SharedMergeTreeRestoreTest, TableWithPatches)
{
    const auto attempt = start("/t", 3, /*has_patch=*/ true);
    ASSERT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
    ASSERT_TRUE(attempt.table->publishRecoveredTable(*zk, attempt.reservation, attempt.tree));
    expectComplete(attempt, "table");

    const auto format = parseRecord<Format>(zk->get("/t/format"));
    EXPECT_TRUE(format.has(Format::recovery));
    EXPECT_TRUE(format.has(Format::lightweight_updates));
    EXPECT_TRUE(zk->exists("/t/lightweight_updates/in_progress"));
    EXPECT_EQ(SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/smt", "r1").state, OpenState::Table);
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

    /// The lost table still has references, so the cleaner keeps what they lead to.
    SetWithMemoryTracking<String> owners;
    for (const auto & node : attempt.tree.nodes)
        for (const auto & reference : node.references)
            if (reference.incarnation == other)
                owners.insert(reference.owner);
    ASSERT_FALSE(owners.empty());
    for (const auto & owner : owners)
    {
        zk->createIfNotExists("/smt/refs/" + owner, "");
        zk->create("/smt/refs/" + owner + "/" + String(32, '9') + "-i0", serializeRecord(Reference{source, "/t", 1, 1, {}}), zkutil::CreateMode::Persistent);
    }
    EXPECT_EQ(attempt.table->findReferences(*zk, Strings(owners.begin(), owners.end()), source).size(), owners.size());
    EXPECT_TRUE(attempt.table->findReferences(*zk, Strings(owners.begin(), owners.end()), other).empty());
    EXPECT_EQ(attempt.table->buildRecoveredTree(*zk, attempt.reservation, attempt.tree), BuildResult::Complete);
    removePath(attempt, /*references_left=*/ owners.size());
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
    EXPECT_NE(keeper->deliver().error, Coordination::Error::ZOK);
    EXPECT_FALSE(zk->exists("/other"));
}

TEST_F(SharedMergeTreeRestoreTest, SignOfLife)
{
    struct Server
    {
        SharedMergeTreeSignOfLife::Turn turn{"/smt", "place"};
        size_t writes = 0;
        bool fails = false;
    };
    Server a;
    Server b;
    auto look = [&](Server & server)
    {
        server.turn.look(*zk, [&]
        {
            if (server.fails)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "No object storage");
            ++server.writes;
        });
    };

    /// A server that has just started does not wait. Nobody else can know that the tables are in use again.
    look(a);
    EXPECT_EQ(a.writes, 1);
    look(b);
    EXPECT_EQ(b.writes, 1);
    a.writes = 0;
    b.writes = 0;

    /// One of them writes in each period.
    for (size_t period = 0; period < 10; ++period)
    {
        look(a);
        look(b);
    }
    EXPECT_GE(a.writes + b.writes, 7);
    EXPECT_TRUE(a.writes == 0 || b.writes == 0);
    auto & writer = a.writes ? a : b;
    auto & another = a.writes ? b : a;

    /// It stops.
    for (size_t period = 0; period < 2; ++period)
        look(another);
    EXPECT_GE(another.writes, 1);

    /// It can still write to Keeper, but not to the object storage.
    another.fails = true;
    const auto before = writer.writes;
    for (size_t period = 0; period < 5; ++period)
    {
        try
        {
            look(another);
        }
        catch (const Exception &) // Ok: the task logs it
        {
        }
        look(writer);
    }
    EXPECT_GE(writer.writes, before + 3);
}

/// Keeper loses everything while the servers run.
TEST_F(SharedMergeTreeRestoreTest, SignOfLifeWithoutRoot)
{
    size_t writes = 0;
    SharedMergeTreeSignOfLife::Turn turn{"/smt", "place"};
    turn.look(*zk, [&] { ++writes; });
    EXPECT_EQ(writes, 1);

    zk = makeKeeper();
    for (size_t period = 0; period < 3; ++period)
        turn.look(*zk, [&] { ++writes; });
    EXPECT_EQ(writes, 1);
    EXPECT_FALSE(zk->exists("/smt"));

    /// The first table makes the root.
    SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", root_id);
    turn.look(*zk, [&] { ++writes; });
    EXPECT_EQ(writes, 2);
    EXPECT_TRUE(zk->exists("/smt/alive/place"));
}

/// The whole statement. The lost table was in another Keeper, and only the object storage still has it.
class SharedMergeTreeRestoreStatementTest : public SharedMergeTreeRestoreTest
{
protected:
    static constexpr size_t parts = 5;
    const String lost_root_id = String(32, '6');
    std::unique_ptr<Poco::TemporaryFile> directory;
    ObjectStoragePtr storage;

    void SetUp() override
    {
        getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        loseTable();
    }

    /// Everything from the beginning, also Keeper.
    void loseTable()
    {
        zk = makeEmptyKeeper();
        directory = createTemporaryFile(std::filesystem::temp_directory_path());
        std::filesystem::create_directories(directory->path());
        storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test", directory->path(), /*read_only_=*/ false));
        addTable(source);
        objects(source).writeOnce(getGenerationStartName(3), GenerationStart{writeFirstState(objects(source), lost(parts)).toString(), {}});
        waitUntilNotInUse();
    }

    /// Everything that the object storage has is older than the last sign of life may be.
    void waitUntilNotInUse() const
    {
        const auto time = std::filesystem::file_time_type::clock::now() - std::chrono::minutes(6);
        for (const auto & file : std::filesystem::recursive_directory_iterator(directory->path()))
            if (file.is_regular_file())
                std::filesystem::last_write_time(file.path(), time);
    }

    void addTable(const String & incarnation) const
    {
        objects(incarnation).write("table", TableObject{incarnation, "/t", "/old", lost_root_id, 16, 1, {}});
        index().write(incarnation, RecoveryIndexEntry{"/t", {}});
    }

    zkutil::ZooKeeper::Ptr makeEmptyKeeper() { return makeKeeper(); }

    SharedMergeTreeRecoveryObjects getDirectory(const String & name) const
    {
        return {storage, directory->path() + "/" + name + "/", ReadSettings{}, WriteSettings{}};
    }

    SharedMergeTreeRecoveryObjects objects(const String & incarnation) const { return getDirectory("recovery/" + incarnation); }
    SharedMergeTreeRecoveryObjects index() const { return getDirectory("recovery_index/" + getRecoveryIndexName("/t")); }

    void run(const zkutil::ZooKeeper::Ptr & session, const std::function<void()> & at_each_step = [] {}, bool is_forced = false) const
    {
        SharedMergeTreeRestore(
            {.table_path = "/t", .root = "/smt", .replica = "r9",
             .location = RegistryEntry{"", "", "", "local", "", "", directory->path(), 0, {}}, .is_forced = is_forced},
            {.get_keeper = [&] { return session; },
             .get_recovery_objects = [this](const String & incarnation) { return objects(incarnation); },
             .get_recovery_index = [this](const String &) { return index(); },
             .get_root_objects = [this](const String & root_id) { return getDirectory("recovery_cross/" + root_id); },
             .copy_uncertain_inserts = [](const auto &, const auto &, const auto &) { return VectorWithMemoryTracking<PartRecord>{}; },
             .check_cancelled = at_each_step},
            getLogger("SharedMergeTreeRestoreStatementTest")).run({});
    }

    int getError(const zkutil::ZooKeeper::Ptr & session, bool is_forced = false) const
    {
        try
        {
            run(session, [] {}, is_forced);
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return 0;
    }

    /// All parts are there with references to the objects of the lost table, and the object storage agrees. Returns the new incarnation.
    String expectRecovered(zkutil::ZooKeeper & session) const
    {
        const auto opened = SharedMergeTreeKeeper::tryOpen(session, "/t", "/smt");
        if (opened.state != OpenState::Table)
        {
            ADD_FAILURE() << "The path has the state " << static_cast<int>(opened.state);
            return {};
        }
        const auto incarnation = opened.table->getMarker().incarnation;
        const auto names = session.getChildren("/t/parts");
        EXPECT_EQ(names.size(), parts);
        size_t references = 0;
        for (const auto & name : names)
        {
            const auto record = parseRecord<PartRecord>(session.get("/t/parts/" + name));
            EXPECT_EQ(record.own_blobs, 0);
            EXPECT_TRUE(std::ranges::any_of(record.deps, [](const auto & dep) { return dep.incarnation == source; })) << name;
            for (const auto & dep : record.deps)
                EXPECT_TRUE(session.exists("/smt/refs/" + dep.uid + "/" + record.uid));
            references += record.deps.size();
        }
        EXPECT_EQ(references, parts + 1);
        size_t all_references = 0;
        for (const auto & owner : session.getChildren("/smt/refs"))
            all_references += session.getChildren("/smt/refs/" + owner).size();
        EXPECT_EQ(all_references, references);
        EXPECT_EQ(session.getChildren("/smt/tables").size(), 1);

        const auto found = readRecoveryIndex("/t", index(), [this](const String & name) { return objects(name); }, [] {});
        EXPECT_EQ(found.current.size(), 1);
        EXPECT_TRUE(found.current.contains(incarnation));
        /// What the replicas compare with Keeper before they join.
        const auto chain = readRecoveryChainEnd(objects(incarnation), 1, 0);
        EXPECT_TRUE(chain && chain->id == opened.recovery.id && chain->entries.empty());
        return incarnation;
    }

    void expectFree(zkutil::ZooKeeper & session) const
    {
        EXPECT_FALSE(session.exists("/t"));
        /// It can have found out before it needed a root.
        if (!session.exists("/smt"))
            return;
        EXPECT_TRUE(session.getChildren("/smt/tables").empty());
        for (const auto & owner : session.getChildren("/smt/refs"))
            EXPECT_TRUE(session.getChildren("/smt/refs/" + owner).empty());
    }
};

TEST_F(SharedMergeTreeRestoreStatementTest, Recover)
{
    run(zk);
    const auto incarnation = expectRecovered(*zk);
    EXPECT_EQ(objects(source).tryRead<IncarnationEnd>("end"), (IncarnationEnd{"successor", parseRecord<RootID>(zk->get("/smt/id")).root_id, incarnation, {}}));
    EXPECT_EQ(objects(source).tryRead<GenerationEnd>(getGenerationEndName(3))->decision, "closed");
    const auto predecessors = objects(incarnation).tryRead<Predecessors>("predecessors");
    ASSERT_EQ(predecessors->predecessors.size(), 1);
    EXPECT_EQ(predecessors->predecessors[0], (Predecessors::Predecessor{source, lost_root_id, 16}));

    /// Another server is too late, which is no error.
    run(zk);
    EXPECT_EQ(expectRecovered(*zk), incarnation);
}

/// Otherwise the table is closed for good, and it can neither be recovered nor used again if its old Keeper comes back.
TEST_F(SharedMergeTreeRestoreStatementTest, DamagedSegment)
{
    const auto list = [&] { auto names = objects(source).list(); std::ranges::sort(names); return names; };
    const auto before = list();
    const auto name = std::ranges::find_if(before, [](const auto & object) { return object.starts_with("segment-"); });
    ASSERT_NE(name, before.end());
    const auto path = std::filesystem::path(directory->path()) / "recovery" / source / std::string(*name);
    const auto size = std::filesystem::file_size(path);
    const auto copy = path.parent_path().parent_path() / "copy";
    std::filesystem::copy_file(path, copy);
    std::filesystem::resize_file(path, size / 2);
    waitUntilNotInUse();

    EXPECT_EQ(getError(zk), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(list(), before);
    EXPECT_FALSE(zk->exists("/t"));
    EXPECT_FALSE(zk->exists("/smt"));

    std::filesystem::rename(copy, path);
    waitUntilNotInUse();
    run(zk);
    expectRecovered(*zk);
}

/// The server that has begun the recovery can have a later version, and have added a key to its decision. It is still the same attempt.
TEST_F(SharedMergeTreeRestoreStatementTest, EndWithAnUnknownKey)
{
    size_t decided = 0;
    forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        try
        {
            run(zk, [&] { at_moment([] { throw Stopped{}; }); });
        }
        catch (const Stopped &)
        {
            if (auto end = objects(source).tryRead<IncarnationEnd>("end"))
            {
                end->extensions.emplace_back("x-about: a later version");
                objects(source).write("end", *end);
                ++decided;
            }
            run(zk);
        }
        expectRecovered(*zk);
    });
    EXPECT_GT(decided, 0);
}

TEST_F(SharedMergeTreeRestoreStatementTest, StopAndRepeat)
{
    const auto moments = forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        try
        {
            run(zk, [&] { at_moment([] { throw Stopped{}; }); });
        }
        catch (const Stopped &)
        {
            run(zk);
        }
        expectRecovered(*zk);
    });
    EXPECT_GE(moments, 15);
}

TEST_F(SharedMergeTreeRestoreStatementTest, TwoServersAtOnce)
{
    forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        run(zk, [&] { at_moment([&] { run(zk); }); });
        expectRecovered(*zk);
    });
}

/// By mistake, both sides recover the same table. Only one of them may get it.
TEST_F(SharedMergeTreeRestoreStatementTest, TwoKeepersAtOnce)
{
    size_t first_wins = 0;
    size_t second_wins = 0;
    forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        const auto another = makeEmptyKeeper();
        int second_error = -1;
        int first_error = 0;
        try
        {
            run(zk, [&] { at_moment([&] { second_error = getError(another); }); });
        }
        catch (const Exception & e)
        {
            first_error = e.code();
        }
        if (second_error == -1)
            return;
        EXPECT_NE(first_error == 0, second_error == 0) << first_error << " " << second_error;
        ++(first_error ? second_wins : first_wins);
        expectRecovered(first_error ? *another : *zk);
        expectFree(first_error ? *zk : *another);
    });
    EXPECT_GT(first_wins, 0);
    EXPECT_GT(second_wins, 0);
}

/// The new Keeper is lost too, at any moment of the first recovery or right after it.
TEST_F(SharedMergeTreeRestoreStatementTest, NextKeeperIsLost)
{
    forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        try
        {
            run(zk, [&] { at_moment([] { throw Stopped{}; }); });
        }
        catch (const Stopped &) // Ok: the server has stopped, too
        {
        }
        zk = makeEmptyKeeper();
        waitUntilNotInUse();
        run(zk);
        expectRecovered(*zk);
    });
}

/// Otherwise a second Keeper takes the table from the first one, which has just recovered it.
TEST_F(SharedMergeTreeRestoreStatementTest, RecoveredTableIsInUse)
{
    run(zk);
    const auto another = makeEmptyKeeper();
    EXPECT_EQ(getError(another), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_FALSE(another->exists("/t"));
    expectRecovered(*zk);
}

TEST_F(SharedMergeTreeRestoreStatementTest, InUse)
{
    const auto cross = "recovery_cross/" + lost_root_id;
    getDirectory(cross).touch("alive");
    EXPECT_EQ(getError(zk), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_FALSE(zk->exists("/t"));
    EXPECT_FALSE(objects(source).tryRead<GenerationEnd>(getGenerationEndName(3)));

    waitUntilNotInUse();
    Delta delta;
    LogEntry entry;
    entry.type = "empty";
    entry.epoch = String(32, 'f');
    entry.id = entry.epoch + "-f2";
    entry.replica = "r1";
    entry.created = 1;
    delta.from_id = entry.epoch + "-f1";
    delta.entries.push_back({1001, serializeRecord(entry)});
    const auto name = getDeltaName(3, 1000);
    objects(source).write(name, delta);
    EXPECT_EQ(getError(zk), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_FALSE(zk->exists("/t"));

    waitUntilNotInUse();
    run(zk);
    expectRecovered(*zk);
}

/// The attempt was interrupted, and then somebody has started the servers of the lost table again.
TEST_F(SharedMergeTreeRestoreStatementTest, InUseAgain)
{
    size_t refused = 0;
    forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        try
        {
            run(zk, [&] { at_moment([] { throw Stopped{}; }); });
        }
        catch (const Stopped &) // Ok: the rest of the test goes on with the attempt
        {
        }
        getDirectory("recovery_cross/" + lost_root_id).touch("alive");
        /// After this, the table is readonly there anyway.
        const bool is_closed = objects(source).tryRead<GenerationEnd>(getGenerationEndName(3)).has_value();
        EXPECT_EQ(getError(zk), is_closed ? 0 : ErrorCodes::TABLE_IS_READ_ONLY);
        if (!is_closed)
        {
            ++refused;
            EXPECT_FALSE(objects(source).tryRead<GenerationEnd>(getGenerationEndName(3)));
            EXPECT_EQ(getError(zk, /*is_forced=*/ true), 0);
        }
        expectRecovered(*zk);
    });
    EXPECT_GE(refused, 2);
}

/// Only the nodes of the table are gone. Its root is there, and still has it in the list of tables.
TEST_F(SharedMergeTreeRestoreStatementTest, SameRoot)
{
    SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", lost_root_id);
    zk->create("/smt/tables/" + source, "", zkutil::CreateMode::Persistent);
    getDirectory("recovery_cross/" + lost_root_id).touch("alive");
    EXPECT_EQ(getError(zk), ErrorCodes::TABLE_IS_READ_ONLY);
    EXPECT_TRUE(zk->exists("/smt/tables/" + source));
    EXPECT_EQ(getError(zk, /*is_forced=*/ true), 0);
    EXPECT_NE(expectRecovered(*zk), source);
}

/// Keeper has gone back to a snapshot from the middle of an attempt that had succeeded afterwards.
TEST_F(SharedMergeTreeRestoreStatementTest, KeeperGoesBackToTheAttempt)
{
    /// Right after the decision, and before the publication.
    EXPECT_THROW(run(zk, [&] { if (objects(source).tryRead<IncarnationEnd>("end")) throw Stopped{}; }), Stopped);
    ASSERT_EQ(SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/smt").state, OpenState::Recovery);
    zk->removeRecursive("/t/log");
    zk->removeRecursive("/t/jobs");

    run(zk);
    expectRecovered(*zk);
    EXPECT_TRUE(zk->exists("/t/jobs/all"));
}

/// A worker has stopped after the decision. The next one finds this attempt, but before it reads the first state, yet another one publishes the
/// table, and a base replaces the first state.
TEST_F(SharedMergeTreeRestoreStatementTest, PublishedMeanwhile)
{
    const auto remove_first_state = [&]
    {
        const auto incarnation = SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/smt").table->getMarker().incarnation;
        size_t removed = 0;
        for (const auto & file : std::filesystem::directory_iterator(directory->path() + "/recovery/" + incarnation))
            if (file.path().filename().string().starts_with("first-"))
                removed += std::filesystem::remove(file.path());
        EXPECT_EQ(removed, 1);
    };
    forEachMoment([&](const AtMoment & at_moment)
    {
        loseTable();
        EXPECT_THROW(run(zk, [&] { if (objects(source).tryRead<IncarnationEnd>("end")) throw Stopped{}; }), Stopped);
        run(zk, [&]
        {
            at_moment([&]
            {
                run(zk);
                remove_first_state();
            });
        });
        EXPECT_EQ(SharedMergeTreeKeeper::tryOpen(*zk, "/t", "/smt").state, OpenState::Table);
    });
}

TEST_F(SharedMergeTreeRestoreStatementTest, Forced)
{
    getDirectory("recovery_cross/" + lost_root_id).touch("alive");
    EXPECT_EQ(getError(zk, /*is_forced=*/ true), 0);
    expectRecovered(*zk);
}

TEST_F(SharedMergeTreeRestoreStatementTest, OwnerDroppedInThisKeeper)
{
    SharedMergeTreeKeeper::initializeRoot(*zk, "/smt", root_id);
    zk->create("/smt/dropped_tables/" + other, "", zkutil::CreateMode::Persistent);
    EXPECT_EQ(getError(zk), ErrorCodes::TABLE_IS_READ_ONLY);
    expectFree(*zk);
    /// After the cleanup, nothing can delete these objects any more.
    zk->remove("/smt/dropped_tables/" + other);
    run(zk);
    expectRecovered(*zk);
}

TEST_F(SharedMergeTreeRestoreStatementTest, NothingToRecover)
{
    objects(source).writeOnce(getGenerationEndName(3), GenerationEnd{"disabled", {}});
    EXPECT_EQ(getError(zk), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_FALSE(zk->exists("/t"));

    loseTable();
    objects(source).writeOnce("end", IncarnationEnd{"dropped", lost_root_id, {}, {}});
    EXPECT_EQ(getError(zk), ErrorCodes::BAD_ARGUMENTS);

    /// Two tables with the same path in two Keepers, and both are lost.
    loseTable();
    const String second(32, '7');
    addTable(second);
    auto state = lost(1);
    state.state.incarnation = second;
    state.state.parts.clear();
    state.records.clear();
    objects(second).writeOnce(getGenerationStartName(3), GenerationStart{writeFirstState(objects(second), std::move(state)).toString(), {}});
    EXPECT_EQ(getError(zk), ErrorCodes::BAD_ARGUMENTS);
    EXPECT_FALSE(zk->exists("/t"));
}

}
}
