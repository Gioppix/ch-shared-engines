#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/SharedThreadPools.h>
#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <Storages/SharedMergeTree/RecoveryRight.h>
#include <Storages/SharedMergeTree/SharedMergeTreeRecoveryObjects.h>
#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>


using namespace DB;
using namespace DB::SharedMergeTree;

namespace
{

/// The incarnations and the ids of the roots.
const String a(32, 'a');
const String b(32, 'b');
const String c(32, 'c');
const String lost(32, 'd');
const String first_root(32, '1');
const String second_root(32, '2');
const String third_root(32, '3');
const String fourth_root(32, '4');

class SharedMergeTreeRecoveryRightTest : public ::testing::Test
{
protected:
    std::unique_ptr<Poco::TemporaryFile> directory = createTemporaryFile(std::filesystem::temp_directory_path());
    ObjectStoragePtr storage;

    void SetUp() override
    {
        getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        std::filesystem::create_directories(directory->path());
        storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test", directory->path(), /*read_only_=*/ false));
        for (const auto & [incarnation, root] : {std::pair{a, first_root}, {b, second_root}, {c, third_root}, {lost, fourth_root}})
        {
            objects(incarnation).write("table", TableObject{incarnation, "/t", "/smt", root, 16, 1, {}});
            objects(incarnation).writeOnce(getGenerationStartName(1), GenerationStart{StateName{true, 1, 0, String(32, '0')}.toString(), {}});
        }
    }

    SharedMergeTreeRecoveryObjects objects(const String & incarnation) const
    {
        return {storage, directory->path() + "/recovery/" + incarnation + "/", ReadSettings{}, WriteSettings{}};
    }

    void end(const String & incarnation, const String & root, const std::optional<String> & successor) const
    {
        objects(incarnation).writeOnce(incarnation_end_name, IncarnationEnd{
            .decision = successor ? "successor" : "dropped", .root_id = root, .successor = successor, .extensions = {}});
    }

    void decideAfterDrop(const String & incarnation, const String & root, const std::optional<String> & successor) const
    {
        objects(incarnation).writeOnce(after_drop_name, AfterDrop{
            .decision = successor ? "successor" : "deleted", .root_id = root, .successor = successor, .extensions = {}});
    }

    /// `a` was recovered as `b` in the second Keeper, and that as `c` in the third one. The fourth one has tried it with `a`, too.
    void recoverTwice() const
    {
        end(a, second_root, b);
        objects(b).write("predecessors", Predecessors{{{a, first_root, 16}}, {}});
        end(b, third_root, c);
        objects(c).write("predecessors", Predecessors{{{a, first_root, 16}, {b, second_root, 16}}, {}});
        objects(lost).write("predecessors", Predecessors{{{a, first_root, 16}}, {}});
    }

    RecoveryRight find(const String & incarnation, const String & root) const
    {
        return findRecoveryRight(incarnation, root, [this](const String & other) { return objects(other); });
    }

    bool mayDelete(const String & incarnation, const String & root) const { return find(incarnation, root).obstacle.empty(); }

    /// Nobody but this root may delete anything of these incarnations.
    void expectOnly(const Strings & incarnations, const String & expected) const
    {
        for (const auto & incarnation : incarnations)
            for (const auto & root : {first_root, second_root, third_root, fourth_root})
                EXPECT_EQ(mayDelete(incarnation, root), root == expected) << incarnation << " " << root;
    }

    bool hasGivenUp(const String & incarnation, bool is_registered) const
    {
        return hasGivenUpReferences(incarnation, is_registered, [this](const String & other) { return objects(other); });
    }
};

}

TEST_F(SharedMergeTreeRecoveryRightTest, RecoveredTwice)
{
    recoverTwice();
    /// The last one is still in use.
    expectOnly({a, b, lost}, third_root);
    expectOnly({c}, "");
    EXPECT_EQ(find(a, third_root).successor, b);
    EXPECT_FALSE(find(a, third_root).is_lost_attempt);
    EXPECT_TRUE(find(lost, third_root).is_lost_attempt);
    for (const auto & incarnation : {a, b, lost})
        EXPECT_EQ(find(incarnation, third_root).last_incarnation, c);
    EXPECT_FALSE(find(a, first_root).last_incarnation);

    /// Somebody begins to recover it, and then the right goes on to them.
    objects(c).writeOnce(getGenerationEndName(1), GenerationEnd{.decision = "closed", .extensions = {}});
    expectOnly({a, b, c, lost}, "");
    const String next(32, 'e');
    objects(next).write("table", TableObject{next, "/t", "/smt", fourth_root, 16, 1, {}});
    objects(next).write("predecessors", Predecessors{{{a, first_root, 16}, {b, second_root, 16}, {c, third_root, 16}}, {}});
    objects(next).writeOnce(getGenerationStartName(1), GenerationStart{StateName{true, 1, 0, String(32, '0')}.toString(), {}});
    end(c, fourth_root, next);
    expectOnly({a, b, c, lost}, fourth_root);
}

TEST_F(SharedMergeTreeRecoveryRightTest, Dropped)
{
    recoverTwice();
    end(c, third_root, {});
    expectOnly({a, b, c, lost}, third_root);
    EXPECT_FALSE(find(c, third_root).is_deleted);
    for (const auto & incarnation : {a, b, c, lost})
        EXPECT_EQ(find(incarnation, third_root).last_incarnation, c);

    /// Nothing but the objects that are never deleted is left of them.
    for (const auto & incarnation : {a, b, c, lost})
        ASSERT_TRUE(objects(incarnation).remove({"table"}));
    expectOnly({a, b, c, lost}, third_root);

    decideAfterDrop(c, third_root, {});
    EXPECT_TRUE(find(c, third_root).is_deleted);
    /// Nobody can need an object of them any more, so everybody may delete what is left.
    for (const auto & incarnation : {a, b, c, lost})
    {
        for (const auto & root : {first_root, second_root, third_root, fourth_root})
        {
            const auto right = find(incarnation, root);
            EXPECT_EQ(right.obstacle, "") << incarnation << " " << root;
            EXPECT_FALSE(right.last_incarnation);
            EXPECT_TRUE(right.is_last_dropped);
            EXPECT_FALSE(right.is_dropped_by_another_root);
            EXPECT_EQ(right.owner, third_root);
        }
    }
}

/// Another root may not delete anything before the decision, but it may decide. This is only about the incarnation that was dropped itself.
TEST_F(SharedMergeTreeRecoveryRightTest, DroppedByAnotherRoot)
{
    recoverTwice();
    auto check = [&](const Strings & by_another)
    {
        for (const auto & incarnation : {a, b, c, lost})
            for (const auto & root : {first_root, second_root, third_root, fourth_root})
                EXPECT_EQ(find(incarnation, root).is_dropped_by_another_root, root != third_root && std::ranges::contains(by_another, incarnation))
                    << incarnation << " " << root;
    };
    /// The last one is a table.
    check({});
    for (const auto & incarnation : {a, b, c, lost})
        EXPECT_FALSE(find(incarnation, first_root).is_last_dropped);

    end(c, third_root, {});
    check({c});
    for (const auto & incarnation : {a, b, c, lost})
        EXPECT_TRUE(find(incarnation, first_root).is_last_dropped);
    EXPECT_NE(find(c, first_root).obstacle, "");

    /// Somebody was faster and has brought it back.
    const String next(32, 'e');
    objects(next).write("predecessors", Predecessors{{{a, first_root, 16}, {b, second_root, 16}, {c, third_root, 16}}, {}});
    objects(next).writeOnce(getGenerationStartName(1), GenerationStart{StateName{true, 1, 0, String(32, '0')}.toString(), {}});
    decideAfterDrop(c, fourth_root, next);
    decideAfterDrop(c, third_root, {});
    check({});
    EXPECT_FALSE(find(c, first_root).is_last_dropped);
    expectOnly({a, b, c, lost}, fourth_root);
}

TEST_F(SharedMergeTreeRecoveryRightTest, CameBackAfterDrop)
{
    end(a, first_root, {});
    expectOnly({a}, first_root);
    for (const auto & attempt : {b, lost})
        objects(attempt).write("predecessors", Predecessors{{{a, first_root, 16}}, {}});
    /// Both are still being built, and one of them can win.
    expectOnly({b, lost}, "");
    EXPECT_FALSE(hasGivenUp(b, true));
    decideAfterDrop(a, second_root, b);
    expectOnly({a, lost}, second_root);
    EXPECT_EQ(find(a, second_root).successor, b);
    EXPECT_TRUE(find(lost, second_root).is_lost_attempt);
    EXPECT_TRUE(hasGivenUp(lost, true));
    expectOnly({b}, "");
    EXPECT_FALSE(hasGivenUp(b, true));
}

TEST_F(SharedMergeTreeRecoveryRightTest, AttemptsOfDeletedTable)
{
    objects(b).write("predecessors", Predecessors{{{a, first_root, 16}}, {}});
    end(a, first_root, {});
    expectOnly({b}, "");
    decideAfterDrop(a, first_root, {});
    for (const auto & root : {first_root, second_root})
    {
        EXPECT_TRUE(mayDelete(a, root));
        EXPECT_TRUE(mayDelete(b, root));
    }
    EXPECT_TRUE(find(b, first_root).is_lost_attempt);

    /// Whoever decides to delete a table names the root that has dropped it.
    end(c, third_root, {});
    decideAfterDrop(c, fourth_root, {});
    EXPECT_THROW(find(c, third_root), Exception);
}

TEST_F(SharedMergeTreeRecoveryRightTest, WrongObjects)
{
    /// Without any decision it is a table that is in use.
    expectOnly({a}, "");
    objects(b).write("predecessors", Predecessors{{{a, first_root, 16}}, {}});
    expectOnly({b}, "");
    /// It is the winner.
    end(a, second_root, b);
    expectOnly({b}, "");

    end(b, second_root, a);
    EXPECT_THROW(find(a, second_root), Exception);
    end(lost, fourth_root, c);
    end(c, third_root, {});
    EXPECT_THROW(find(lost, fourth_root), Exception);
}

TEST_F(SharedMergeTreeRecoveryRightTest, GivenUpReferences)
{
    /// In use, or everything is missing, for example because the prefix is wrong.
    EXPECT_FALSE(hasGivenUp(a, false));
    EXPECT_FALSE(hasGivenUp(String(32, 'f'), false));
    objects(lost).write("predecessors", Predecessors{{{a, first_root, 16}}, {}});
    EXPECT_FALSE(hasGivenUp(lost, true));

    end(a, second_root, b);
    /// Nobody has released `a`, and the attempt was not found yet.
    for (const auto & incarnation : {a, lost})
    {
        EXPECT_FALSE(hasGivenUp(incarnation, false));
        EXPECT_TRUE(hasGivenUp(incarnation, true));
        ASSERT_TRUE(objects(incarnation).remove({"table"}));
        EXPECT_TRUE(hasGivenUp(incarnation, false));
    }

    /// It can come back until the decision.
    end(b, second_root, {});
    EXPECT_FALSE(hasGivenUp(b, true));
    decideAfterDrop(b, second_root, {});
    EXPECT_TRUE(hasGivenUp(b, true));
    ASSERT_TRUE(objects(b).remove({"table"}));
    EXPECT_TRUE(hasGivenUp(b, false));
}
