#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/SharedThreadPools.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageMergeTree.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <Poco/AutoPtr.h>
#include <Poco/ConsoleChannel.h>
#include <Poco/Logger.h>

#include <filesystem>

using namespace DB;

/// `LOGICAL_ERROR` aborts in such builds, and the message is only in the log.
#ifdef DEBUG_OR_SANITIZER_BUILD
#define EXPECT_LOGICAL_ERROR(statement, message) \
    EXPECT_DEATH( \
    { \
        Poco::Logger::root().setChannel(Poco::AutoPtr<Poco::ConsoleChannel>(new Poco::ConsoleChannel)); \
        statement; \
    }, message)
#else
#define EXPECT_LOGICAL_ERROR(statement, message) EXPECT_THROW(statement, Exception)
#endif

namespace
{

class ApplyPartChangesTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        MainThreadStatus::getInstance();
        tryRegisterFunctions();
        tryRegisterAggregateFunctions();
        getActivePartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        getOutdatedPartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        getUnexpectedPartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        getPartsCleaningThreadPool().initializeWithDefaultSettingsIfNotInitialized();

        context = Context::createCopy(getContext().context);

        StorageInMemoryMetadata metadata;
        ColumnsDescription columns;
        columns.add(ColumnDescription("id", make_intrusive<DataTypeUInt64>()));
        metadata.setColumns(columns);

        auto order_by_ast = makeASTFunction("tuple");
        metadata.sorting_key = KeyDescription::getKeyFromAST(order_by_ast, metadata.columns, {}, context);
        metadata.primary_key = KeyDescription::getKeyFromAST(order_by_ast, metadata.columns, {}, context);
        metadata.primary_key.definition_ast = nullptr;
        metadata.partition_key = KeyDescription::getKeyFromAST(make_intrusive<ASTIdentifier>("id"), metadata.columns, {}, context);

        auto partition_key = metadata.partition_key.expression_list_ast->clone();
        metadata.minmax_count_projection.emplace(ProjectionDescription::getMinMaxCountProjection(
            columns, partition_key, metadata.getColumnsRequiredForPartitionKey(),
            metadata.primary_key, metadata.sorting_key, &metadata.partition_key, context));

        const String name = ::testing::UnitTest::GetInstance()->current_test_info()->name();
        relative_path = "store/test_apply_part_changes_" + std::to_string(::getpid()) + "_" + name + "/";
        table = std::make_shared<StorageMergeTree>(
            StorageID("test_db", name), relative_path, metadata, LoadingStrictnessLevel::ATTACH, context,
            /*date_column_name=*/ "", MergeTreeData::MergingParams{}, std::make_unique<MergeTreeSettings>(context->getMergeTreeSettings()));
    }

    void TearDown() override
    {
        table->flushAndShutdown();
        table.reset();
        std::error_code ec;
        std::filesystem::remove_all(std::filesystem::path(context->getPath()) / relative_path, ec);
    }

    /// The partition of the part consists of rows with this value.
    MergeTreeData::MutableDataPartPtr makePart(const String & name, UInt64 value, size_t rows) const
    {
        auto column = ColumnUInt64::create(rows, value);
        BlockWithPartition block(
            std::make_shared<Block>(Block{ColumnWithTypeAndName(std::move(column), make_intrusive<DataTypeUInt64>(), "id")}), Row{value});

        auto metadata_handle = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
        const StorageMetadataPtr metadata_snapshot = metadata_handle;
        auto temp_part = MergeTreeDataWriter(*table).writeTempPart(block, metadata_snapshot, context);
        temp_part->finalize();

        auto part = temp_part->part;
        part->info = MergeTreePartInfo::fromPartName(name, table->format_version);
        part->setName(name);
        part->getDataPartStorage().commitTransaction();
        part->renameTo(name, /*remove_new_dir_if_exists=*/ false);
        part->is_temp = false;
        return part;
    }

    void apply(MergeTreeData::MutableDataPartsVector added, const MergeTreeData::DataPartsVector & removed) const
    {
        auto lock = table->lockParts();
        table->applyPartChanges(added, removed, lock);
    }

    Strings getActive() const
    {
        Strings res;
        for (const auto & part : table->getDataPartsVectorForInternalUsage())
            res.push_back(part->name);
        return res;
    }

    ContextMutablePtr context;
    String relative_path;
    std::shared_ptr<StorageMergeTree> table;
};

using ApplyPartChangesDeathTest = ApplyPartChangesTest;

}

TEST_F(ApplyPartChangesTest, AddsAndRemovesInOneStep)
{
    auto first = makePart("1_1_1_0", 1, 10);
    auto second = makePart("1_2_2_0", 1, 20);
    auto other = makePart("2_1_1_0", 2, 5);
    apply({first, second, other}, {});
    EXPECT_EQ(getActive(), (Strings{"1_1_1_0", "1_2_2_0", "2_1_1_0"}));
    EXPECT_EQ(table->getTotalActiveSizeInRows(), 35);

    /// One part is replaced, and one disappears without a replacement.
    auto merged = makePart("1_1_2_1", 1, 30);
    apply({merged}, {first, second, other});
    EXPECT_EQ(getActive(), (Strings{"1_1_2_1"}));
    EXPECT_EQ(table->getTotalActiveSizeInRows(), 30);
    EXPECT_EQ(first->getState(), MergeTreeDataPartState::Outdated);
    EXPECT_EQ(other->getState(), MergeTreeDataPartState::Outdated);

    apply({}, {merged});
    EXPECT_EQ(getActive(), Strings{});
    EXPECT_EQ(table->getTotalActiveSizeInRows(), 0);
}

TEST_F(ApplyPartChangesDeathTest, RefusesWhatDoesNotFit)
{
    auto first = makePart("1_1_1_0", 1, 10);
    auto second = makePart("1_2_2_0", 1, 20);
    apply({first, second}, {});

    auto merged = makePart("1_1_3_1", 1, 30);
    EXPECT_LOGICAL_ERROR(apply({merged}, {first}), "covers the part 1_2_2_0");

    auto unknown = makePart("1_5_5_0", 1, 1);
    EXPECT_LOGICAL_ERROR(apply({}, {unknown}), "Cannot remove the part 1_5_5_0");

    auto overlapping = makePart("1_5_6_1", 1, 1);
    EXPECT_LOGICAL_ERROR(apply({unknown, overlapping}, {}), "The added parts 1_5_5_0 and 1_5_6_1 overlap");

    apply({merged}, {first, second});
    auto covered = makePart("1_3_3_0", 1, 20);
    EXPECT_LOGICAL_ERROR(apply({covered}, {}), "The added part 1_3_3_0 is covered by the part 1_1_3_1");

    /// The partition ID is right, but the value is not.
    auto wrong_partition = makePart("1_7_7_0", 2, 1);
    EXPECT_THROW(apply({wrong_partition}, {}), Exception);

    /// None of this has changed anything, so a part that was refused can be added later.
    EXPECT_EQ(getActive(), (Strings{"1_1_3_1"}));
    EXPECT_EQ(table->getTotalActiveSizeInRows(), 30);
    apply({unknown}, {});
    EXPECT_EQ(getActive(), (Strings{"1_1_3_1", "1_5_5_0"}));
}
