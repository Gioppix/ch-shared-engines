#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/DiskObjectStorageTransaction.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Cache/MetadataStorageFromCacheObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Local/MetadataStorageFromDisk.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Memory/MetadataStorageFromMemory.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/ObjectStorageRouter.h>
#include <Disks/DiskLocal.h>
#include <Common/Exception.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Poco/TemporaryFile.h>
#include <Poco/Util/XMLConfiguration.h>

#include <gtest/gtest.h>

#include <filesystem>

namespace fs = std::filesystem;
using namespace DB;

namespace
{

std::shared_ptr<MetadataStorageFromMemory> makeWritableStorage()
{
    return std::make_shared<MetadataStorageFromMemory>(
        "/", createObjectStorageKeyGeneratorByPrefix("test-prefix/"));
}

/// The caller chooses the keys and owns the blobs.
std::shared_ptr<MetadataStorageFromMemory> makeStorageWithExternalOwner()
{
    return std::make_shared<MetadataStorageFromMemory>(
        "/", nullptr, [](const std::string & path) { return ObjectStorageKey::createAsAbsolute("blobs/" + path); });
}

StoredObjects singleObject(const String & remote_path, const String & local_path, uint64_t bytes_size)
{
    return {StoredObject(remote_path, local_path, bytes_size)};
}

std::shared_ptr<MetadataStorageFromMemoryTransaction> typed(const MetadataTransactionPtr & tx)
{
    auto result = std::dynamic_pointer_cast<MetadataStorageFromMemoryTransaction>(tx);
    EXPECT_TRUE(result);
    return result;
}

std::shared_ptr<MetadataStorageFromMemoryTransaction> memoryTransactionOf(const DiskTransactionPtr & tx)
{
    auto * object_tx = dynamic_cast<DiskObjectStorageTransaction *>(tx.get());
    EXPECT_TRUE(object_tx);
    return typed(object_tx->getMetadataTransaction());
}

std::vector<String> takePendingOwnRemovals(const MetadataTransactionPtr & tx)
{
    return typed(tx)->takePendingOwnRemovals();
}

std::vector<String> takePendingOwnRemovals(const DiskTransactionPtr & tx)
{
    return memoryTransactionOf(tx)->takePendingOwnRemovals();
}

std::unordered_map<String, Locations> takeReplicationRecords(const MetadataTransactionPtr & tx)
{
    return typed(tx)->takeReplicationRecords();
}

}

TEST(MetadataStorageFromMemory, OverwriteReleasesCreatedBlob)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("a.bin", singleObject("blobs/first", "a.bin", 10));
    tx->createMetadataFile("a.bin", singleObject("blobs/second", "a.bin", 20));

    EXPECT_TRUE(storage->existsFile("a.bin"));
    EXPECT_EQ(storage->getFileSize("a.bin"), 20u);
    EXPECT_EQ(storage->getStorageObjects("a.bin").at(0).remote_path, "blobs/second");

    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{"blobs/first"});
    /// The accumulator is take-out.
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());
}

TEST(MetadataStorageFromMemory, OverwriteDropsSharedBlob)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();
    tx->createMetadataFile("a.bin", singleObject("blobs/shared", "a.bin", 10));
    tx->incrementBlobRefCount("blobs/shared");

    tx->createMetadataFile("a.bin", singleObject("blobs/fresh", "a.bin", 20));

    /// The shared blob belongs to another owner: it must not be scheduled for deletion.
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());
    EXPECT_EQ(storage->getStorageObjects("a.bin").at(0).remote_path, "blobs/fresh");
    /// The rewrite replaced the record, so the share mark is gone with it.
    EXPECT_EQ(storage->getHardlinkCount("a.bin"), 0u);
}

TEST(MetadataStorageFromMemory, InlineOverwriteReleasesCreatedBlob)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    /// A same-transaction rewrite of a blob-backed file by an inline one must reclaim the blob.
    tx->createMetadataFile("a.bin", singleObject("blobs/first", "a.bin", 10));
    tx->writeInlineDataToFile("a.bin", "tiny");

    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{"blobs/first"});
    EXPECT_EQ(storage->readInlineDataToString("a.bin"), "tiny");
    EXPECT_EQ(storage->getFileSize("a.bin"), 4u);
    EXPECT_TRUE(storage->getStorageObjects("a.bin").empty());
}

TEST(MetadataStorageFromMemory, UnlinkFileRouting)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("created_removed.bin", singleObject("blobs/created_removed", "created_removed.bin", 1));
    tx->createMetadataFile("created_kept.bin", singleObject("blobs/created_kept", "created_kept.bin", 1));
    tx->createMetadataFile("shared.bin", singleObject("blobs/shared", "shared.bin", 1));
    tx->incrementBlobRefCount("blobs/shared");

    tx->unlinkFile("created_removed.bin", /*if_exists=*/false, /*should_remove_objects=*/true);
    tx->unlinkFile("created_kept.bin", /*if_exists=*/false, /*should_remove_objects=*/false);
    tx->unlinkFile("shared.bin", /*if_exists=*/false, /*should_remove_objects=*/true);
    tx->unlinkFile("no_such_file.bin", /*if_exists=*/true, /*should_remove_objects=*/true);

    EXPECT_THROW(tx->unlinkFile("no_such_file.bin", /*if_exists=*/false, /*should_remove_objects=*/true), Exception);

    /// Only the owned record removed with should_remove_objects=true releases its blob.
    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{"blobs/created_removed"});
    EXPECT_FALSE(storage->existsFile("created_removed.bin"));
    EXPECT_FALSE(storage->existsFile("created_kept.bin"));
    EXPECT_FALSE(storage->existsFile("shared.bin"));
}

TEST(MetadataStorageFromMemory, MoveDirectoryRekeysSubtree)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createDirectory("sub.tmp");
    tx->createMetadataFile("sub.tmp/a.bin", singleObject("blobs/a", "sub.tmp/a.bin", 1));
    tx->writeInlineDataToFile("sub.tmp/b.txt", "b");
    tx->createMetadataFile("other.bin", singleObject("blobs/other", "other.bin", 1));

    tx->moveDirectory("sub.tmp", "sub");

    EXPECT_FALSE(storage->existsDirectory("sub.tmp"));
    EXPECT_TRUE(storage->existsDirectory("sub"));
    EXPECT_TRUE(storage->existsFile("sub/a.bin"));
    EXPECT_TRUE(storage->existsFile("sub/b.txt"));
    EXPECT_FALSE(storage->existsFile("sub.tmp/a.bin"));
    EXPECT_TRUE(storage->existsFile("other.bin"));

    EXPECT_EQ(storage->listDirectory(""), (std::vector<String>{"other.bin", "sub"}));
    EXPECT_EQ(storage->getStorageObjects("sub/a.bin").at(0).local_path, "sub/a.bin");

    /// A rename is not a removal: nothing is scheduled for deletion.
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());

    EXPECT_THROW(tx->moveDirectory("no_such_dir", "somewhere"), Exception);
    tx->createDirectory("other.tmp");
    EXPECT_THROW(tx->moveDirectory("other.tmp", "sub"), Exception);
}

TEST(MetadataStorageFromMemory, MoveDirectoryDoesNotTouchSimilarlyNamedSibling)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createDirectory("sub");
    tx->createDirectory("sub2");
    tx->createMetadataFile("sub/a.bin", singleObject("blobs/a", "sub/a.bin", 1));
    tx->createMetadataFile("sub2/b.bin", singleObject("blobs/b", "sub2/b.bin", 1));

    tx->moveDirectory("sub", "renamed");

    EXPECT_TRUE(storage->existsFile("renamed/a.bin"));
    EXPECT_TRUE(storage->existsFile("sub2/b.bin"));
    EXPECT_FALSE(storage->existsFile("renamed2/b.bin"));
}

TEST(MetadataStorageFromMemory, EmptyFileHasNoBlobAndNoInlineData)
{
    auto storage = makeWritableStorage();
    ASSERT_TRUE(storage->supportsEmptyFilesWithoutBlobs());

    auto tx = storage->createTransaction();
    tx->createMetadataFile("empty.bin", /*objects=*/{});

    EXPECT_TRUE(storage->existsFile("empty.bin"));
    EXPECT_EQ(storage->getFileSize("empty.bin"), 0u);
    EXPECT_TRUE(storage->getStorageObjects("empty.bin").empty());
    EXPECT_TRUE(storage->readInlineDataToString("empty.bin").empty());
}

TEST(MetadataStorageFromMemory, MoveFileSemantics)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("from.bin", singleObject("blobs/from", "from.bin", 5));
    tx->createMetadataFile("occupied.bin", singleObject("blobs/occupied", "occupied.bin", 5));

    EXPECT_THROW(tx->moveFile("no_such.bin", "to.bin"), Exception);
    EXPECT_THROW(tx->moveFile("from.bin", "occupied.bin"), Exception);

    tx->moveFile("from.bin", "to.bin");
    EXPECT_FALSE(storage->existsFile("from.bin"));
    EXPECT_TRUE(storage->existsFile("to.bin"));
    EXPECT_EQ(storage->getStorageObjects("to.bin").at(0).remote_path, "blobs/from");
    EXPECT_EQ(storage->getStorageObjects("to.bin").at(0).local_path, "to.bin");

    /// A move is not a removal.
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());
}

TEST(MetadataStorageFromMemory, ReplaceFileOverwritesDestination)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("from.bin", singleObject("blobs/from", "from.bin", 5));
    tx->createMetadataFile("occupied.bin", singleObject("blobs/occupied", "occupied.bin", 5));

    tx->replaceFile("from.bin", "occupied.bin");

    EXPECT_FALSE(storage->existsFile("from.bin"));
    EXPECT_TRUE(storage->existsFile("occupied.bin"));
    EXPECT_EQ(storage->getStorageObjects("occupied.bin").at(0).remote_path, "blobs/from");
    EXPECT_EQ(storage->getStorageObjects("occupied.bin").at(0).local_path, "occupied.bin");
    /// The overwritten record's blob is queued for disposal.
    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{"blobs/occupied"});

    /// Replacing onto a free name is a plain move.
    tx->replaceFile("occupied.bin", "free.bin");
    EXPECT_TRUE(storage->existsFile("free.bin"));
    EXPECT_FALSE(storage->existsFile("occupied.bin"));

    EXPECT_THROW(tx->replaceFile("no_such.bin", "x.bin"), Exception);
}

TEST(MetadataStorageFromMemory, RemoveRecursiveHonorsPredicate)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createDirectory("sub");
    tx->createMetadataFile("sub/kept.bin", singleObject("blobs/kept", "sub/kept.bin", 1));
    tx->createMetadataFile("sub/removed.bin", singleObject("blobs/removed", "sub/removed.bin", 1));
    tx->createMetadataFile("outside.bin", singleObject("blobs/outside", "outside.bin", 1));

    /// The predicate receives paths relative to the removed root.
    tx->removeRecursive("sub", [](const std::string & path) { return path == "removed.bin"; });

    EXPECT_FALSE(storage->existsDirectory("sub"));
    EXPECT_FALSE(storage->existsFile("sub/kept.bin"));
    EXPECT_FALSE(storage->existsFile("sub/removed.bin"));
    EXPECT_TRUE(storage->existsFile("outside.bin"));
    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{"blobs/removed"});
}

TEST(MetadataStorageFromMemory, ReplicationRecordsAccumulate)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->recordBlobsReplication(StoredObject("blobs/a", "a.bin", 1), {"eu-west-1", "us-east-1"});
    tx->recordBlobsReplication(StoredObject("blobs/b", "b.bin", 1), {"eu-west-1"});
    tx->recordBlobsReplication(StoredObject("blobs/c", "c.bin", 1), /*missing_locations=*/{});

    auto records = takeReplicationRecords(tx);
    ASSERT_EQ(records.size(), 2u);
    EXPECT_EQ(records.at("blobs/a"), (Locations{"eu-west-1", "us-east-1"}));
    EXPECT_EQ(records.at("blobs/b"), Locations{"eu-west-1"});

    EXPECT_TRUE(takeReplicationRecords(tx).empty());
}

TEST(MetadataStorageFromMemory, DirectoriesAndSubdirectoryListing)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    /// An explicitly created empty directory must exist.
    tx->createDirectory("empty.dir");
    EXPECT_TRUE(storage->existsDirectory("empty.dir"));
    EXPECT_TRUE(storage->existsFileOrDirectory("empty.dir"));
    EXPECT_FALSE(storage->existsFile("empty.dir"));
    EXPECT_NO_THROW(storage->getLastModified("empty.dir"));
    EXPECT_NO_THROW(storage->getLastChanged("empty.dir"));
    EXPECT_THROW(storage->getLastModified("missing.dir"), Exception);

    tx->createDirectory("sub.dir");
    tx->createMetadataFile("sub.dir/a.bin", singleObject("blobs/a", "sub.dir/a.bin", 1));
    EXPECT_TRUE(storage->existsDirectory("sub.dir"));

    tx->createMetadataFile("root.bin", singleObject("blobs/root", "root.bin", 1));

    /// listDirectory returns direct children only, files and directories alike.
    EXPECT_EQ(storage->listDirectory(""), (std::vector<String>{"empty.dir", "root.bin", "sub.dir"}));
    EXPECT_EQ(storage->listDirectory("sub.dir"), std::vector<String>{"sub.dir/a.bin"});

    /// The iterator yields both files and subdirectories; `existsFile` distinguishes them.
    std::vector<String> root_files;
    std::vector<String> root_dirs;
    for (auto it = storage->iterateDirectory(""); it->isValid(); it->next())
        (storage->existsFile(it->path()) ? root_files : root_dirs).push_back(it->name());
    EXPECT_EQ(root_files, std::vector<String>{"root.bin"});
    EXPECT_EQ(root_dirs, (std::vector<String>{"empty.dir", "sub.dir"}));

    std::vector<String> subdir_files;
    for (auto it = storage->iterateDirectory("sub.dir"); it->isValid(); it->next())
        if (storage->existsFile(it->path()))
            subdir_files.push_back(it->name());
    EXPECT_EQ(subdir_files, std::vector<String>{"a.bin"});

    tx->removeDirectory("empty.dir");
    EXPECT_FALSE(storage->existsDirectory("empty.dir"));
}

TEST(MetadataStorageFromMemory, RemoveDirectoryValidatesTarget)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("file.bin", singleObject("blobs/file", "file.bin", 1));
    tx->createDirectory("dir");

    EXPECT_THROW(tx->removeDirectory("no_such"), Exception);
    EXPECT_THROW(tx->removeDirectory("file.bin"), Exception);
    EXPECT_THROW(tx->removeDirectory("file.bin/no_such"), Exception);

    tx->removeDirectory("dir");
    EXPECT_FALSE(storage->existsDirectory("dir"));
}

TEST(MetadataStorageFromMemory, PathTopologyIsEnforced)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("file.bin", singleObject("blobs/file", "file.bin", 1));

    /// A file or directory can only be created under an existing directory.
    EXPECT_THROW(tx->createMetadataFile("missing/a.bin", singleObject("blobs/a", "missing/a.bin", 1)), Exception);
    EXPECT_THROW(tx->writeInlineDataToFile("missing/b.txt", "b"), Exception);
    EXPECT_THROW(tx->createDirectory("missing/sub"), Exception);

    /// A file component cannot act as a directory.
    EXPECT_THROW(tx->createMetadataFile("file.bin/a.bin", singleObject("blobs/a", "file.bin/a.bin", 1)), Exception);
    EXPECT_THROW(tx->createDirectory("file.bin"), Exception);
    EXPECT_THROW(tx->createDirectoryRecursive("file.bin/sub"), Exception);

    /// Moves land under existing directories only.
    EXPECT_THROW(tx->moveFile("file.bin", "missing/file.bin"), Exception);
    EXPECT_THROW(tx->replaceFile("file.bin", "missing/file.bin"), Exception);

    tx->createDirectoryRecursive("a/b/c");
    EXPECT_TRUE(storage->existsDirectory("a/b/c"));

    /// A directory cannot move under itself.
    EXPECT_THROW(tx->moveDirectory("a", "a/b/d"), Exception);

    /// An existing directory is kept as is.
    tx->createDirectory("a");
    EXPECT_TRUE(storage->existsDirectory("a/b/c"));

    EXPECT_TRUE(storage->existsFile("file.bin"));
}

TEST(MetadataStorageFromMemory, IncrementBlobRefCountBumpsHardlinkCount)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("shared.bin", singleObject("blobs/shared", "shared.bin", 1));
    tx->createMetadataFile("own.bin", singleObject("blobs/own", "own.bin", 1));

    tx->incrementBlobRefCount("blobs/shared");
    tx->incrementBlobRefCount("blobs/shared");
    EXPECT_EQ(storage->getHardlinkCount("shared.bin"), 2u);
    EXPECT_EQ(storage->getHardlinkCount("own.bin"), 0u);

    tx->decrementBlobRefCount("blobs/shared");
    EXPECT_EQ(storage->getHardlinkCount("shared.bin"), 1u);

    /// A blob no record references cannot be counted; a missing file cannot be queried.
    EXPECT_THROW(tx->incrementBlobRefCount("blobs/unknown"), Exception);
    EXPECT_THROW(storage->getHardlinkCount("no_such_file.bin"), Exception);
}

TEST(MetadataStorageFromMemory, TransientBuildStateDetection)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();
    EXPECT_FALSE(storage->hasTransientBuildState());

    /// Plain records are content, not transient state.
    tx->createMetadataFile("owned.bin", singleObject("blobs/owned", "owned.bin", 1));
    EXPECT_FALSE(storage->hasTransientBuildState());

    /// Accumulators are transaction state and do not mark the storage.
    tx->recordBlobsReplication(StoredObject("blobs/owned", "owned.bin", 1), {"eu-west-1"});
    EXPECT_FALSE(storage->hasTransientBuildState());
    EXPECT_EQ(takeReplicationRecords(tx).size(), 1u);

    tx->createMetadataFile("shared.bin", singleObject("blobs/shared", "shared.bin", 1));
    tx->incrementBlobRefCount("blobs/shared");
    EXPECT_TRUE(storage->hasTransientBuildState());
    tx->decrementBlobRefCount("blobs/shared");
    EXPECT_FALSE(storage->hasTransientBuildState());

    tx->createMetadataFile("dropped.bin", singleObject("blobs/dropped", "dropped.bin", 1));
    tx->unlinkFile("dropped.bin", /*if_exists=*/false, /*should_remove_objects=*/true);
    EXPECT_FALSE(storage->hasTransientBuildState());
    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{"blobs/dropped"});
}

TEST(MetadataStorageFromMemory, HardLinkedBlobIsNeverReleased)
{
    auto storage = makeStorageWithExternalOwner();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("a.bin", singleObject("blobs/x", "a.bin", 3));
    tx->createHardLink("a.bin", "b.bin");

    const auto objects = storage->getStorageObjects("b.bin");
    ASSERT_EQ(objects.size(), 1u);
    EXPECT_EQ(objects.at(0).remote_path, "blobs/x");
    EXPECT_EQ(objects.at(0).local_path, "b.bin");
    EXPECT_EQ(objects.at(0).bytes_size, 3u);
    EXPECT_EQ(storage->getStorageObjects("a.bin").at(0).local_path, "a.bin");

    tx->unlinkFile("a.bin", /*if_exists=*/false, /*should_remove_objects=*/true);
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());
    EXPECT_EQ(storage->getFileSize("b.bin"), 3u);

    tx->unlinkFile("b.bin", /*if_exists=*/false, /*should_remove_objects=*/true);
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());
}

TEST(MetadataStorageFromMemory, HardLinkCopiesInlineData)
{
    auto storage = makeStorageWithExternalOwner();
    auto tx = storage->createTransaction();

    tx->writeInlineDataToFile("a.txt", "content");
    tx->createHardLink("a.txt", "b.txt");
    tx->unlinkFile("a.txt", /*if_exists=*/false, /*should_remove_objects=*/true);
    EXPECT_EQ(storage->readInlineDataToString("b.txt"), "content");
}

TEST(MetadataStorageFromMemory, HardLinkValidatesPaths)
{
    auto storage = makeStorageWithExternalOwner();
    auto tx = storage->createTransaction();

    tx->createMetadataFile("a.bin", singleObject("blobs/a", "a.bin", 1));
    tx->createMetadataFile("b.bin", singleObject("blobs/b", "b.bin", 1));

    EXPECT_THROW(tx->createHardLink("missing.bin", "c.bin"), Exception);
    EXPECT_THROW(tx->createHardLink("a.bin", "b.bin"), Exception);
    EXPECT_THROW(tx->createHardLink("a.bin", "missing_directory/c.bin"), Exception);

    EXPECT_EQ(storage->getStorageObjects("b.bin").at(0).remote_path, "blobs/b");

    /// A storage that deletes its blobs itself cannot share them.
    auto owner = makeWritableStorage();
    auto owner_tx = owner->createTransaction();
    owner_tx->createMetadataFile("a.bin", singleObject("blobs/a", "a.bin", 1));
    EXPECT_THROW(owner_tx->createHardLink("a.bin", "b.bin"), Exception);
    EXPECT_FALSE(owner->existsFile("b.bin"));
    owner_tx->unlinkFile("a.bin", /*if_exists=*/false, /*should_remove_objects=*/true);
    EXPECT_EQ(takePendingOwnRemovals(owner_tx), std::vector<String>{"blobs/a"});
}

TEST(MetadataStorageFromMemory, MountedDirectoryNeverReleasesBlobs)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();
    tx->createDirectory("table");

    storage->mountDirectory("table/all_1_1_0",
    {
        {.path = "data.bin", .objects = singleObject("blobs/1", "", 10), .inline_data = {}},
        {.path = "count.txt", .objects = {}, .inline_data = "42"},
        {.path = "p.proj/data.bin", .objects = singleObject("blobs/2", "", 20), .inline_data = {}},
        {.path = "empty.bin", .objects = {}, .inline_data = {}},
    });

    EXPECT_EQ(storage->listDirectory("table/all_1_1_0"), (std::vector<std::string>{
        "table/all_1_1_0/count.txt", "table/all_1_1_0/data.bin", "table/all_1_1_0/empty.bin", "table/all_1_1_0/p.proj"}));
    EXPECT_EQ(storage->getFileSize("table/all_1_1_0/data.bin"), 10u);
    EXPECT_EQ(storage->getFileSize("table/all_1_1_0/empty.bin"), 0u);
    EXPECT_EQ(storage->readInlineDataToString("table/all_1_1_0/count.txt"), "42");
    EXPECT_EQ(storage->getStorageObjects("table/all_1_1_0/p.proj/data.bin").at(0).local_path, "table/all_1_1_0/p.proj/data.bin");

    /// A second path to a mounted blob.
    storage->mountDirectory("table/all_2_2_0", {{.path = "data.bin", .objects = singleObject("blobs/1", "", 10), .inline_data = {}}});

    tx->removeRecursive("table/all_1_1_0", /*should_remove_objects=*/{});
    EXPECT_FALSE(storage->existsDirectory("table/all_1_1_0"));
    tx->removeRecursive("table/all_2_2_0", /*should_remove_objects=*/{});
    EXPECT_TRUE(takePendingOwnRemovals(tx).empty());
    tx->commit(NoCommitOptions{});
}

TEST(MetadataStorageFromMemory, FailedMountLeavesNothing)
{
    auto storage = makeWritableStorage();
    auto tx = storage->createTransaction();

    const VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files{
        {.path = "data.bin", .objects = singleObject("blobs/1", "", 10), .inline_data = {}}};
    storage->mountDirectory("part", files);

    /// The directory exists.
    EXPECT_THROW(storage->mountDirectory("part", {}), Exception);
    EXPECT_EQ(storage->getFileSize("part/data.bin"), 10u);

    /// The parent does not exist.
    EXPECT_THROW(storage->mountDirectory("missing/part", files), Exception);

    auto duplicate = files;
    duplicate.push_back(files.front());
    EXPECT_THROW(storage->mountDirectory("other", duplicate), Exception);
    EXPECT_FALSE(storage->existsDirectory("other"));

    /// A file is stored in blobs or inline, not both.
    auto contradictory = files;
    contradictory.front().inline_data = "42";
    EXPECT_THROW(storage->mountDirectory("other", contradictory), Exception);
    EXPECT_FALSE(storage->existsDirectory("other"));

    /// A file cannot be a directory of another file, whatever the order.
    for (const auto & paths : std::vector<std::vector<std::string>>{{"a", "a/b"}, {"a/b", "a"}})
    {
        VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> nested;
        for (const auto & path : paths)
            nested.push_back({.path = path, .objects = singleObject("blobs/2", "", 10), .inline_data = {}});
        EXPECT_THROW(storage->mountDirectory("other", nested), Exception);
        EXPECT_FALSE(storage->existsDirectory("other"));
    }

    /// Not a file inside the directory, or not under the name that it is listed with.
    for (const auto * path : {"", ".", "...", "/x", "a/", "a//x", "a/./x", "..", "../x", "a/../../x"})
    {
        auto invalid = files;
        invalid.push_back({.path = path, .objects = singleObject("blobs/2", "", 10), .inline_data = {}});
        EXPECT_THROW(storage->mountDirectory("other", invalid), Exception) << "Path '" << path << "'";
        EXPECT_FALSE(storage->existsDirectory("other"));
        EXPECT_FALSE(storage->existsFileOrDirectory("x"));
    }
    EXPECT_EQ(storage->listDirectory(""), std::vector<std::string>{"part"});
}

/// The replica that mounts a part sees the files under the same names as the one that wrote it.
TEST(MetadataStorageFromMemory, MountedFilesKeepTheirNames)
{
    const std::vector<std::string> names{"x", ".x", "x.bin", ".hidden/x.bin", ".hidden/..y", "p.proj/.x", "last."};

    auto writer = makeWritableStorage();
    auto tx = writer->createTransaction();
    for (const auto * directory : {"part", "part/.hidden", "part/p.proj"})
        tx->createDirectory(directory);

    VectorWithMemoryTracking<MetadataStorageFromMemory::MountedFile> files;
    for (const auto & name : names)
    {
        tx->createMetadataFile("part/" + name, singleObject("blobs/" + name, "part/" + name, 1));
        files.push_back({.path = name, .objects = singleObject("blobs/" + name, "", 1), .inline_data = {}});
    }

    auto reader = makeWritableStorage();
    reader->mountDirectory("part", files);

    for (const auto * directory : {"part", "part/.hidden", "part/p.proj"})
        EXPECT_EQ(reader->listDirectory(directory), writer->listDirectory(directory));
    for (const auto & name : names)
    {
        ASSERT_TRUE(reader->existsFile("part/" + name)) << name;
        EXPECT_EQ(reader->getStorageObjects("part/" + name).at(0).remote_path, "blobs/" + name);
    }
}

/// A real disk transaction bound to a memory metadata storage: uploads hit the real object
/// storage, metadata applies immediately.
class DiskObjectStorageOverMemoryMetadataTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        temp_dir = std::make_unique<Poco::TemporaryFile>();
        temp_dir->createDirectories();

        const String dir = temp_dir->path() + "/";
        object_storage = std::make_shared<LocalObjectStorage>(
            LocalObjectStorageSettings("test", dir + "blobs", /*read_only_=*/false));
        DiskPtr metadata_disk = std::make_shared<DiskLocal>("metadata_disk", dir + "metadata");
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration());
        auto metadata_storage = std::make_shared<MetadataStorageFromDisk>(
            metadata_disk, /*compatible_key_prefix=*/"/", object_storage->createKeyGenerator(), *config, /*config_prefix=*/"");

        std::unordered_map<Location, LocationInfo> cluster_registry = {{"main", {true, true, ""}}};
        std::unordered_map<Location, ObjectStoragePtr> object_storage_registry = {{"main", object_storage}};

        cluster = std::make_shared<ClusterConfiguration>("local_blobs", std::move(cluster_registry));
        object_storages = std::make_shared<ObjectStorageRouter>(std::move(object_storage_registry));

        disk = std::make_shared<DiskObjectStorage>(
            "local_blobs", cluster, std::move(metadata_storage), object_storages, nullptr, *config, "");
    }

    [[nodiscard]] size_t countBlobs() const
    {
        size_t count = 0;
        const String prefix = object_storage->getCommonKeyPrefix();
        if (!fs::exists(prefix))
            return 0;
        for (const auto & entry : fs::recursive_directory_iterator(prefix))
            if (entry.is_regular_file())
                ++count;
        return count;
    }

    std::unique_ptr<Poco::TemporaryFile> temp_dir;
    std::shared_ptr<LocalObjectStorage> object_storage;
    ClusterConfigurationPtr cluster;
    ObjectStorageRouterPtr object_storages;
    std::shared_ptr<DiskObjectStorage> disk;
};

/// Reports a keeper, as a keeper metadata storage does. The cache wrapper forwards everything else to the memory
/// metadata storage under it.
class MetadataStorageWithKeeperName : public MetadataStorageFromCacheObjectStorage
{
public:
    using MetadataStorageFromCacheObjectStorage::MetadataStorageFromCacheObjectStorage;
    std::string getZooKeeperName() const override { return "test_keeper"; }
};

/// `copyFile` copies natively only between disks with equal descriptions, so a disk wrapped with memory
/// metadata (the files of a blob-list part being backed up) describes itself as its base does.
TEST_F(DiskObjectStorageOverMemoryMetadataTest, WrappedDiskKeepsTheKeeperOfItsBase)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration());
    auto keeper_disk = std::make_shared<DiskObjectStorage>(
        "keeper_blobs",
        cluster,
        std::make_shared<MetadataStorageWithKeeperName>(
            std::make_shared<MetadataStorageFromMemory>("/", object_storage->createKeyGenerator()), object_storage),
        object_storages,
        nullptr,
        *config,
        "");

    auto wrapped = keeper_disk->wrapWithMemoryMetadata();
    EXPECT_EQ(wrapped->getDataSourceDescription().zookeeper_name, "test_keeper");
    EXPECT_EQ(wrapped->getDataSourceDescription(), keeper_disk->getDataSourceDescription());
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, WritesApplyEagerly)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = std::dynamic_pointer_cast<MetadataStorageFromMemory>(wrapped->getMetadataStorage());
    ASSERT_TRUE(memory);
    ASSERT_FALSE(memory->isReadOnly());
    ASSERT_TRUE(memory->appliesOperationsEagerly());

    auto tx = wrapped->createTransaction();

    {
        auto buf = tx->writeFile("data.bin", 4096, WriteMode::Rewrite, {});
        writeString("hello", *buf);
        buf->finalize();
    }

    /// The write is visible in the tree while the transaction is still open...
    EXPECT_TRUE(memory->existsFile("data.bin"));
    EXPECT_EQ(memory->getFileSize("data.bin"), 5u);
    auto objects = memory->getStorageObjects("data.bin");
    ASSERT_EQ(objects.size(), 1u);
    /// ...and the blob physically exists in the object storage.
    EXPECT_TRUE(fs::exists(objects.at(0).remote_path));

    EXPECT_EQ(memory->getHardlinkCount("data.bin"), 0u);

    /// An eagerly applied removal releases the created blob for pre-commit disposal.
    tx->removeFile("data.bin");
    EXPECT_FALSE(memory->existsFile("data.bin"));
    EXPECT_EQ(takePendingOwnRemovals(tx), std::vector<String>{objects.at(0).remote_path});

    /// The blob is still tracked by the transaction and reclaimed by undo.
    tx->undo();
    EXPECT_FALSE(fs::exists(objects.at(0).remote_path));
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, KeysAreChosenByPath)
{
    const String prefix = object_storage->getCommonKeyPrefix() + "/chosen/";
    size_t keys = 0;
    auto wrapped = disk->wrapWithMemoryMetadata([&](const std::string & path)
    {
        return ObjectStorageKey::createAsAbsolute(prefix + path + "." + std::to_string(keys++));
    });
    auto memory = wrapped->getMetadataStorage();

    auto tx = wrapped->createTransaction();
    tx->createDirectory("part");

    auto write = [&](const String & path, const String & content, size_t inline_file_max_bytes)
    {
        WriteSettings settings;
        settings.inline_file_max_bytes = inline_file_max_bytes;
        auto buf = tx->writeFile(path, 4096, WriteMode::Rewrite, settings);
        writeString(content, *buf);
        buf->finalize();
    };

    write("part/data.bin", "hello", 0);
    /// Neither an inline file nor an empty file takes a key.
    write("part/inline.txt", "tiny", 16);
    write("part/empty.txt", "", 16);
    tx->createFile("part/created.txt");
    write("part/big.bin", "0123456789abcdef-and-then-some", 16);
    tx->commit();

    EXPECT_EQ(memory->getStorageObjects("part/data.bin").at(0).remote_path, prefix + "part/data.bin.0");
    EXPECT_EQ(memory->getStorageObjects("part/big.bin").at(0).remote_path, prefix + "part/big.bin.1");
    EXPECT_EQ(keys, 2u);
    EXPECT_EQ(countBlobs(), 2u);

    /// Without the function the keys come from the generator of the disk below.
    auto other = disk->wrapWithMemoryMetadata();
    {
        auto buf = other->writeFile("data.bin", 4096, WriteMode::Rewrite, {});
        writeString("hello", *buf);
        buf->finalize();
    }
    EXPECT_FALSE(other->getMetadataStorage()->getStorageObjects("data.bin").at(0).remote_path.starts_with(prefix));
    EXPECT_EQ(keys, 2u);
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, InlineLimitDependsOnPath)
{
    const String prefix = object_storage->getCommonKeyPrefix() + "/chosen/";
    size_t keys = 0;
    auto wrapped = disk->wrapWithMemoryMetadata(
        [&](const std::string &) { return ObjectStorageKey::createAsAbsolute(prefix + std::to_string(keys++)); },
        [](const std::string & path) -> size_t { return path.ends_with(".txt") ? std::numeric_limits<size_t>::max() : 1; });
    auto memory = wrapped->getMetadataStorage();
    wrapped->createDirectory("part");

    const String long_content(100000, 'x');
    auto write = [&](const String & path, const String & content, size_t inline_file_max_bytes)
    {
        WriteSettings settings;
        settings.inline_file_max_bytes = inline_file_max_bytes;
        auto buf = wrapped->writeFile(path, 4096, WriteMode::Rewrite, settings);
        writeString(content, *buf);
        buf->finalize();
    };

    write("part/columns.txt", long_content, 0);
    write("part/empty.bin", "", 0);
    EXPECT_EQ(keys, 0u);
    EXPECT_EQ(memory->readInlineDataToString("part/columns.txt"), long_content);
    EXPECT_EQ(memory->getFileSize("part/empty.bin"), 0u);

    write("part/data.bin", "hello", 0);
    EXPECT_EQ(keys, 1u);
    /// The settings can still ask for more.
    write("part/small.bin", "hello", 5);
    EXPECT_EQ(keys, 1u);
    EXPECT_EQ(countBlobs(), 1u);
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, OwnerOfKeysDeletesBlobs)
{
    const String prefix = object_storage->getCommonKeyPrefix() + "/chosen/";
    size_t keys = 0;
    auto wrapped = disk->wrapWithMemoryMetadata([&](const std::string &)
    {
        return ObjectStorageKey::createAsAbsolute(prefix + std::to_string(keys++));
    });

    auto write_part = [&](IDiskTransaction & tx, const String & part)
    {
        tx.createDirectory(part);
        /// The second write replaces the first one.
        for (const auto * content : {"first", "second"})
        {
            auto buf = tx.writeFile(part + "/data.bin", 4096, WriteMode::Rewrite, {});
            writeString(content, *buf);
            buf->finalize();
        }
    };

    /// A failed upload deletes its own blobs, the replaced one too.
    {
        auto tx = wrapped->createTransaction();
        write_part(*tx, "tmp_failed");
        EXPECT_EQ(countBlobs(), 2u);
        tx->undo();
        EXPECT_EQ(countBlobs(), 0u);
    }
    wrapped->removeRecursive("tmp_failed");

    /// After the commit of the transaction nothing on this disk deletes them.
    {
        auto tx = wrapped->createTransaction();
        write_part(*tx, "part");
        tx->commit();
    }
    wrapped->createHardLink("part/data.bin", "link.bin");
    wrapped->removeFile("link.bin");
    wrapped->removeRecursive("part");
    EXPECT_FALSE(wrapped->existsDirectory("part"));
    EXPECT_EQ(countBlobs(), 2u);
}

/// Another replica mounts a part that the first one has written.
TEST_F(DiskObjectStorageOverMemoryMetadataTest, MountedFilesAreReadable)
{
    auto writer = disk->wrapWithMemoryMetadata();
    {
        auto tx = writer->createTransaction();
        auto buf = tx->writeFile("data.bin", 4096, WriteMode::Rewrite, {});
        writeString("hello", *buf);
        buf->finalize();
        tx->commit();
    }

    auto reader = disk->wrapWithMemoryMetadata();
    std::dynamic_pointer_cast<MetadataStorageFromMemory>(reader->getMetadataStorage())->mountDirectory("part",
    {
        {.path = "data.bin", .objects = writer->getMetadataStorage()->getStorageObjects("data.bin"), .inline_data = {}},
        {.path = "count.txt", .objects = {}, .inline_data = "42"},
    });

    auto read = [&](const String & path)
    {
        String content;
        readStringUntilEOF(content, *reader->readFile(path, {}));
        return content;
    };
    EXPECT_EQ(read("part/data.bin"), "hello");
    EXPECT_EQ(read("part/count.txt"), "42");

    reader->removeRecursive("part");
    EXPECT_EQ(countBlobs(), 1u);
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, SmallWritesAreInlinedByTheTransaction)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = wrapped->getMetadataStorage();
    ASSERT_TRUE(memory->supportsInlineData());
    auto tx = wrapped->createTransaction();

    WriteSettings settings;
    settings.inline_file_max_bytes = 16;

    const size_t blobs_before = countBlobs();

    /// Content within the threshold is stored inline at finalize; no blob is written.
    {
        auto buf = tx->writeFile("small.txt", 4096, WriteMode::Rewrite, settings);
        writeString("tiny", *buf);
        buf->finalize();
    }
    EXPECT_EQ(memory->readInlineDataToString("small.txt"), "tiny");
    EXPECT_TRUE(memory->getStorageObjects("small.txt").empty());
    EXPECT_EQ(countBlobs(), blobs_before);

    /// The first byte past the threshold spills into the ordinary blob pipeline.
    {
        auto buf = tx->writeFile("big.bin", 4096, WriteMode::Rewrite, settings);
        writeString("0123456789abcdef-and-then-some", *buf);
        buf->finalize();
    }
    EXPECT_TRUE(memory->readInlineDataToString("big.bin").empty());
    ASSERT_EQ(memory->getStorageObjects("big.bin").size(), 1u);
    EXPECT_EQ(memory->getFileSize("big.bin"), 30u);
    EXPECT_EQ(countBlobs(), blobs_before + 1);

    tx->undo();
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, CopyFilePreservesInlineContent)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = wrapped->getMetadataStorage();
    auto tx = wrapped->createTransaction();

    WriteSettings settings;
    settings.inline_file_max_bytes = 16;

    const size_t blobs_before = countBlobs();

    {
        auto buf = tx->writeFile("small.txt", 4096, WriteMode::Rewrite, settings);
        writeString("tiny", *buf);
        buf->finalize();
    }

    /// The copy carries the inline content over; no blob appears on either side.
    tx->copyFile("small.txt", "copy.txt", /*read_settings=*/{}, /*write_settings=*/{});
    EXPECT_EQ(memory->readInlineDataToString("copy.txt"), "tiny");
    EXPECT_TRUE(memory->getStorageObjects("copy.txt").empty());
    EXPECT_EQ(countBlobs(), blobs_before);

    tx->undo();
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, CommitRequiresDrainedRemovals)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = wrapped->getMetadataStorage();
    auto tx = wrapped->createTransaction();

    {
        auto buf = tx->writeFile("data.bin", 4096, WriteMode::Rewrite, {});
        writeString("first", *buf);
        buf->finalize();
    }
    {
        auto buf = tx->writeFile("data.bin", 4096, WriteMode::Rewrite, {});
        writeString("second", *buf);
        buf->finalize();
    }

    /// The commit refuses undrained released blobs (a logical error, so only the drained path is
    /// exercised here): take them, as the owner of the storage does, and the commit succeeds.
    EXPECT_EQ(takePendingOwnRemovals(tx).size(), 1u);
    tx->commit();
    EXPECT_EQ(memory->getFileSize("data.bin"), 6u);
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, EmptyFileUploadsNoBlob)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = wrapped->getMetadataStorage();
    auto tx = wrapped->createTransaction();

    const size_t blobs_before = countBlobs();
    tx->createFile("empty.bin");

    EXPECT_TRUE(memory->existsFile("empty.bin"));
    EXPECT_EQ(memory->getFileSize("empty.bin"), 0u);
    EXPECT_TRUE(memory->getStorageObjects("empty.bin").empty());
    EXPECT_EQ(countBlobs(), blobs_before);
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, PendingOwnRemovalsAwaitCommitOrUndo)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = std::dynamic_pointer_cast<MetadataStorageFromMemory>(wrapped->getMetadataStorage());
    ASSERT_TRUE(memory);
    auto tx = wrapped->createTransaction();

    for (const auto * name : {"kept.bin", "removed.bin"})
    {
        auto buf = tx->writeFile(name, 4096, WriteMode::Rewrite, {});
        writeString("content", *buf);
        buf->finalize();
    }

    const auto kept_blob = memory->getStorageObjects("kept.bin").at(0).remote_path;
    tx->removeFile("removed.bin");

    /// The dropped blob is only recorded; physical deletion is the caller's job.
    auto pending = takePendingOwnRemovals(tx);
    ASSERT_EQ(pending.size(), 1u);
    EXPECT_TRUE(fs::exists(pending.at(0)));
    EXPECT_TRUE(fs::exists(kept_blob));

    tx->undo();
    EXPECT_FALSE(fs::exists(pending.at(0)));
    EXPECT_FALSE(fs::exists(kept_blob));
}

TEST_F(DiskObjectStorageOverMemoryMetadataTest, UndoRemovesRewrittenBlobs)
{
    auto wrapped = disk->wrapWithMemoryMetadata();
    auto memory = std::dynamic_pointer_cast<MetadataStorageFromMemory>(wrapped->getMetadataStorage());
    ASSERT_TRUE(memory);
    auto tx = wrapped->createTransaction();

    for (const auto * content : {"first", "second"})
    {
        auto buf = tx->writeFile("rewritten.bin", 4096, WriteMode::Rewrite, {});
        writeString(content, *buf);
        buf->finalize();
    }

    /// The overwritten first blob awaits pre-commit disposal, the live one backs the file.
    EXPECT_EQ(takePendingOwnRemovals(tx).size(), 1u);
    EXPECT_EQ(countBlobs(), 2u);

    /// undo drops everything the transaction uploaded, including the overwritten blob.
    tx->undo();
    EXPECT_EQ(countBlobs(), 0u);
}
