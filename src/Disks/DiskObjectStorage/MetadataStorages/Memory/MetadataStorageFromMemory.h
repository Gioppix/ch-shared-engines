#pragma once

#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/MetadataStorages/DiskObjectStorageMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Memory/InMemoryDirectoryTree.h>
#include <Disks/DiskObjectStorage/MetadataStorages/MetadataStorageTransactionState.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

namespace DB
{

/// In-memory metadata storage over standard `DiskObjectStorageMetadata` records, kept as an
/// `InMemoryDirectoryTree`. Starts with an empty root; operations of its transactions apply
/// immediately and enforce the same path topology as the on-disk backends. A record with
/// `ref_count > 0` shares its blobs with another owner, so unlinking it never releases them.
class MetadataStorageFromMemory final : public IMetadataStorage
{
    /// The record of the file at `path`; throws if there is no file there.
    const DiskObjectStorageMetadata & getRecordUnlocked(const std::string & path) const;

    DiskObjectStorageMetadataPtr readMetadata(const std::string & path) const;
    DiskObjectStorageMetadataPtr readMetadataUnlocked(const std::string & path) const;

    void assertExists(const std::string & path) const;

    /// The unique record whose objects contain `remote_path`; throws if none. Not for a blob with
    /// several records, see `createHardLink`.
    DiskObjectStorageMetadata & findRecordOfBlobUnlocked(const std::string & remote_path);

public:
    /// Chooses the key of a new blob for the file at `path`. Called once for each blob, right before its
    /// upload starts, possibly from several threads. It must never return the same key twice.
    /// Who chooses the keys also deletes the blobs: the records of new blobs are marked as shared, so unlinking
    /// or overwriting a file never releases them. `IDiskTransaction::undo` still deletes the blobs that
    /// the transaction has uploaded.
    using ObjectKeyForPathFunction = std::function<ObjectStorageKey(const std::string & path)>;
    /// The size up to which the file at `path` is stored inline, even if the settings of the write ask for less.
    using MaxInlineBytesForPathFunction = std::function<size_t(const std::string & path)>;

    /// `key_generator_` may be null for a storage that only resolves existing blobs, and is not used
    /// if there is `object_key_for_path_`.
    MetadataStorageFromMemory(
        std::string compatible_key_prefix_,
        ObjectStorageKeyGeneratorPtr key_generator_,
        ObjectKeyForPathFunction object_key_for_path_ = {},
        MaxInlineBytesForPathFunction max_inline_bytes_for_path_ = {});

    ~MetadataStorageFromMemory() override = default;

    MetadataTransactionPtr createTransaction() override;

    const std::string & getPath() const override;

    MetadataStorageType getType() const override { return MetadataStorageType::Memory; }

    bool existsFile(const std::string & path) const override;

    bool existsDirectory(const std::string & path) const override;

    bool existsFileOrDirectory(const std::string & path) const override;

    uint64_t getFileSize(const String & path) const override;

    Poco::Timestamp getLastModified(const std::string & path) const override;

    time_t getLastChanged(const std::string & path) const override;

    /// Direct children of `path` as full paths, in lexicographic order.
    std::vector<std::string> listDirectory(const std::string & path) const override;

    DirectoryIteratorPtr iterateDirectory(const std::string & path) const override;

    std::string readFileToString(const std::string & path) const override;

    std::string readInlineDataToString(const std::string & path) const override;

    std::unordered_map<String, String> getSerializedMetadata(const std::vector<String> & file_paths) const override;

    uint32_t getHardlinkCount(const std::string & path) const override;

    StoredObjects getStorageObjects(const std::string & path) const override;

    bool supportsStat() const override { return false; }

    struct stat stat(const String & path) const override;

    bool isReadOnly() const override { return false; }
    bool isRemote() const override { return false; }

    bool areBlobPathsRandom() const override { return true; }

    /// An empty file is a record with no object and no inline data, so no zero-byte blob is uploaded.
    bool supportsEmptyFilesWithoutBlobs() const override { return true; }

    bool supportsInlineData() const override { return true; }

    size_t getMaxInlineBytes(const std::string & path, const WriteSettings & settings) const override;

    bool appliesOperationsEagerly() const override { return true; }

    ObjectStorageKeyGeneratorPtr getKeyGenerator() const override { return key_generator; }

    /// A file of `mountDirectory`: either blobs or inline data, or none of them if the file is empty.
    struct MountedFile
    {
        /// Relative to the mounted directory. Missing subdirectories are created.
        std::string path;
        StoredObjects objects;
        std::string inline_data;
    };

    /// Creates the directory at `path`, which must not exist, with `files` that are stored already. The
    /// blobs belong to another owner: every record is marked as shared. Readers see the whole directory
    /// or nothing. Throws if a file is listed twice, has blobs and inline data, or has a path that is not a
    /// plain relative one.
    void mountDirectory(const std::string & path, VectorWithMemoryTracking<MountedFile> files);

    /// True if any shared-blob (`ref_count > 0`) mark is present. Marks are consumed by the
    /// storage's owner, so a freshly created or loaded storage must have none. Not for a storage with
    /// `ObjectKeyForPathFunction` or mounted directories, whose records are marked for good.
    bool hasTransientBuildState() const;

private:
    friend class MetadataStorageFromMemoryTransaction;

    std::string compatible_key_prefix;
    ObjectStorageKeyGeneratorPtr key_generator;
    ObjectKeyForPathFunction object_key_for_path;
    MaxInlineBytesForPathFunction max_inline_bytes_for_path;

    InMemoryDirectoryTree tree;

    mutable SharedMutex metadata_mutex;
};

using MetadataStorageFromMemoryPtr = std::shared_ptr<MetadataStorageFromMemory>;

/// Transaction over `MetadataStorageFromMemory`: every operation applies immediately and
/// `commit` is trivial.
class MetadataStorageFromMemoryTransaction final : public IMetadataTransaction
{
public:
    explicit MetadataStorageFromMemoryTransaction(MetadataStorageFromMemory & storage_) : storage(storage_) {}

    void commit(const TransactionCommitOptionsVariant & options) override;
    TransactionCommitOutcomeVariant tryCommit(const TransactionCommitOptionsVariant & options) override;

    void createMetadataFile(const std::string & path, const StoredObjects & objects) override;
    void writeInlineDataToFile(const std::string & path, const std::string & data) override;

    void unlinkFile(const std::string & path, bool if_exists, bool should_remove_objects) override;

    void createDirectory(const std::string & path) override;
    void createDirectoryRecursive(const std::string & path) override;
    void removeDirectory(const std::string & path) override;
    void removeRecursive(const std::string & path, const ShouldRemoveObjectsPredicate & should_remove_objects) override;

    void moveFile(const std::string & path_from, const std::string & path_to) override;
    void replaceFile(const std::string & path_from, const std::string & path_to) override;
    void moveDirectory(const std::string & path_from, const std::string & path_to) override;

    /// The new record has the same blobs. The records do not know about each other, so both are marked as
    /// shared, and unlinking the last of them does not release the blobs either.
    void createHardLink(const std::string & path_from, const std::string & path_to) override;

    void setLastModified(const std::string & path, const Poco::Timestamp & timestamp) override;

    ObjectStorageKey generateObjectKeyForPath(const std::string & path) override;
    void recordBlobsReplication(const StoredObject & blob, const Locations & missing_locations) override;
    StoredObjects getSubmittedForRemovalBlobs() override;

    /// Mark the record holding the blob as shared / owned; the record must exist.
    void incrementBlobRefCount(const std::string & blob) override;
    void decrementBlobRefCount(const std::string & blob) override;

    /// Blobs of removed or overwritten sole-owner records; the caller deletes them physically.
    /// Clears the accumulator.
    std::vector<String> takePendingOwnRemovals();

    /// Records accumulated by `recordBlobsReplication`, keyed by blob. Clears the accumulator.
    std::unordered_map<String, Locations> takeReplicationRecords();

private:
    /// Queue the blobs of a removed/overwritten record for disposal; `ref_count > 0` releases nothing.
    void releaseRecordUnlocked(const DiskObjectStorageMetadata & metadata);

    /// Insert a file `metadata` at `path`, disposing of the blob of a file it overwrites.
    void putRecordUnlocked(const std::string & path, DiskObjectStorageMetadata metadata);

    MetadataStorageFromMemory & storage;

    std::vector<String> pending_own_removals;
    std::unordered_map<String, Locations> replication_records;
};

}
