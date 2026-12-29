#pragma once

#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/PackedPartHead.h>
#include <IO/PackedFilesWriter.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadPipeline.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/MultiVersion.h>

#include <functional>
#include <utility>

namespace DB
{

/// A storage for data part that stores all files of part in one archive
/// (except projections and several files listed below).
class DataPartStorageOnDiskPacked final : public DataPartStorageOnDiskBase
{
public:
    static constexpr auto DATA_FILE_EXTENSION = PackedFilesIO::ARCHIVE_EXTENSION;
    inline static const String DATA_FILE_NAME = String("data") + DATA_FILE_EXTENSION;

    [[clang::no_destroy]] inline static const std::unordered_set<String> files_written_separately =
    {
        "delete-on-destroy.txt",
        "txn_version.txt",
        "invalidated_system_columns.txt",
    };

    DataPartStorageOnDiskPacked(
        VolumePtr volume_,
        std::string root_path_,
        std::string part_dir_,
        const ReadSettings & read_settings_,
        bool initialize_ = true,
        const PackedPartHead & head_ = {});

    MergeTreeDataPartStorageType getType() const override { return MergeTreeDataPartStorageType::Packed; }

    MutableDataPartStoragePtr getProjection(const std::string & name, bool use_parent_transaction = true) override; // NOLINT
    MutableDataPartStoragePtr getProjectionNoInitialize(const std::string & name, bool use_parent_transaction = true) override; // NOLINT
    DataPartStoragePtr getProjection(const std::string & name) const override;

    bool exists() const override;
    bool existsDirectory(const std::string & file_name) const override;

    DataPartStorageIteratorPtr iterate() const override;
    Poco::Timestamp getFileLastModified(const String &) const override;
    PackedFilesIO::FileOffset getFileOffsetAndSize(const std::string & file_name) const;
    std::optional<UInt64> getPackedFileUncompressedSize(const std::string & file_name) const override;
    String getActualFileNameOnDisk(const String & file_name) const;
    UInt32 getRefCount(const std::string & file_name) const override;
    std::vector<std::string> getRemotePaths(const std::string & file_name) const override;
    String getUniqueId() const override;

    void createProjection(const std::string & name) override;

    void changeRootPath(const std::string & from_root, const std::string & to_root) override;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(
        const String & name,
        size_t buf_size,
        WriteMode mode,
        const WriteSettings & settings) override;

    void createFile(const String & name) override;
    void moveFile(const String & from_name, const String & to_name) override;
    void replaceFile(const String & from_name, const String & to_name) override;

    void removeFile(const String & name) override;
    void removeFileIfExists(const String & name) override;

    void removeRecursive() override;
    void removeSharedRecursive(bool keep_in_remote_fs) override;

    void createHardLinkFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) override;
    void copyFileFrom(const IDataPartStorage & source, const std::string & from, const std::string & to) override;

    void beginTransaction() override;
    void commitTransaction() override;
    /// Keeps the temporary data set by setTemporaryDataForTransaction for the new transaction.
    void checkpointTransaction() override;

    void setPreferredFileOrder(const Strings & file_names) override { preferred_file_order = file_names; }

    using GetHeadSize = std::function<size_t(const PackedFilesIO::Index & index)>;
    /// From now on the beginning of each archive that is written is kept in memory, as many bytes as the function returns for its
    /// index. The projections that `getProjection` returns after this do the same.
    void keepWrittenHead(GetHeadSize get_head_size) { get_written_head_size = std::move(get_head_size); }
    /// The head of the archive that was written last. Empty if it was not kept.
    String takeWrittenHead() { return std::exchange(written_head, {}); }

    /// Called when all metadata of the part is loaded: frees the beginning of the archive, see `PackedPartHead`.
    void releaseHead();
    /// Null unless the part is so small that all of it stays in memory. Then nothing is read from the disk.
    PackedFilesHeadPtr getArchiveInMemory() const;

    /// Finalizes writer and writes buffered data into transaction.
    void precommitTransaction() override;
    void undoTransaction() override;

    void setTemporaryDataForTransaction(const TemporaryDataOnDiskScopePtr & tmp_data, size_t max_bytes_in_memory) override;

#if CLICKHOUSE_CLOUD
    TransactionCommitOutcomeVariant tryCommitTransaction(const TransactionCommitOptionsVariant & options) override;
#endif

    bool cloneCopiesWholeArchive(const ClonePartParams & params) const override;

    MutableDataPartStoragePtr freeze(
        const std::string & to,
        const std::string & dir_path,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::function<void(const DiskPtr &)> save_metadata_callback,
        const ClonePartParams & params) const override;

    MutableDataPartStoragePtr freezeRemote(
        const std::string & to,
        const std::string & dir_path,
        const DiskPtr & dst_disk,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::function<void(const DiskPtr &)> save_metadata_callback,
        const ClonePartParams & params) const override;

#if CLICKHOUSE_CLOUD
    void serializeAuxiliaryInfo(WriteBuffer &) const override;
    void deserializeAuxiliaryInfo(ReadBuffer &) override;
#endif

private:
    /// Reader is initialized from index of archive if file
    /// with archive exists or after finalization of writer.
    /// Other threads read it while a commit or removal replaces it (e.g. serializeAuxiliaryInfo).
    MultiVersion<PackedFilesReader> reader;

    /// For the projections of the part, whose archives are separate files.
    const size_t head_size_to_try = 0;
    MapWithMemoryTracking<String, PackedFilesHeadPtr> projection_heads;

    /// Writer is initialized after creating a disk transaction.
    std::optional<PackedFilesWriter> writer;

    /// Where the writer moves the buffered data of the active transaction, see setTemporaryDataForTransaction.
    struct TemporaryDataForTransaction
    {
        TemporaryDataOnDiskScopePtr tmp_data;
        size_t max_bytes_in_memory = 0;
    };
    std::optional<TemporaryDataForTransaction> temporary_data_for_transaction;

    bool is_precommitted = false;

    Strings preferred_file_order;

    GetHeadSize get_written_head_size;
    String written_head;

    String getRelativeDataPath() const;
    bool isWrittenSeparately(const String & file_name) const;

    /// True if any of the given files lives inside data.packed (rather than being written separately),
    /// which forces the whole archive to be copied rather than hardlinked during a clone/freeze.
    bool anyArchivedFileRequestedForCopy(const NameSet & files_to_copy_instead_of_hardlinks) const;

    /// Copies the separately written invalidated_system_columns.txt of this part (if any) into
    /// dest_storage. freeze/freezeRemote carry only data.packed, so the separately written files
    /// need explicit treatment; see the call sites.
    void copyInvalidatedSystemColumnsFile(
        DataPartStorageOnDiskPacked & dest_storage, const ReadSettings & read_settings, const WriteSettings & write_settings) const;

    /// Native file access hooks for the base storage. On packed-part storage skp_idx.packed is a
    /// virtual file inside data.packed, so the base file-read overlay (which reads a standalone
    /// skp_idx.packed) is disabled here via getArchiveReaderForFile below; these hooks serve both the
    /// packed index substreams (through the inner-archive composition) and the native part files.
    bool existsFileImpl(const std::string & name) const override;
    size_t getFileSizeImpl(const std::string & file_name) const override;
    void prepareReadImpl(
        const std::string & name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const override;
    std::unique_ptr<ReadBufferFromFileBase> readFileIfExistsImpl(
        const std::string & name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint) const override;

    /// Override the base-class disk probe: on packed-part storage skp_idx.packed is a virtual
    /// file inside data.packed and can't be opened via disk->readFile against its part-relative
    /// path. We route the inner-archive header read through the outer reader instead. The archive
    /// helpers (copy/filter/seedFrom/hasSkipIndicesPackedArchive) rely on this returning the inner
    /// reader for packed source parts.
    std::shared_ptr<const PackedFilesReader> getSkipIndicesPackedReader() const override;

    /// Disable the base file-read overlay for packed storage: its standalone-archive read
    /// composition can't reach a skp_idx.packed that lives inside data.packed. The *Impl hooks above
    /// serve the index substreams instead (via the inner-archive composition).
    std::shared_ptr<const PackedFilesReader> getArchiveReaderForFile(const std::string &) const override { return nullptr; }

    void resetReader(const ReadSettings & read_settings, const PackedPartHead & known_head = {});
    void resetWriterFromTransaction();
    void finalizeWriter();
    void setTemporaryDataToWriter();

    /// Modifying of files is possible only with transaction.

    template <typename Op>
    void executeUnaryWriteOperation(const String & file_name, Op && op);

    template <typename Op>
    void executeBinaryWriteOperation(const String & from_name, const String & to_name, Op && op);

    /// Private constructor to create a storage for projection with shared transaction.
    DataPartStorageOnDiskPacked(
        VolumePtr volume_,
        std::string root_path_,
        std::string part_dir_,
        DiskTransactionPtr transaction_,
        const ReadSettings & read_settings_,
        bool initialize = true,
        const PackedPartHead & head_ = {});

    MutableDataPartStoragePtr create(VolumePtr volume_, std::string root_path_, std::string part_dir_, bool initialize_) const override;
    NameSet getActualFileNamesOnDisk(const NameSet & file_names) const override;
};

}
