#pragma once

#include <IO/PackedFilesHead.h>
#include <IO/PackedFilesIO.h>
#include <IO/ReadSettings.h>
#include <Core/Names.h>
#include <base/defines.h>
#include <base/types.h>
#include <IO/ReadBuffer.h>

#include <mutex>

namespace DB
{

class IDisk;
class ReadBufferFromFileBase;
using DiskPtr = std::shared_ptr<IDisk>;

/// Class that allows to read files from archive written by PackedFilesWriter.
///
/// Holds the archive index (file name -> offset+size within the archive), and for a short time after
/// opening possibly the first bytes of the archive. Both are path-independent: they stay valid when
/// the part is renamed or moved, because the offsets inside the archive do not change. The disk and
/// the archive's current path are supplied by the caller to readFile, never cached here, so a
/// concurrent rename cannot leave the reader pointing at a stale location, and the reader can be
/// shared between threads.
class PackedFilesReader
{
public:
    /// Constructor that loads the index from an archive file on disk. The disk and path are used
    /// only to read the index here; they are not retained.
    PackedFilesReader(const DiskPtr & disk, const String & data_file_name, const ReadSettings & read_settings);

    /// Constructor that loads the index from the first bytes of the archive, which are already in memory. The files inside
    /// of them are read from memory until `releaseHead` is called.
    /// If `is_exact`, they must end between two files after the whole index, otherwise the archive is reported as corrupted.
    /// If not, their length is only a guess, and the rest of a longer index is read from the disk.
    /// `archive_size` is the size of the file on the disk, all files of the index must be inside of it.
    PackedFilesReader(
        const DiskPtr & disk,
        const String & data_file_name,
        size_t archive_size,
        const ReadSettings & read_settings,
        PackedFilesHeadPtr head_,
        bool is_exact);

    /// Constructor that initializes the index by the provided one.
    explicit PackedFilesReader(PackedFilesIO::Index index_);

    /// Common read operations which return data from index.
    [[nodiscard]] bool exists(const std::string & file_name) const;
    [[nodiscard]] size_t getFileSize(const String & file_name) const;
    /// Recorded uncompressed size, or nullopt if not recorded (v0). Throws if file is absent.
    [[nodiscard]] std::optional<UInt64> getFileUncompressedSize(const String & file_name) const;
    [[nodiscard]] PackedFilesIO::FileOffset getFileOffsetAndSize(const String & file_name) const;
    [[nodiscard]] Names getFileNames() const;

    /// Returns read buffer to read requested file as a part of the archive file. The archive's
    /// current location (disk + path) is supplied by the caller, so a relocated part reads from
    /// the right place without the reader caching a path.
    [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> readFile(
        const DiskPtr & disk,
        const String & data_file_name,
        const String & file_name,
        const ReadSettings & settings,
        std::optional<size_t> read_hint) const;

    /// Frees the first bytes of the archive. All files are read from the disk after that.
    /// But if the head is exact and has the whole archive, it stays in memory if there is room for it, see
    /// `PackedFilesHead::tryKeepWholeArchive`. Then no file is ever read from the disk.
    void releaseHead() const;
    /// The whole archive, if it has stayed in memory. Null before `releaseHead`, too.
    PackedFilesHeadPtr getArchiveInMemory() const;

    [[nodiscard]] const PackedFilesIO::Index & getIndex() const { return index; }

    static PackedFilesIO::Index readIndex(ReadBuffer & in);

    /// Turns off O_DIRECT and switches mmap to pread, which ReadBufferFromFileView needs under it.
    static ReadSettings disableDirectIOAndMmap(ReadSettings settings);

    /// Wraps an already opened archive buffer as a view over one member's [offset, offset + size) range.
    static std::unique_ptr<ReadBufferFromFileBase> viewMember(
        std::unique_ptr<ReadBufferFromFileBase> archive_buffer, const String & member_name, size_t offset, size_t size);

private:
    /// Index of archive: immutable and path-independent.
    const PackedFilesIO::Index index;

    /// Belongs to the reader, so that whoever replaces the reader of a rewritten archive cannot keep the old bytes.
    mutable std::mutex head_mutex;
    mutable PackedFilesHeadPtr head TSA_GUARDED_BY(head_mutex);
    /// The head is the whole archive.
    const bool can_keep_head = false;
    /// `releaseHead` was called.
    mutable bool is_released TSA_GUARDED_BY(head_mutex) = false;
};

}
