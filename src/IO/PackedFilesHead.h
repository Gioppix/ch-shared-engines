#pragma once

#include <IO/PackedFilesIO.h>
#include <IO/ReadSettings.h>
#include <Common/CurrentMetrics.h>
#include <Common/StringWithMemoryTracking.h>

#include <memory>

namespace DB
{

class IDisk;
class ReadBufferFromFileBase;
using DiskPtr = std::shared_ptr<IDisk>;

class PackedFilesHead;
using PackedFilesHeadPtr = std::shared_ptr<const PackedFilesHead>;

/// The first bytes of an archive written by `PackedFilesWriter`, in memory. They have the index of the archive and the
/// files that the writer put first. In a data part these are the small files with its metadata. So on object storage one
/// request replaces one for the index and one for each of these files.
class PackedFilesHead
{
public:
    /// To be filled by `read`.
    explicit PackedFilesHead(size_t size);
    explicit PackedFilesHead(std::string_view data_);

    /// Reads the first `size` bytes with one request. The filesystem cache does not extend the request to its alignment.
    /// Throws if the file is shorter.
    static PackedFilesHeadPtr read(const DiskPtr & disk, const String & data_file_name, const ReadSettings & settings, size_t size);
    /// The same, but returns nothing if the file is shorter.
    static PackedFilesHeadPtr tryRead(const DiskPtr & disk, const String & data_file_name, const ReadSettings & settings, size_t size);

    /// Memory that belongs to the server, see `ServerOwnedMemoryScope`.
    static PackedFilesHeadPtr create(std::string_view data);

    std::string_view getData() const { return data; }

    /// For a tiny archive that is in memory as a whole: it can stay there as long as the part, and from now on it counts as
    /// `PackedPartArchiveBytes`. Returns false if all of them together would take more than 128 MiB. Only its reader may call this.
    bool tryKeepWholeArchive() const noexcept;
    /// Whether an archive of this size could stay in memory now.
    static bool hasRoomForWholeArchive(size_t size) noexcept;

    /// Whether the whole file is in memory.
    bool contains(const PackedFilesIO::FileOffset & location) const;

    /// The file must be in memory. The returned buffer has its own copy of the file.
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & file_name, const PackedFilesIO::FileOffset & location) const;

private:
    StringWithMemoryTracking data;
    mutable CurrentMetrics::Increment metric_increment;
};

}
