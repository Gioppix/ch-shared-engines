#include <IO/PackedFilesHead.h>

#include <Disks/IDisk.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadBufferFromEmptyFile.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadPipeline.h>
#include <Common/ServerOwnedMemory.h>

namespace CurrentMetrics
{
    extern const Metric PackedPartHeadBytes;
    extern const Metric PackedPartArchiveBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int LOGICAL_ERROR;
}

PackedFilesHead::PackedFilesHead(size_t size)
    : data(size, '\0')
    , metric_increment(CurrentMetrics::PackedPartHeadBytes, size)
{
}

PackedFilesHead::PackedFilesHead(std::string_view data_)
    : data(data_)
    , metric_increment(CurrentMetrics::PackedPartHeadBytes, data.size())
{
}

PackedFilesHeadPtr PackedFilesHead::read(const DiskPtr & disk, const String & data_file_name, const ReadSettings & settings, size_t size)
{
    if (auto head = tryRead(disk, data_file_name, settings, size))
        return head;
    throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "The file {} has less than {} bytes", data_file_name, size);
}

PackedFilesHeadPtr PackedFilesHead::tryRead(const DiskPtr & disk, const String & data_file_name, const ReadSettings & settings, size_t size)
{
    auto head_settings = PackedFilesReader::disableDirectIOAndMmap(settings).adjustBufferSize(size);
    head_settings.remote_fs_settings.large_buffer_size = std::min(std::max<size_t>(1, size), head_settings.remote_fs_settings.large_buffer_size);

    ReadPipeline pipeline;
    disk->prepareRead(data_file_name, head_settings, size, pipeline);
    /// An encrypted disk reads its header before the view below sets the range. Both keep that read from going further.
    pipeline.boundEncryptionHeaderRead();
    pipeline.setInitialReadUntilPosition(size);
    ReadBufferFromFileView in(pipeline.build(), data_file_name, 0, size, /*bound_cache_reads=*/ true);

    auto head = makeServerOwned<PackedFilesHead>(size);
    if (in.read(head->data.data(), size) != size)
        return nullptr;
    return head;
}

PackedFilesHeadPtr PackedFilesHead::create(std::string_view data)
{
    return makeServerOwned<PackedFilesHead>(data);
}

bool PackedFilesHead::hasRoomForWholeArchive(size_t size) noexcept
{
    static constexpr CurrentMetrics::Value max_bytes_of_archives = 128 * 1024 * 1024;
    return CurrentMetrics::get(CurrentMetrics::PackedPartArchiveBytes) + static_cast<CurrentMetrics::Value>(size) <= max_bytes_of_archives;
}

bool PackedFilesHead::tryKeepWholeArchive() const noexcept
{
    /// Several threads can pass this at the same time, and then it is a bit more.
    if (!hasRoomForWholeArchive(data.size()))
        return false;
    metric_increment = CurrentMetrics::Increment(CurrentMetrics::PackedPartArchiveBytes, static_cast<CurrentMetrics::Value>(data.size()));
    return true;
}

bool PackedFilesHead::contains(const PackedFilesIO::FileOffset & location) const
{
    return location.offset <= data.size() && location.size <= data.size() - location.offset;
}

std::unique_ptr<ReadBufferFromFileBase> PackedFilesHead::readFile(const String & file_name, const PackedFilesIO::FileOffset & location) const
{
    if (!contains(location))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "File {} at offset {} with size {} is not in the first {} bytes of the archive",
            file_name, location.offset, location.size, data.size());

    /// The other buffer would copy nothing to a null pointer, which is undefined behaviour.
    if (location.size == 0)
        return std::make_unique<ReadBufferFromEmptyFile>();

    return std::make_unique<ReadBufferFromOwnMemoryFile>(file_name, getData().substr(location.offset, location.size));
}

}
