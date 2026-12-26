#include <IO/PackedFilesHead.h>

#include <Disks/IDisk.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadBufferFromFileView.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadPipeline.h>
#include <Common/ServerOwnedMemory.h>

namespace CurrentMetrics
{
    extern const Metric PackedPartHeadBytes;
}

namespace DB
{

namespace ErrorCodes
{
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
    auto head_settings = PackedFilesReader::disableDirectIOAndMmap(settings).adjustBufferSize(size);
    head_settings.remote_fs_settings.large_buffer_size = std::min(std::max<size_t>(1, size), head_settings.remote_fs_settings.large_buffer_size);

    ReadPipeline pipeline;
    disk->prepareRead(data_file_name, head_settings, size, pipeline);
    /// An encrypted disk reads its header before the view below sets the range. Both keep that read from going further.
    pipeline.boundEncryptionHeaderRead();
    pipeline.setInitialReadUntilPosition(size);
    ReadBufferFromFileView in(pipeline.build(), data_file_name, 0, size, /*bound_cache_reads=*/ true);

    auto head = makeServerOwned<PackedFilesHead>(size);
    in.readStrict(head->data.data(), size);
    return head;
}

PackedFilesHeadPtr PackedFilesHead::create(std::string_view data)
{
    return makeServerOwned<PackedFilesHead>(data);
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

    return std::make_unique<ReadBufferFromOwnMemoryFile>(file_name, getData().substr(location.offset, location.size));
}

}
