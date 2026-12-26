#pragma once

#include <IO/PackedFilesHead.h>
#include <Common/MapWithMemoryTracking.h>

#include <optional>

namespace DB
{

/// How to get the first bytes of the archive of an existing part, which have its index and usually all small files.
/// By default nothing is known, and the index and each small file are read separately.
/// `MergeTreeDataPartBuilder` sets `size_to_try`. A caller that knows more creates the storage of the part itself and gives
/// it to the constructor of `MergeTreeDataPartBuilder`.
struct PackedPartHead
{
    /// Read this many bytes with one request if the disk is remote. This is a guess: files outside are read separately.
    size_t size_to_try = 0;

    /// The caller knows where the small files end, and exactly these bytes are read, on any disk.
    std::optional<size_t> exact_size;

    /// The caller already has the bytes up to the end of a file, and nothing is read to open the part.
    PackedFilesHeadPtr data;

    /// The same for the archives of its projections, by the names of their directories.
    MapWithMemoryTracking<String, PackedFilesHeadPtr> projections;
};

}
