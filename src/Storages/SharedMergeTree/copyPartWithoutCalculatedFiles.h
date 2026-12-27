#pragma once

#include <Core/Names.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <Storages/MergeTree/IDataPartStorage.h>

#include <functional>


namespace DB
{

class DataPartStorageOnDiskBase;

}

namespace DB::SharedMergeTree
{

/// The files that were calculated from the columns of a part and can be built again: skip indexes, statistics and projections.
/// `names` are all files of the part.
NameSet getCalculatedFiles(const NameSet & names);

struct CopyPartSettings
{
    ReadSettings read_settings;
    WriteSettings write_settings;
    /// See `IDataPartStorage::setTemporaryDataForTransaction`.
    TemporaryDataOnDiskScopePtr temporary_data;
    size_t max_bytes_to_buffer_for_packed_part = 0;
    /// For the files of full storage.
    size_t max_threads = 1;
    std::function<void()> check_cancelled;
};

/// Copies a part of another engine into a new directory, without the calculated files. They can be older than the column with that name,
/// for example after `DROP COLUMN a, ADD COLUMN a`, and nothing in the part shows it.
/// The object storage copies the files of full storage itself if it can. This server writes the archive of packed storage again.
MutableDataPartStoragePtr copyPartWithoutCalculatedFiles(
    const DataPartStorageOnDiskBase & source,
    const MergeTreeDataPartChecksums & checksums,
    const DiskPtr & disk,
    const String & root_path,
    const String & directory,
    const NameSet & invalidated_columns,
    const CopyPartSettings & settings);

}
