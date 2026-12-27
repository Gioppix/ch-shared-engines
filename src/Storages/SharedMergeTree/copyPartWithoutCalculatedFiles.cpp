#include <Storages/SharedMergeTree/copyPartWithoutCalculatedFiles.h>

#include <Disks/SingleDiskVolume.h>
#include <IO/copyData.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Storages/Statistics/Statistics.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>
#include <Common/scope_guard_safe.h>
#include <Common/threadPoolCallbackRunner.h>

#include <filesystem>


namespace CurrentMetrics
{
    extern const Metric IDiskCopierThreads;
    extern const Metric IDiskCopierThreadsActive;
    extern const Metric IDiskCopierThreadsScheduled;
}

namespace DB::SharedMergeTree
{

namespace fs = std::filesystem;

namespace
{

constexpr auto checksums_file = "checksums.txt";
constexpr size_t max_copy_threads = 16;

/// They belong to the place of the part, not to its data.
bool isStateOfPart(const String & name)
{
    return name == "delete-on-destroy.txt" || name == VersionMetadata::TXN_VERSION_METADATA_FILE_NAME
        || name == VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME
        || name == IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME;
}

}

NameSet getCalculatedFiles(const NameSet & names)
{
    /// Not by the prefix `skp_idx_`: a long name is replaced by its hash, and a column can have a name with this prefix.
    NameSet res;
    NameSet index_streams;
    for (const auto & name : names)
    {
        const fs::path path(name);
        const auto extension = path.extension();
        if (extension == ".proj" || extension == STATS_FILE_SUFFIX || name == ColumnsStatistics::FILENAME || name == SKIP_INDICES_PACKED_FILENAME)
            res.insert(name);
        else if ((extension == ".idx" || extension == ".idx2") && name != "primary.idx" && !name.starts_with("minmax_"))
        {
            res.insert(name);
            index_streams.insert(path.stem());
        }
    }

    for (const auto & name : names)
    {
        const fs::path path(name);
        const String extension = path.extension();
        if ((extension.starts_with(".mrk") || extension.starts_with(".cmrk")) && index_streams.contains(path.stem())
            && !names.contains(String(path.stem()) + ".bin"))
            res.insert(name);
    }
    return res;
}

MutableDataPartStoragePtr copyPartWithoutCalculatedFiles(
    const DataPartStorageOnDiskBase & source,
    const MergeTreeDataPartChecksums & checksums,
    const DiskPtr & disk,
    const String & root_path,
    const String & directory,
    const NameSet & invalidated_columns,
    const CopyPartSettings & settings)
{
    /// The directories are projections.
    NameSet names;
    for (auto it = source.iterate(); it->isValid(); it->next())
        if (it->isFile())
            names.insert(it->name());
    NameSet all_names = names;
    for (const auto & [name, _] : checksums.files)
        all_names.insert(name);

    const auto calculated = getCalculatedFiles(all_names);
    auto new_checksums = checksums;
    for (const auto & name : calculated)
        new_checksums.remove(name);
    std::erase_if(names, [&](const auto & name) { return name == checksums_file || isStateOfPart(name) || calculated.contains(name); });

    const auto volume = std::make_shared<SingleDiskVolume>(disk->getName(), disk, 0);
    const auto path = fs::path(root_path) / directory;
    MutableDataPartStoragePtr res;
    bool is_complete = false;
    SCOPE_EXIT_SAFE({
        if (is_complete)
            return;
        if (res && res->hasActiveTransaction())
            res->undoTransaction();
        disk->removeRecursive(path);
    });
    disk->createDirectories(path);

    auto write_metadata = [&](IDataPartStorage & storage)
    {
        auto out = storage.writeFile(checksums_file, 4096, settings.write_settings);
        new_checksums.write(*out);
        out->finalize();
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(storage, "", invalidated_columns, settings.write_settings);
    };

    if (source.getType() == MergeTreeDataPartStorageType::Packed)
    {
        res = std::make_shared<DataPartStorageOnDiskPacked>(volume, root_path, directory, settings.read_settings, /*initialize_=*/ false);
        res->beginTransaction();
        if (settings.max_bytes_to_buffer_for_packed_part)
            res->setTemporaryDataForTransaction(settings.temporary_data, settings.max_bytes_to_buffer_for_packed_part);
        for (const auto & name : names)
        {
            settings.check_cancelled();
            auto in = source.readFile(name, settings.read_settings, /*read_hint=*/ {});
            auto out = res->writeFile(name, DBMS_DEFAULT_BUFFER_SIZE, settings.write_settings);
            copyData(*in, *out);
            out->finalize();
        }
        write_metadata(*res);
        res->commitTransaction();
    }
    else
    {
        const auto source_disk = source.getDisk();
        const fs::path source_path = source.getRelativePath();
        ThreadPool pool(
            CurrentMetrics::IDiskCopierThreads, CurrentMetrics::IDiskCopierThreadsActive, CurrentMetrics::IDiskCopierThreadsScheduled,
            std::min(max_copy_threads, std::max<size_t>(names.size(), 1)));
        /// The last of all variables that the jobs use, because it waits for them.
        ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::ASYNC_COPY);
        for (const auto & name : names)
            runner.enqueueAndKeepTrack([&source_disk, &disk, &settings, from = source_path / name, to = path / name]
            {
                settings.check_cancelled();
                source_disk->copyFile(from, *disk, to, settings.read_settings, settings.write_settings, /*cancellation_hook=*/ {});
            });
        runner.waitForAllToFinishAndRethrowFirstError();

        res = std::make_shared<DataPartStorageOnDiskFull>(volume, root_path, directory);
        write_metadata(*res);
    }
    is_complete = true;
    return res;
}

}
