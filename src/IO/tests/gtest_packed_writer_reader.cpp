#include <gtest/gtest.h>
#include <Disks/tests/gtest_disk.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <IO/PackedFilesHead.h>
#include <IO/PackedFilesWriter.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>
#include <Storages/MergeTree/DataPartStorageOnDiskPacked.h>

namespace CurrentMetrics
{
    extern const Metric PackedPartHeadBytes;
    extern const Metric PackedPartArchiveBytes;
}

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

using namespace DB;

/// Writes the archive of @writer into @file_name on @disk and returns its index.
static PackedFilesIO::Index writeArchive(const DiskPtr & disk, const String & file_name, PackedFilesWriter & writer)
{
    auto buf = disk->writeFile(file_name, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, writer.getWriteSettings());
    auto [index, need_sync] = writer.finalize(*buf, {}, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);

    buf->finalize();
    if (need_sync)
        buf->sync();

    return index;
}

TEST(PackedFilesWriter, Basics)
{
    static constexpr auto data_filename = "data.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer;

    {
        auto out1 = writer.writeFile("file1");
        writeString("123", *out1);

        auto out2 = writer.writeFile("file2");
        auto out3 = writer.writeFile("file3");

        writeString("45", *out2);
        writeString("ab", *out1);
        writeString("qwert", *out3);
        writeString("as", *out3);
        writeString("67890", *out1);
        writeString("123", *out2);

        out3->finalize();
        out2->finalize();
        out1->finalize();
    }

    writeArchive(disk, data_filename, writer);

    PackedFilesReader reader(disk, data_filename, getReadSettings());

    auto check_file = [&](const String & name, const String & content)
    {
        auto in = reader.readFile(disk, data_filename, name, ReadSettings{}, {});
        assertString(content, *in);
        assertEOF(*in);

        ASSERT_TRUE(reader.exists(name));
        ASSERT_EQ(reader.getFileSize(name), content.size());
    };

    check_file("file1", "123ab67890");
    check_file("file2", "45123");
    check_file("file3", "qwertas");

    ASSERT_FALSE(reader.exists("file4"));

    {
        auto in = reader.readFile(disk, data_filename, "file1", ReadSettings{}, {});
        in->seek(1, SEEK_SET);
        assertChar('2', *in);
        in->seek(2, SEEK_CUR);
        assertChar('b', *in);
        assertChar('6', *in);
        in->seek(2, SEEK_SET);
        assertChar('3', *in);
        in->seek(8, SEEK_SET);
        assertString("90", *in);
        assertEOF(*in);
    }
}

TEST(PackedFilesWriter, Removes)
{
    static constexpr auto data_filename = "data.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer1;

    {
        auto out1 = writer1.writeFile("file1");
        writeString("123", *out1);
        out1->finalize();

        auto out2 = writer1.writeFile("file2");
        writeString("456", *out2);
        out2->finalize();
    }

    auto old_index = writeArchive(disk, data_filename, writer1);

    PackedFilesWriter writer2;

    {
        writer2.removeFile("file1");

        auto out3 = writer2.writeFile("file3");
        writeString("789", *out3);
        out3->finalize();

        writer2.removeFile("file3");

        auto out4 = writer2.writeFile("file3");
        writeString("101", *out4);
        out4->finalize();
    }

    writer2.applyMetadataChanges(old_index);
    auto new_index = writeArchive(disk, data_filename, writer2);

    ASSERT_EQ(old_index.size(), 1);
    ASSERT_FALSE(old_index.contains("file1"));
    ASSERT_TRUE(old_index.contains("file2"));

    PackedFilesReader reader(disk, data_filename, getReadSettings());
    auto in = reader.readFile(disk, data_filename, "file3", ReadSettings{}, {});
    assertString("101", *in);
}

/// `prepareFinalize` performs every check that can throw, so a caller can open the destination
/// file only after it succeeded and never truncate an existing archive on a failed finalization.
TEST(PackedFilesWriter, PrepareFinalizeDoesNotTouchDestination)
{
    static constexpr auto data_filename = "data_prepare.packed";

    DiskPtr disk = createDisk("packed_files");
    SCOPE_EXIT({ destroyDisk(disk); });

    PackedFilesWriter writer1;

    {
        auto out1 = writer1.writeFile("file1");
        writeString("123", *out1);
        out1->finalize();
    }

    auto old_index = writeArchive(disk, data_filename, writer1);
    const auto old_archive_size = disk->getFileSize(data_filename);

    PackedFilesWriter writer2;

    {
        auto out2 = writer2.writeFile("file2");
        writeString("456", *out2);
        out2->finalize();

        /// There is no such file, neither in the writer nor in the old index, so the change
        /// remains unapplied and finalization must fail.
        writer2.removeFile("file_that_does_not_exist");
    }

    writer2.applyMetadataChanges(old_index);

    ASSERT_THROW(
        (void)writer2.prepareFinalize({}, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE),
        Exception);

    /// The old archive is intact: it was never opened for writing.
    ASSERT_EQ(disk->getFileSize(data_filename), old_archive_size);

    PackedFilesReader reader(disk, data_filename, getReadSettings());
    auto in = reader.readFile(disk, data_filename, "file1", ReadSettings{}, {});
    assertString("123", *in);
    assertEOF(*in);
}

TEST(PackedFilesWriter, FilesOrderHint)
{
    PackedFilesWriter writer;

    for (const auto & name : {"a%2Eb", "first", "second", "third"})
        writer.writeFile(name)->finalize();

    /// The hint names the files as they are stored, so `a.b` matches nothing. Repeated hints are
    /// ignored too, and the files not in the hint keep their order.
    const Strings hint = {"a.b", "third", "a%2Eb", "third", "first"};
    auto plan = writer.prepareFinalize(hint, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);

    ASSERT_EQ(plan.ordered_file_names, (Strings{"third", "a%2Eb", "first", "second"}));
}

/// The names in the index of a packed archive are paths relative to the part directory.
TEST(PackedFilesWriter, IndexFileNames)
{
    auto round_trip = [](const String & file_name)
    {
        PackedFilesIO::Index index;
        index.emplace(file_name, PackedFilesIO::FileOffset{.offset = 0, .size = 1, .uncompressed_size = 1});

        WriteBufferFromOwnString out;
        PackedFilesWriter::writePackedIndex(out, index, PackedFilesIO::MAX_VERSION);
        out.finalize();

        ReadBufferFromString in(out.str());
        return PackedFilesReader::readIndex(in);
    };

    for (const auto * file_name : {"data.bin", "skp_idx_x.idx2", "proj.proj/data.bin", "a..b"})
    {
        auto index = round_trip(file_name);
        ASSERT_EQ(index.size(), 1);
        ASSERT_TRUE(index.contains(file_name));
    }

    for (const auto & file_name : {String(""), String("/data.bin"), String("./data.bin"), String("proj/../data.bin"), String("da\0ta.bin", 9)})
        ASSERT_THROW(round_trip(file_name), Exception) << file_name;
}

/// Keeps the ranges in memory.
class TestTemporaryFile final : public IPackedFilesTemporaryFile
{
public:
    size_t startRange() override
    {
        ranges.emplace_back();
        return ranges.size() - 1;
    }

    void write(const char * data, size_t size) override { ranges.back().append(data, size); }
    void finishWriting() override {}
    std::unique_ptr<ReadBuffer> readRange(size_t position) override { return std::make_unique<ReadBufferFromOwnString>(ranges.at(position)); }

private:
    Strings ranges;
};

/// The caller gets the first bytes that were written, wherever they come from.
TEST(PackedFilesWriter, Head)
{
    static constexpr auto version = PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE;
    /// The large file comes first, so that only this one is moved to the temporary file.
    const std::vector<std::pair<String, String>> files{{"c.bin", String(5000, 'c')}, {"a.txt", "first"}, {"b.txt", ""}, {"d.txt", "last"}};

    for (const bool spill : {false, true})
    {
        PackedFilesWriter writer;
        if (spill)
            writer.setSpillSettings({.create_temporary_file = [] { return std::make_unique<TestTemporaryFile>(); }, .max_bytes_in_memory = 1000});

        for (const auto & [name, content] : files)
        {
            auto out = writer.writeFile(name);
            writeString(content, *out);
            out->finalize();
        }

        /// Not in the order of the names.
        const auto plan = writer.prepareFinalize({"b.txt", "a.txt"}, version);
        WriteBufferFromOwnString out;
        writer.finalize(out, plan);
        const std::string_view archive = out.str();

        for (size_t head_size = 0; head_size <= archive.size() + 1; ++head_size)
        {
            WriteBufferFromOwnString again;
            ASSERT_EQ(writer.finalize(again, plan, head_size), archive.substr(0, head_size)) << head_size;
            ASSERT_EQ(again.stringView(), archive) << head_size;
        }
    }
}

/// Opening an archive with its first bytes in memory must give the same files, wherever the bytes end.
template <typename Action>
static void expectCorrupted(Action && action, size_t size)
{
    try
    {
        action();
        ADD_FAILURE() << "No exception for " << size;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << size << ": " << e.message();
    }
}

TEST(PackedFilesHead, AnyLength)
{
    static constexpr auto data_filename = "data.packed";

    DiskPtr disk = createDisk("packed_files_head");
    SCOPE_EXIT({ destroyDisk(disk); });

    const std::map<String, String> files{{"a.txt", "first"}, {"b.txt", ""}, {"c.bin", String(100, 'c')}, {"d.txt", "last"}};
    {
        PackedFilesWriter writer;
        for (const auto & [name, content] : files)
        {
            auto out = writer.writeFile(name);
            writeString(content, *out);
            out->finalize();
        }
        writeArchive(disk, data_filename, writer);
    }

    const PackedFilesReader expected(disk, data_filename, getReadSettings());
    const size_t archive_size = disk->getFileSize(data_filename);

    size_t index_size = archive_size;
    for (const auto & [name, content] : files)
        index_size = std::min(index_size, expected.getFileOffsetAndSize(name).offset);

    auto open = [&](size_t size, bool is_exact)
    {
        auto head = PackedFilesHead::read(disk, data_filename, getReadSettings(), size);
        PackedFilesReader reader(disk, data_filename, archive_size, getReadSettings(), head, is_exact);
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartHeadBytes), size);

        EXPECT_EQ(reader.getFileNames(), expected.getFileNames());
        for (const auto & [name, content] : files)
        {
            const auto location = reader.getFileOffsetAndSize(name);
            EXPECT_EQ(location.offset, expected.getFileOffsetAndSize(name).offset);
            EXPECT_EQ(location.size, content.size());

            const bool is_inside = location.offset + location.size <= size;
            EXPECT_EQ(head->contains(location), is_inside);
            if (is_inside)
            {
                String in_memory;
                readStringUntilEOF(in_memory, *head->readFile(name, location));
                EXPECT_EQ(in_memory, content);
            }
        }

        auto check_files = [&]
        {
            for (const auto & [name, content] : files)
            {
                String result;
                readStringUntilEOF(result, *reader.readFile(disk, data_filename, name, getReadSettings(), {}));
                EXPECT_EQ(result, content) << name << ", " << size;
            }
        };
        check_files();

        /// The reader is the last owner of the bytes, and it gives them up. But it keeps an archive that the caller knows to be complete.
        const bool is_kept = is_exact && size == archive_size;
        std::weak_ptr<const PackedFilesHead> weak_head = head;
        head.reset();
        EXPECT_FALSE(weak_head.expired());
        for (size_t i = 0; i < 2; ++i)
        {
            reader.releaseHead();
            EXPECT_EQ(weak_head.expired(), !is_kept);
            EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartHeadBytes), 0);
            EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartArchiveBytes), is_kept ? size : 0);
        }
        check_files();
    };

    for (size_t size = 1; size <= archive_size; ++size)
        open(size, /*is_exact=*/ false);

    /// The caller promised the whole index and whole files.
    size_t accepted = 0;
    for (size_t size = 1; size <= archive_size; ++size)
    {
        bool is_valid = size >= index_size;
        for (const auto & [name, content] : files)
        {
            const auto location = expected.getFileOffsetAndSize(name);
            is_valid &= location.offset >= size || location.offset + location.size <= size;
        }

        if (is_valid)
            open(size, /*is_exact=*/ true);
        else
            expectCorrupted([&] { open(size, /*is_exact=*/ true); }, size);
        accepted += is_valid;
    }
    EXPECT_EQ(accepted, 4);
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartArchiveBytes), 0);

    /// There is no room for another archive.
    {
        CurrentMetrics::Increment others(CurrentMetrics::PackedPartArchiveBytes, 128 * 1024 * 1024 - archive_size + 1);
        PackedFilesReader reader(disk, data_filename, archive_size, getReadSettings(),
            PackedFilesHead::read(disk, data_filename, getReadSettings(), archive_size), /*is_exact=*/ true);
        reader.releaseHead();
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartHeadBytes), 0);
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartArchiveBytes), 128 * 1024 * 1024 - archive_size + 1);
    }

    /// The archive is shorter than the caller says.
    EXPECT_THROW(PackedFilesHead::read(disk, data_filename, getReadSettings(), archive_size + 1), Exception);

    /// A file of the index is outside of the archive.
    {
        auto head = PackedFilesHead::read(disk, data_filename, getReadSettings(), archive_size);
        auto out = disk->writeFile("truncated.packed");
        writeString(head->getData().substr(0, archive_size - 1), *out);
        out->finalize();
        for (const size_t length : {archive_size, index_size})
            expectCorrupted([&]
            {
                PackedFilesReader(disk, "truncated.packed", archive_size - 1, getReadSettings(),
                    PackedFilesHead::create(head->getData().substr(0, length)), /*is_exact=*/ true);
            }, length);
    }
}

/// The caller of the storage of a data part knows where the small files end, or already has their bytes.
TEST(PackedFilesHead, ExactLengthInDataPartStorage)
{
    DiskPtr disk = createDisk("packed_part_head");
    SCOPE_EXIT({ destroyDisk(disk); });
    disk->createDirectories("part");
    const String archive_path = String("part/") + DataPartStorageOnDiskPacked::DATA_FILE_NAME;

    const std::map<String, String> files{{"a.txt", "first"}, {"b.txt", "second"}};
    PackedFilesIO::Index index;
    {
        PackedFilesWriter writer;
        for (const auto & [name, content] : files)
        {
            auto out = writer.writeFile(name);
            writeString(content, *out);
            out->finalize();
        }
        index = writeArchive(disk, archive_path, writer);
    }

    const size_t archive_size = disk->getFileSize(archive_path);
    const size_t head_size = index.at("a.txt").offset + index.at("a.txt").size;
    ASSERT_LT(head_size, archive_size);

    const VolumePtr volume = std::make_shared<SingleDiskVolume>("volume", disk);
    auto open_and_check = [&](const PackedPartHead & head)
    {
        DataPartStorageOnDiskPacked storage(volume, "", "part", getReadSettings(), /*initialize_=*/ true, head);
        EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartHeadBytes), head_size);

        for (const bool release : {false, true})
        {
            if (release)
                storage.releaseHead();

            for (const auto & [name, content] : files)
            {
                String result;
                readStringUntilEOF(result, *storage.readFile(name, getReadSettings(), {}));
                EXPECT_EQ(result, content);
            }
        }
    };

    PackedPartHead known_size;
    known_size.exact_size = head_size;
    open_and_check(known_size);
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartHeadBytes), 0);

    {
        PackedPartHead known_bytes;
        known_bytes.data = PackedFilesHead::read(disk, archive_path, getReadSettings(), head_size);
        open_and_check(known_bytes);
    }
    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::PackedPartHeadBytes), 0);

    for (const size_t size : {head_size - 1, head_size + 1, archive_size + 1})
    {
        PackedPartHead wrong_size;
        wrong_size.exact_size = size;
        expectCorrupted([&] { open_and_check(wrong_size); }, size);
    }
}
