#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <IO/PackedFilesWriter.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/SharedMergeTree/RecoveryState.h>
#include <Storages/SharedMergeTree/UncertainInserts.h>
#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>


namespace DB::SharedMergeTree
{
namespace
{

class SharedMergeTreeUncertainInserts : public ::testing::Test
{
protected:
    const String a = String(32, 'a');
    const String b = String(32, 'b');
    const String unknown = String(32, 'c');
    const String copy_uid = String(32, 'd') + "-c7";

    std::unique_ptr<Poco::TemporaryFile> directory = createTemporaryFile(std::filesystem::temp_directory_path());
    DataLocation lost;
    DataLocation recovered;
    /// By the last `copy`.
    std::atomic<size_t> damaged = 0;

    void SetUp() override
    {
        getIOThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        std::filesystem::create_directories(directory->path());
        const auto storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("test", directory->path(), /*read_only_=*/ false));
        lost = {storage, directory->path() + "/", String(32, '1'), 4};
        recovered = {storage, directory->path() + "/", String(32, '2'), 4};
    }

    static void write(const String & path, const String & data)
    {
        std::filesystem::create_directories(std::filesystem::path(path).parent_path());
        WriteBufferFromFile out(path);
        writeString(data, out);
        out.finalize();
    }

    /// Like the listing of the lost table.
    UncertainInsert put(const String & uid, const std::vector<String> & objects) const
    {
        UncertainInsert insert;
        insert.uid = uid;
        for (size_t number = 0; number < objects.size(); ++number)
        {
            write(lost.getPath(uid, number), objects[number]);
            insert.sizes.emplace(number, objects[number].size());
        }
        return insert;
    }

    static String makeArchive(const Names & names)
    {
        PackedFilesWriter writer;
        for (const auto & name : names)
        {
            auto out = writer.writeFile(name);
            writeString("content of " + name, *out);
            out->finalize();
        }
        WriteBufferFromOwnString archive;
        writer.finalize(archive, {}, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);
        return archive.str();
    }

    String makeManifest(const String & uid, const std::vector<String> & objects) const
    {
        Manifest manifest;
        manifest.uid = uid;
        for (size_t number = 0; number < objects.size(); ++number)
            manifest.blobs.push_back(
                {lost.getPath(uid, number).substr(lost.key_prefix.size()), objects[number].size(), "file" + std::to_string(number) + ".bin"});
        manifest.files.push_back({"count.txt", "5"});
        return serializeRecord(manifest);
    }

    std::optional<CopiedInsert> copy(const UncertainInsert & insert)
    {
        damaged = 0;
        auto manifest = readUncertainInsert(lost, insert, getLogger("SharedMergeTreeUncertainInserts"), damaged);
        if (!manifest)
            return {};
        return copyUncertainInsert(lost, insert, std::move(*manifest), recovered, copy_uid);
    }

    static String read(const String & path)
    {
        String text;
        ReadBufferFromFile in(path);
        readStringUntilEOF(text, in);
        return text;
    }
};

TEST_F(SharedMergeTreeUncertainInserts, Find)
{
    TableState state;
    state.incarnation = lost.incarnation;
    state.epochs = {{.epoch = a, .state = "open", .mark = 2}, {.epoch = b, .state = "closed", .mark = 1}};
    state.committed = {a + "-i3"};

    const auto now = std::filesystem::file_time_type::clock::now();
    auto add = [&](const String & uid, size_t objects, int minutes)
    {
        for (size_t number = 0; number < objects; ++number)
        {
            const auto path = lost.getPath(uid, number);
            write(path, String(number + 1, 'x'));
            /// The first object is the oldest one.
            std::filesystem::last_write_time(path, now + std::chrono::minutes(minutes) + std::chrono::seconds(number));
        }
    };
    /// The state decides about these.
    add(a + "-i1", 1, 0);
    add(a + "-i3", 2, 0);
    add(b + "-i0", 1, 0);
    /// No client waits for these without the recovery position.
    add(a + "-m5", 1, 0);
    add(a + "-c5", 1, 0);
    add(a + "-u5", 1, 0);
    /// Another table.
    write(recovered.getPath(a + "-i9", 0), "x");

    add(a + "-i12", 1, 3);
    add(a + "-i2", 3, 3);
    add(b + "-i1", 1, 2);
    add(unknown + "-i0", 1, 1);
    add(a + "-i100", 1, 4);
    add(a + "-i20", 1, 4);

    const auto inserts = findUncertainInserts(lost, state, [] {});
    std::vector<std::pair<String, bool>> found;
    for (const auto & insert : inserts)
        found.emplace_back(insert.uid, insert.is_epoch_closed);
    /// Of the two that began at the same moment, the last object of one is newer.
    EXPECT_EQ(found, (std::vector<std::pair<String, bool>>{{unknown + "-i0", false}, {b + "-i1", true}, {a + "-i12", false}, {a + "-i2", false},
        {a + "-i20", false}, {a + "-i100", false}}));
    ASSERT_EQ(inserts[3].sizes.size(), 3);
    EXPECT_EQ(inserts[3].sizes.at(2), 3);
    EXPECT_EQ(inserts[3].written - inserts[2].written, 2);
}

TEST_F(SharedMergeTreeUncertainInserts, OneObject)
{
    const auto uid = a + "-i0";
    const auto whole = makeArchive({"columns.txt", "insert_tokens.txt", "data.bin"});
    const auto copied = copy(put(uid, {whole}));
    ASSERT_TRUE(copied);
    EXPECT_EQ(copied->own_blobs, 1);
    EXPECT_EQ(copied->own_bytes, whole.size());
    EXPECT_TRUE(copied->manifest_text.empty());
    ASSERT_EQ(copied->manifest.blobs.size(), 1);
    EXPECT_EQ(copied->manifest.blobs[0].path, "data.packed");
    EXPECT_EQ(lost.key_prefix + copied->manifest.blobs[0].key, recovered.getPath(copy_uid, 0));
    EXPECT_EQ(read(recovered.getPath(copy_uid, 0)), whole);

    const auto projection = makeArchive({"columns.txt", "data.bin"});
    /// The second one asks for 2^56 files.
    for (const auto & object : {projection, String(100, '\1'), String(100, '\0'), String("\0", 1), String(), whole + "x", whole.substr(0, whole.size() - 1), whole.substr(0, 30)})
    {
        std::filesystem::remove(recovered.getPath(copy_uid, 0));
        EXPECT_FALSE(copy(put(uid, {object}))) << object.size();
        EXPECT_EQ(damaged, 0) << "a client has got no answer";
        EXPECT_FALSE(std::filesystem::exists(recovered.getPath(copy_uid, 0)));
    }
}

TEST_F(SharedMergeTreeUncertainInserts, SeveralObjects)
{
    const auto uid = a + "-i0";
    const std::vector<String> files{"first", "second!"};
    const auto manifest = makeManifest(uid, files);
    const auto insert = put(uid, {files[0], files[1], manifest});

    const auto copied = copy(insert);
    ASSERT_TRUE(copied);
    EXPECT_EQ(copied->own_blobs, 3);
    EXPECT_EQ(copied->own_bytes, files[0].size() + files[1].size() + copied->manifest_text.size());
    EXPECT_EQ(read(recovered.getPath(copy_uid, 1)), files[1]);
    EXPECT_EQ(read(recovered.getPath(copy_uid, 2)), copied->manifest_text);
    const auto parsed = parseRecord<Manifest>(copied->manifest_text);
    EXPECT_EQ(parsed.uid, copy_uid);
    ASSERT_EQ(parsed.blobs.size(), 2);
    EXPECT_EQ(lost.key_prefix + parsed.blobs[1].key, recovered.getPath(copy_uid, 1));
    EXPECT_EQ(parsed.blobs[1].path, "file1.bin");
    EXPECT_EQ(parsed.files.at(0).data, "5");
    /// The lost table keeps its own.
    EXPECT_EQ(read(lost.getPath(uid, 2)), manifest);

    auto is_left_out = [&](const UncertainInsert & changed) { return !copy(changed); };
    auto without = [&](UInt64 number)
    {
        auto changed = insert;
        changed.sizes.erase(number);
        return changed;
    };
    EXPECT_TRUE(is_left_out(without(2))) << "the manifest is missing";
    EXPECT_EQ(damaged, 0);
    EXPECT_TRUE(is_left_out(without(1)));
    EXPECT_EQ(damaged, 1);
    EXPECT_TRUE(is_left_out(without(0)));
    auto shorter = insert;
    shorter.sizes[1] = 3;
    EXPECT_TRUE(is_left_out(shorter));
    EXPECT_EQ(damaged, 1);
    EXPECT_TRUE(is_left_out(put(uid, {files[0], files[1], manifest.substr(0, manifest.size() - 1)})));
    EXPECT_EQ(damaged, 1);
    EXPECT_TRUE(is_left_out(put(uid, {files[0], files[1], makeManifest(a + "-i1", files)}))) << "of another insert";
    EXPECT_FALSE(is_left_out(put(uid, {files[0], files[1], manifest})));
    EXPECT_EQ(damaged, 0);

    EXPECT_FALSE(isBeingDeleted(lost, insert));
    /// It was there when the table was listed.
    std::filesystem::remove(lost.getPath(uid, 0));
    EXPECT_ANY_THROW(copy(insert));
    EXPECT_TRUE(isBeingDeleted(lost, insert));
}

/// Such an error does not mean that the insert was discarded.
TEST_F(SharedMergeTreeUncertainInserts, CannotCopy)
{
    const auto insert = put(a + "-i0", {makeArchive({"insert_tokens.txt"})});
    write(std::filesystem::path(recovered.getPath(copy_uid, 0)).parent_path().string(), "a file instead of the directory");
    EXPECT_ANY_THROW(copy(insert));
}

}
}
