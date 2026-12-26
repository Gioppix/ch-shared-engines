#include <Storages/SharedMergeTree/Records.h>
#include <Common/Exception.h>
#include <gtest/gtest.h>

#include <limits>


namespace DB::SharedMergeTree
{
namespace
{

constexpr auto epoch = "0123456789abcdef0123456789abcdef";
constexpr auto incarnation = "01230123012301230123012301230123";

constexpr unsigned char marker[] =
{
#embed "data/marker"
};
constexpr unsigned char registry[] =
{
#embed "data/registry"
};
constexpr unsigned char table[] =
{
#embed "data/table"
};
constexpr unsigned char position[] =
{
#embed "data/position"
};
constexpr unsigned char reference[] =
{
#embed "data/ref"
};

template <typename T, size_t N>
T checkFixture(const unsigned char (&bytes)[N])
{
    std::string_view text(reinterpret_cast<const char *>(bytes), N);
    auto value = parseRecord<T>(text);
    EXPECT_EQ(serializeRecord(value), text);
    return value;
}

TEST(SharedMergeTreeRecords, Identity)
{
    auto m = checkFixture<TableMarker>(marker);
    auto t = checkFixture<TableObject>(table);
    auto r = checkFixture<RegistryEntry>(registry);
    auto ref = checkFixture<Reference>(reference);
    EXPECT_EQ(m.root, t.root);
    EXPECT_EQ(m.root_id, r.root_id);
    EXPECT_EQ(t.incarnation, incarnation);
    EXPECT_EQ(t.table_path, r.table_path);
    EXPECT_EQ(r.shards, 16);
    EXPECT_EQ(ref.own_bytes, 295);

    r.table_path = "/a/../b";
    EXPECT_THROW(serializeRecord(r), Exception);
    m.shards = 257;
    EXPECT_THROW(serializeRecord(m), Exception);
}

TEST(SharedMergeTreeRecords, AttemptIDs)
{
    for (char kind : std::string_view("iumcf"))
    {
        AttemptID id{epoch, kind, std::numeric_limits<UInt64>::max()};
        auto parsed = AttemptID::parse(id.toString());
        EXPECT_EQ(parsed.epoch, epoch);
        EXPECT_EQ(parsed.kind, kind);
        EXPECT_EQ(parsed.counter, id.counter);
    }

    auto id = AttemptID::parse(String(epoch) + "-i0");
    EXPECT_EQ(id.blobKey(incarnation, 16, 1), "03/01230123012301230123012301230123/0123456789abcdef0123456789abcdef/i0/1");
    EXPECT_THROW(id.blobKey(incarnation, 0, 0), Exception);
    id.kind = 'f';
    EXPECT_THROW(id.blobKey(incarnation, 16, 0), Exception);

    for (const auto * suffix : {"", "-i", "-i01", "-i+1", "-i-1", "-m1 ", "-_0", "-i18446744073709551616", "-c1/2"})
        EXPECT_THROW(AttemptID::parse(String(epoch) + suffix), Exception) << suffix;
    EXPECT_THROW(AttemptID::parse("0123456789abcdef0123456789abcdeF-i0"), Exception);
}

TEST(SharedMergeTreeRecords, Position)
{
    EXPECT_EQ(checkFixture<Position>(position).applied, -1);
    auto text = "format version: 1\nin use: 3\nwrites: 7\nresolved: 9\t8\t7\t6\napplied: 11\nin use: 2\n";
    auto value = parseRecord<Position>(text);
    EXPECT_EQ(value.in_use, (VectorWithMemoryTracking<Int64>{3, 2}));
    EXPECT_EQ(value.resolved, (Resolved{9, 8, 7, 6}));
    EXPECT_EQ(serializeRecord(value), "format version: 1\nwrites: 7\napplied: 11\nin use: 3\nin use: 2\nresolved: 9\t8\t7\t6\n");

    for (const auto * bad : {"", "-0", "00", "-2", "1.0", " 1", "1\t", "9223372036854775808"})
        EXPECT_THROW(parseRecord<Position>(String("format version: 1\nwrites: 0\napplied: ") + bad + "\nresolved: 0\t0\t0\t0\n"), Exception);
    for (const auto * bad : {"", "0\t0\t0", "0\t0\t0\t0\t", "0\t0\t0\t-1", "0\t0\t0\t01"})
        EXPECT_THROW(parseRecord<Position>(String("format version: 1\nwrites: 0\napplied: -1\nresolved: ") + bad + "\n"), Exception);
}

TEST(SharedMergeTreeRecords, StrictVersionAndKeys)
{
    const String text = "format version: 1\nlayout version: 1\n";
    EXPECT_EQ(serializeRecord(Format{}), text);
    for (size_t size = 0; size < text.size(); ++size)
        EXPECT_THROW(parseRecord<Format>(text.substr(0, size)), Exception);
    for (const auto * extra : {"\n", ": value\n", "format version: 1\n", "layout version: 1\n", "feature: new\n", "unknown: x\n", "x-bad\n"})
        EXPECT_THROW(parseRecord<Format>(text + extra), Exception) << extra;
    EXPECT_THROW(parseRecord<Format>("format version: 2\nlayout version: 1\n"), Exception);
    EXPECT_THROW(parseRecord<Format>("format version: 1\nlayout version: 2\n"), Exception);
    EXPECT_THROW(parseRecord<Recovery>("format version: 1\ngeneration: 0\nstate: on\nposition: 0\n"), Exception);

    const auto extended = text + "x-test: a: b\tc\\t\nx-test: d\n";
    auto format = parseRecord<Format>(extended);
    EXPECT_EQ(serializeRecord(format), extended);
    format.extensions.emplace_back("x-bad: data\nfeature: magic");
    EXPECT_THROW(serializeRecord(format), Exception);
}

TEST(SharedMergeTreeRecords, Escapes)
{
    Epoch value;
    value.server = epoch;
    value.replica = "r1";
    value.host = "host: 9000\n\t'\\\r\b\f";
    value.host.push_back('\0');
    value.supported_features = {"first", "second"};
    auto parsed = parseRecord<Epoch>(serializeRecord(value));
    EXPECT_EQ(value.host, parsed.host);
    EXPECT_EQ(value.supported_features, parsed.supported_features);
    for (const auto * invalid : {"\\N", "\\xzz", "x\\", "x\ty", "x\ry"})
        EXPECT_THROW(parseRecord<Epoch>(String("format version: 1\nreplica: r\nserver: ") + epoch + "\nhost: " + invalid
            + "\nsupported layout: 1\ncreated: 1\n"), Exception);
}

}
}
