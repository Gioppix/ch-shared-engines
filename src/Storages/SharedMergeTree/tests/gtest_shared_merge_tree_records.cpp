#include <Storages/SharedMergeTree/LogEntry.h>
#include <Storages/SharedMergeTree/PartRecord.h>
#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/getTTLHashes.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Poco/AutoPtr.h>
#include <Poco/ConsoleChannel.h>
#include <Poco/Logger.h>
#include <base/demangle.h>
#include <gtest/gtest.h>

#include <limits>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}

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

constexpr unsigned char packed_record[] =
{
#embed "data/packed"
};
constexpr unsigned char full_record[] =
{
#embed "data/full"
};
constexpr unsigned char clone_record[] =
{
#embed "data/clone"
};
constexpr unsigned char manifest_record[] =
{
#embed "data/manifest"
};
constexpr unsigned char empty_file_record[] =
{
#embed "data/manifest_empty"
};
constexpr unsigned char retired_record[] =
{
#embed "data/retired"
};

constexpr unsigned char create_record[] =
{
#embed "data/create"
};
constexpr unsigned char insert_record[] =
{
#embed "data/insert"
};
constexpr unsigned char merge_record[] =
{
#embed "data/merge"
};
constexpr unsigned char detach_record[] =
{
#embed "data/detach"
};

template <typename T, size_t N>
T checkFixture(const unsigned char (&bytes)[N])
{
    std::string_view text(reinterpret_cast<const char *>(bytes), N);
    auto value = parseRecord<T>(text);
    EXPECT_EQ(serializeRecord(value), text);
    return value;
}

template <typename T>
void expectInvalidRecord(const T & record)
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// The test runner can disable the root logger. Enable it only in the child.
    EXPECT_DEATH(
        {
            Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel);
            Poco::Logger::root().setChannel(channel);
            Poco::Logger::root().setLevel("fatal");
            serializeRecord(record);
        },
        "Cannot serialize");
#else
    try
    {
        serializeRecord(record);
        FAIL() << "Serialized an invalid record";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR);
        EXPECT_TRUE(e.message().contains("Cannot serialize"));
        EXPECT_TRUE(e.message().contains(demangle(typeid(T).name())));
    }
#endif
}

TEST(SharedMergeTreeRecords, Identity)
{
    auto m = checkFixture<TableMarker>(marker);
    EXPECT_FALSE(m.database_entry);
    m.database_entry = {.zookeeper_path = "/db", .czxid = 12, .number = 0};
    const String with_entry = serializeRecord(m);
    EXPECT_TRUE(with_entry.ends_with("\nx-database entry: /db\t12\t0\n"));
    EXPECT_EQ(serializeRecord(parseRecord<TableMarker>(with_entry)), with_entry);
    EXPECT_THROW(parseRecord<TableMarker>(with_entry + "x-database entry: /db\t12\t0\n"), Exception);

    /// The fixture has no checksum, as older versions have written it. Now there is always one.
    const String without_checksum(reinterpret_cast<const char *>(table), sizeof(table));
    const auto t = parseRecord<TableObject>(without_checksum);
    const auto with_checksum = serializeRecord(t);
    EXPECT_EQ(with_checksum, without_checksum + "x-checksum: " + sipHash128String(without_checksum) + "\n");
    EXPECT_EQ(serializeRecord(parseRecord<TableObject>(with_checksum)), with_checksum);

    auto r = checkFixture<RegistryEntry>(registry);
    auto ref = checkFixture<Reference>(reference);
    EXPECT_EQ(m.root, t.root);
    EXPECT_EQ(m.root_id, r.root_id);
    EXPECT_EQ(t.incarnation, incarnation);
    EXPECT_EQ(t.table_path, r.table_path);
    EXPECT_EQ(r.shards, 16);
    EXPECT_EQ(ref.own_bytes, 295);

    r.table_path = "/a/../b";
    try
    {
        serializeRecord(r);
        FAIL() << "Accepted a relative path component";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
    }
    m.shards = 257;
    expectInvalidRecord(m);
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

TEST(SharedMergeTreeRecords, OwnerOfBlobKey)
{
    for (char kind : std::string_view("iumc"))
    {
        for (UInt64 counter : {UInt64(0), UInt64(17), std::numeric_limits<UInt64>::max()})
        {
            const AttemptID id{epoch, kind, counter};
            const auto parsed = AttemptID::tryParseBlobKey(id.blobKey(incarnation, 16, 12), incarnation, 16);
            ASSERT_TRUE(parsed);
            EXPECT_EQ(parsed->toString(), id.toString());
        }
    }

    const String directory = fmt::format("03/{}/{}/", incarnation, epoch);
    EXPECT_TRUE(AttemptID::tryParseBlobKey(directory + "i0/1", incarnation, 16));
    /// Whoever cannot say whose object it is must not delete it, so nothing is guessed and nothing is thrown.
    for (const auto * suffix : {"", "i0", "i0/", "i0/01", "i00/1", "i0/1/", "i0/1/2", "i0/+1", "i0/-1", "i0/1 ", "i0/x", "i/1", "/1", "f0/1", "x0/1", "I0/1",
        "i18446744073709551616/1", "i0/18446744073709551616", "i0//1"})
        EXPECT_FALSE(AttemptID::tryParseBlobKey(directory + suffix, incarnation, 16)) << suffix;
    for (const auto & key : {
        String(),
        String("recovery/") + incarnation + "/table",
        "/" + directory + "i0/1",
        /// Another shard, table, number of shards or epoch.
        fmt::format("04/{}/{}/i0/1", incarnation, epoch),
        fmt::format("3/{}/{}/i0/1", incarnation, epoch),
        fmt::format("03/{}/{}/i0/1", epoch, epoch),
        fmt::format("03/{}/{}/i0/1", incarnation, String(epoch).substr(1)),
        fmt::format("03/{}/0123456789abcdef0123456789abcdeF/i0/1", incarnation)})
        EXPECT_FALSE(AttemptID::tryParseBlobKey(key, incarnation, 16)) << key;
}

TEST(SharedMergeTreeRecords, LastOwnerOfReplicaName)
{
    Replica owner{epoch, incarnation, String(32, 'a'), {}, {}};
    auto text = serializeRecord(owner);
    auto parsed = parseRecord<Replica>(text);
    EXPECT_EQ(parsed.epoch, owner.epoch);
    EXPECT_EQ(parsed.server, owner.server);
    EXPECT_EQ(parsed.table_uuid, owner.table_uuid);
    EXPECT_THROW(parseRecord<Replica>(text.substr(0, text.find("table uuid:"))), Exception);
    EXPECT_THROW(parseRecord<Replica>(text.substr(0, text.find("server:"))), Exception);
    EXPECT_THROW(parseRecord<Replica>("format version: 1\n"), Exception);

    EXPECT_FALSE(parsed.database_replica);
    owner.database_replica = {"/databases/d", "s\t1", "r"};
    const auto with_database = serializeRecord(owner);
    EXPECT_EQ(with_database, text + "database replica: /databases/d\ts\\t1\tr\n");
    EXPECT_EQ(parseRecord<Replica>(with_database).database_replica, owner.database_replica);
    for (const auto * value : {"", "/databases/d", "/databases/d\ts", "/databases/d\t\tr", "/databases/d\ts\t", "databases/d\ts\tr", "/databases/d\ts\tr\tr"})
        EXPECT_THROW(parseRecord<Replica>(fmt::format("{}database replica: {}\n", text, value)), Exception) << value;
    owner.database_replica.reset();

    text.replace(text.find(owner.table_uuid), owner.table_uuid.size(), String(32, '0'));
    EXPECT_THROW(parseRecord<Replica>(text), Exception);
    owner.table_uuid = String(32, '0');
    expectInvalidRecord(owner);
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
    expectInvalidRecord(format);
}

TEST(SharedMergeTreeRecords, EpochCapabilitiesAreNotRequiredFeatures)
{
    const String prefix = String("format version: 1\nreplica: r\nserver: ") + epoch + "\nhost: host\nsupported layout: ";
    const String suffix = "\nsupported feature: future\ncreated: 1\nsession timeout: 30000\n";
    EXPECT_THROW(parseRecord<Epoch>(prefix + "0" + suffix), Exception);
    for (const auto * version : {"1", "2"})
    {
        const auto text = prefix + version + suffix;
        const auto value = parseRecord<Epoch>(text);
        EXPECT_EQ(value.supported_features, (VectorWithMemoryTracking<String>{"future"}));
        EXPECT_EQ(serializeRecord(value), text);
    }
    EXPECT_EQ(Epoch{}.supported_layout, 1);
}

TEST(SharedMergeTreeRecords, EpochLiveness)
{
    const String header = String("format version: 1\nreplica: r\nserver: ") + epoch + "\nhost: host\nsupported layout: 1\ncreated: 1\n";
    const auto prefix = header + "session timeout: ";
    EXPECT_THROW(parseRecord<Epoch>(header), Exception);
    for (const auto * timeout : {"0", "-1", "2147483648", "1\nsession timeout: 1"})
        EXPECT_THROW(parseRecord<Epoch>(prefix + timeout + "\n"), Exception);
    auto value = parseRecord<Epoch>(prefix + "1\n");
    EXPECT_FALSE(value.data_directory);
    EXPECT_EQ(value.session_timeout_ms, 1);
    value.session_timeout_ms = 0;
    expectInvalidRecord(value);
    value.session_timeout_ms = 2147483648;
    expectInvalidRecord(value);
    const auto text = prefix + "2147483647\ndata directory: ";
    value = parseRecord<Epoch>(text + epoch + "\n");
    EXPECT_EQ(value.session_timeout_ms, 2147483647);
    EXPECT_EQ(value.data_directory, epoch);
    EXPECT_EQ(serializeRecord(value), text + epoch + "\n");
    for (const auto & directory : {String{}, String(32, '0'), String(31, 'a'), String(32, 'F')})
    {
        EXPECT_THROW(parseRecord<Epoch>(text + directory + "\n"), Exception);
        value.data_directory = directory;
        expectInvalidRecord(value);
    }
}

TEST(SharedMergeTreeRecords, DamageIsNotAnUnknownVersion)
{
    auto code = [](const String & text)
    {
        try
        {
            parseRecord<Format>(text);
        }
        catch (const Exception & e)
        {
            return e.code();
        }
        return 0;
    };
    const String text = "format version: 1\nlayout version: 1\n";
    EXPECT_EQ(code(text), 0);
    for (const auto * version : {"0", "2", "18446744073709551615"})
        EXPECT_EQ(code(String("format version: ") + version + "\nlayout version: 1\n"), ErrorCodes::UNKNOWN_FORMAT_VERSION) << version;
    for (size_t size = 0; size < text.size(); ++size)
        EXPECT_EQ(code(text.substr(0, size)), ErrorCodes::CORRUPTED_DATA) << size;
    for (const auto * damaged : {"x", "\n", "format version: 01\n", "format version: \n", "format version: -2\n", "format version: 2x\n",
            "format version: 18446744073709551616\n", "format version:2\n", "Format version: 2\n"})
        EXPECT_EQ(code(damaged), ErrorCodes::CORRUPTED_DATA) << damaged;
    for (const auto * value : {"\\", "\\N", "\\x61", "\\u", "a\\\\\\"})
        EXPECT_EQ(code(text + "x-test: " + value + "\n"), ErrorCodes::CORRUPTED_DATA) << value;
    EXPECT_EQ(code(text + "x-test: \\\\N\n"), 0);
}

TEST(SharedMergeTreeRecords, UnsupportedRecovery)
{
    const String data = "format version: 1\ngeneration: 0\nstate: off\nposition: 0\n";
    EXPECT_EQ(serializeRecord(parseRecord<Recovery>(data)), data);
    try
    {
        parseRecord<Recovery>("format version: 1\ngeneration: 0\nstate: future\nposition: 0\n");
        FAIL() << "Accepted an unsupported recovery state";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::UNKNOWN_FORMAT_VERSION);
    }
}

TEST(SharedMergeTreeRecords, BoundedDiagnostics)
{
    auto check = []<typename T>(const T &, const String & prefix, const String & suffix)
    {
        try
        {
            parseRecord<T>(prefix + "future\\n" + String(1000, 'x') + suffix);
            FAIL() << "Accepted an unsupported feature or state";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::UNKNOWN_FORMAT_VERSION);
            EXPECT_TRUE(e.message().contains("future\\n"));
            EXPECT_FALSE(e.message().contains('\n'));
            EXPECT_LT(e.message().size(), 512);
        }
    };
    check(Format{}, "format version: 1\nlayout version: 1\nfeature: ", "\n");
    check(Recovery{}, "format version: 1\ngeneration: 0\nstate: ", "\nposition: 0\n");
}

TEST(SharedMergeTreeRecords, RecoverableTable)
{
    Format format;
    EXPECT_FALSE(format.has(Format::recovery));
    format.features.emplace_back(Format::recovery);
    const String format_text = "format version: 1\nlayout version: 1\nfeature: recovery\n";
    EXPECT_EQ(serializeRecord(format), format_text);
    EXPECT_TRUE(parseRecord<Format>(format_text).has(Format::recovery));
    EXPECT_THROW(parseRecord<Format>(format_text + "feature: recovery\n"), Exception);

    const auto id = AttemptID{epoch, 'f', 0}.toString();
    auto text = [&](const String & generation, const String & state, const String & last, const String & id_line)
    {
        return "format version: 1\ngeneration: " + generation + "\nstate: " + state + "\nposition: " + last + "\n" + id_line;
    };
    const String id_line = "id: " + id + "\n";
    for (const auto * state : {"starting", "on"})
    {
        const auto recovery = parseRecord<Recovery>(text("2", state, "7", id_line));
        EXPECT_EQ(recovery.state, state);
        EXPECT_EQ(recovery.id, id);
        EXPECT_EQ(serializeRecord(recovery), text("2", state, "7", id_line));
        EXPECT_THROW(parseRecord<Recovery>(text("0", state, "7", id_line)), Exception);
        EXPECT_THROW(parseRecord<Recovery>(text("2", state, "7", "")), Exception);
        EXPECT_THROW(parseRecord<Recovery>(text("2", state, "7", "id: x\n")), Exception);
    }
    EXPECT_THROW(parseRecord<Recovery>(text("0", "off", "0", id_line)), Exception);
    EXPECT_THROW(parseRecord<Recovery>(text("0", "off", "1", "")), Exception);

    const String tokens = "format version: 1\ntoken: all_1_2\ntoken: all_3_4\n";
    EXPECT_EQ(parseRecord<InsertTokens>(tokens).tokens.size(), 2);
    EXPECT_EQ(serializeRecord(parseRecord<InsertTokens>(tokens)), tokens);
    EXPECT_THROW(parseRecord<InsertTokens>(tokens + "token: all_1_2\n"), Exception);
}

TEST(SharedMergeTreeRecords, CanonicalExtensions)
{
    const String header = "format version: 1\nlayout version: 1\n";
    const auto text = header + "x-test: \\r\t\\0\t\t\\t\t\\'\t\\\\\n";
    EXPECT_EQ(serializeRecord(parseRecord<Format>(text)), text);
    for (const auto & bad : VectorWithMemoryTracking<String>{"\r", String("a\0b", 3), "\\N", "\\x42", "trailing\\", "a'b"})
    {
        auto line = "x-test: good\t" + bad;
        EXPECT_THROW(parseRecord<Format>(header + line + "\n"), Exception);
        Format format;
        format.extensions.push_back(line);
        expectInvalidRecord(format);
    }
}

TEST(SharedMergeTreeRecords, ExtensionKeys)
{
    const String header = "format version: 1\nlayout version: 1\n";
    for (const auto * key : {"x-a", "x-1", "x-foo bar-2", "x-1--2  3"})
    {
        const auto text = header + key + ": data\n";
        EXPECT_EQ(serializeRecord(parseRecord<Format>(text)), text);
    }
    for (const auto * key : {"x-", "x--a", "x-a-", "x-A", "x- a", "x-a ", "x-a:b", "x-a_b", "x-a\bb", "x-a\fb"})
    {
        auto line = String(key) + ": data";
        EXPECT_THROW(parseRecord<Format>(header + line + "\n"), Exception);
        Format format;
        format.extensions.push_back(line);
        expectInvalidRecord(format);
    }
}

TEST(SharedMergeTreeRecords, InvalidFieldContext)
{
    try
    {
        parseRecord<Mutations>("format version: 1\nnext: 123bad" + String(1000, 'x') + "\n");
        FAIL() << "Accepted an invalid number";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA);
        EXPECT_TRUE(e.message().contains("next"));
        EXPECT_TRUE(e.message().contains("123bad"));
        EXPECT_LT(e.message().size(), 512);
    }
    expectInvalidRecord(Mutations{10'000'000'000ULL, {}, {}});
    expectInvalidRecord(Mutations{1, 0, {}});
    auto create = checkFixture<LogEntry>(create_record);
    create.replica = "a/b";
    try
    {
        serializeRecord(create);
        FAIL() << "Accepted a slash in a replica name";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
    }
}

TEST(SharedMergeTreeRecords, MembershipAndCleaning)
{
    const String header = "format version: 1\n";
    const String id = epoch;
    auto check = [&]<typename T>(const T &, const String & valid, const String & invalid)
    {
        EXPECT_EQ(serializeRecord(parseRecord<T>(header + valid)), header + valid);
        EXPECT_THROW(parseRecord<T>(header + invalid), Exception);
    };
    check(RootID{}, "root id: " + id + "\n", "root id: bad\n");
    check(Active{}, "server: " + id + "\n", "server: bad\n");
    check(Cleaner{}, "epoch: " + id + "\n", "epoch: bad\n");
    check(ClosedEpochs{}, "epoch: " + id + "\n", "epoch: bad\n");
    check(ClosedEpoch{}, "created: 1\n", "created: -1\n");
    check(Token{}, "name: all_1_1_0\nuid: " + id + "-i1\nblock: 1\n", "name: all_1_1_0\nuid: " + id + "-f1\nblock: 1\n");
    check(BlockNumbers{}, "base: 100\nvoid: 1\t2\n", "base: 100\nvoid: 2\t1\n");
    check(Mutations{}, "next: 9999999999\n", "next: 10000000000\n");
    check(Mutations{}, "next: 1\naltered: 2\n", "next: 1\naltered: 0\n");
    check(Mutations{}, "next: 1\n", "next: 1\naltered: -1\n");
    /// A mutation without an `ALTER` writes the record back as it was, except for the next id.
    auto mutations = parseRecord<Mutations>(header + "next: 1\naltered: 2\n");
    ++mutations.next;
    EXPECT_EQ(serializeRecord(mutations), header + "next: 2\naltered: 2\n");
    check(Cleaning{}, "uid: " + id + "-i0\n", "uid: " + id + "-f0\n");
    check(LastCleaning{}, "finished: 1\nreplica: r1\nerror: x\n", "finished: 1\nreplica: r1\nerror: \n");
    check(Attempt{}, "type: insert\ncreated: 1\n", "type: other\ncreated: 1\n");
    const auto job = header + "type: mutate\nuid: " + id;
    const String fields = "\ntarget: all_1_1_0_1\ninput: all_1_1_0\ncreated: 1\n";
    EXPECT_EQ(serializeRecord(parseRecord<Job>(job + "-m0" + fields)), job + "-m0" + fields);
    EXPECT_THROW(parseRecord<Job>(job + "-i0" + fields), Exception);
    EXPECT_THROW(parseRecord<Job>(job + "-m0" + fields + "input: all_2_2_0\n"), Exception);
    EXPECT_THROW(parseRecord<Job>(job + "-m0\ntarget: all_1_1_0_1\ncreated: 1\n"), Exception);
}

TEST(SharedMergeTreeRecords, UnconfirmedPart)
{
    auto part = checkFixture<PartRecord>(packed_record);
    auto rename = [&](String & text, const String & from, const String & to)
    {
        for (size_t i = 0; (i = text.find(from, i)) != String::npos; i += to.size())
            text.replace(i, from.size(), to);
    };
    auto text = serializeRecord(part);
    rename(text, "-i0", "-c0");
    rename(text, "/i0/", "/c0/");
    part = parseRecord<PartRecord>(text);
    part.unconfirmed = {.status = "open", .written = 5};
    text = serializeRecord(part);
    EXPECT_NE(text.find("unconfirmed: open\t5\n"), String::npos);
    EXPECT_EQ(serializeRecord(parseRecord<PartRecord>(text)), text);
    part.unconfirmed->status = "duplicate";
    EXPECT_EQ(parseRecord<PartRecord>(serializeRecord(part)).unconfirmed.value().status, "duplicate");
    EXPECT_FALSE(parseRecord<PartRecord>(text).unconfirmed.value().recovered_version);
    /// The table was recovered with an older structure.
    auto newer = part;
    newer.metadata_version = 7;
    newer.unconfirmed->recovered_version = 6;
    auto newer_text = serializeRecord(newer);
    EXPECT_NE(newer_text.find("unconfirmed: duplicate\t5\t6\n"), String::npos);
    EXPECT_EQ(parseRecord<PartRecord>(newer_text).unconfirmed.value().recovered_version, 6);
    rename(newer_text, "duplicate\t5\t6\n", "duplicate\t5\t7\n");
    EXPECT_THROW(parseRecord<PartRecord>(newer_text), Exception);

    const String dep = String("dep: ") + epoch + "-i7\t01230123012301230123012301230123\t1\t20\n";
    auto check = [&](const String & from, const String & to)
    {
        auto changed = text;
        rename(changed, from, to);
        ASSERT_NE(changed, text) << from;
        EXPECT_THROW(parseRecord<PartRecord>(changed), Exception) << to;
    };
    check("unconfirmed: open", "unconfirmed: perhaps");
    check("unconfirmed: open\t5", "unconfirmed: open");
    check("unconfirmed: open\t5", "unconfirmed: open\t5\t");
    check("unconfirmed: open\t5", "unconfirmed: open\t5\t0\t0");
    check("name: 202601_0_0_0", "name: 202601_0_1_0");
    check("name: 202601_0_0_0", "name: 202601_0_0_1");
    check("name: 202601_0_0_0", "name: 202601_0_0_0_3");
    /// It has either copied all of its objects, or none. Any other part can have some.
    auto mixed = text;
    rename(mixed, "/c0/1", "/i7/0");
    rename(mixed, "own blobs: 2", "own blobs: 1");
    rename(mixed, "own bytes: 100\n", "own bytes: 80\n" + dep);
    EXPECT_THROW(parseRecord<PartRecord>(mixed), Exception);
    rename(mixed, "unconfirmed: open\t5\n", "");
    EXPECT_NO_THROW(parseRecord<PartRecord>(mixed));

    /// Only an insert that this table has never committed is unconfirmed.
    auto entry = checkFixture<LogEntry>(insert_record);
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
    auto inserted = serializeRecord(entry);
    const auto own_bytes = inserted.find("own bytes: ");
    ASSERT_NE(own_bytes, String::npos);
    inserted.insert(inserted.find('\n', own_bytes) + 1, "unconfirmed: open\t5\n");
    EXPECT_THROW(parseRecord<LogEntry>(inserted), Exception);
}

TEST(SharedMergeTreeRecords, PartNames)
{
    const String header = "format version: 1\n";
    const auto job = header + "type: mutate\nuid: " + epoch + "-m0\ntarget: ";
    auto part = checkFixture<PartRecord>(packed_record);
    auto removed = checkFixture<LogEntry>(merge_record);
    const VectorWithMemoryTracking<String> invalid_names{
        "foo", "all_2_1_0", "all_1_1", "all_1_1_0_0_0", "a/b_1_1_0", "p.q_1_1_0", "all_01_1_0", "all_-1_1_0",
        "all_1_2147483648_0", "all_1_1_999999999", "all_1_1_4294967295", "all_1_1_0_0", "all_1_1_0_2147483648"};
    for (const auto & name : invalid_names)
    {
        SCOPED_TRACE(name);
        auto replace = [&](String text, const String & from)
        {
            return text.replace(text.find(from), from.size(), name);
        };
        EXPECT_THROW(parseRecord<PartRecord>(replace(serializeRecord(part), part.name)), Exception);
        EXPECT_THROW(parseRecord<LogEntry>(replace(serializeRecord(removed), removed.removed.front().name)), Exception);
        EXPECT_THROW(parseRecord<Token>(header + "name: " + name + "\nuid: " + epoch + "-i0\nblock: 1\n"), Exception);
        EXPECT_THROW(parseRecord<Job>(job + name + "\ninput: all_1_1_0\ncreated: 1\n"), Exception);
        EXPECT_THROW(parseRecord<Job>(job + "all_1_1_0_1\ninput: " + name + "\ncreated: 1\n"), Exception);
    }
    part = checkFixture<LogEntry>(merge_record).added.front().part;
    for (const auto * name : {"A-1_3_5_1_4", "all_0_2147483647_999999998_2147483647"})
    {
        part.name = name;
        EXPECT_EQ(parseRecord<PartRecord>(serializeRecord(part)).name, name);
    }
    auto detach = serializeRecord(checkFixture<LogEntry>(detach_record));
    detach.replace(detach.find("void: all"), 9, "void: p.q");
    EXPECT_THROW(parseRecord<LogEntry>(detach), Exception);
    part.name = "all_2_1_0";
    expectInvalidRecord(part);
}

TEST(SharedMergeTreeRecords, TokensDescribeTheOriginalInsert)
{
    auto read = [&](const String & name, const String & uid)
    {
        return parseRecord<Token>("format version: 1\nname: " + name + "\nuid: " + epoch + "-" + uid + "\nblock: 7\n");
    };
    EXPECT_EQ(read("all_7_7_0", "i0").block, 7);
    EXPECT_EQ(read("all_7_7_1", "i1").block, 7);
    /// An insert that a recovery has found, attached after it.
    EXPECT_EQ(read("all_7_7_0", "c1").block, 7);
    for (const auto * uid : {"u1", "m1", "f1"})
        EXPECT_THROW(read("all_7_7_0", uid), Exception);
    for (const auto * name : {"patch-x-all_7_7_0", "all_7_7_0_2", "all_7_8_1", "all_6_7_1", "all_8_8_0", "all_7_7_2"})
        EXPECT_THROW(read(name, "i1"), Exception);
}

TEST(SharedMergeTreeRecords, PartKindAfterRetirement)
{
    auto read = [&](const String & name, const String & uid)
    {
        return parseRecord<Retired>(String("format version: 1\nuid: ") + epoch + "-" + uid + "\nname: " + name + "\nown blobs: 1\nown bytes: 42\n");
    };
    const String regular = "all_7_7_0";
    const String patch = "patch-x-all_2_2_0_5";
    EXPECT_NO_THROW(read(regular, "i0"));
    EXPECT_NO_THROW(read("all_7_7_1", "i1"));
    EXPECT_NO_THROW(read("all_7_8_2_3", "c0"));
    for (const auto * name : {"all_7_8_1", "all_7_7_2", "all_7_7_1_9"})
        EXPECT_THROW(read(name, "i0"), Exception);
    for (const auto * name : {"patch-x-all_2_3_0_5", "patch-x-all_2_2_1_5", "patch-x-all_2_2_0"})
        EXPECT_THROW(read(name, "u0"), Exception);
    EXPECT_NO_THROW(read(regular, "m0"));
    EXPECT_NO_THROW(read(patch, "u0"));
    EXPECT_NO_THROW(read(patch, "m0"));
    EXPECT_THROW(read(patch, "i0"), Exception);
    /// Of a recovered table.
    EXPECT_NO_THROW(read(patch, "c0"));
    EXPECT_THROW(read(regular, "u0"), Exception);
    auto part = checkFixture<PartRecord>(packed_record);
    auto bytes = serializeRecord(part);
    bytes.replace(bytes.find(part.name), part.name.size(), patch);
    EXPECT_THROW(parseRecord<PartRecord>(bytes), Exception);
}

TEST(SharedMergeTreeRecords, RepeatedSetMembers)
{
    const String header = "format version: 1\n";
    const auto id = String(epoch);
    const auto uid = "uid: " + id + "-i0\n";
    const auto closed = "epoch: " + id + "\n";
    EXPECT_THROW(parseRecord<ClosedEpochs>(header + closed + closed), Exception);
    EXPECT_THROW(parseRecord<Cleaning>(header + uid + uid), Exception);
    EXPECT_THROW(parseRecord<Position>(serializeRecord(Position{}) + "in use: 3\nin use: 3\n"), Exception);
    const auto job = header + "type: merge\nuid: " + id + "-m0\ntarget: all_1_2_1\ncreated: 1\n";
    EXPECT_THROW(parseRecord<Job>(job + "input: all_1_1_0\ninput: all_1_1_0\n"), Exception);
    Epoch capabilities;
    capabilities.session_timeout_ms = 30000;
    capabilities.replica = "r1";
    capabilities.server = epoch;
    EXPECT_THROW(parseRecord<Epoch>(serializeRecord(capabilities) + "supported feature: f\nsupported feature: f\n"), Exception);

    const auto insert = serializeRecord(checkFixture<LogEntry>(insert_record));
    EXPECT_THROW(parseRecord<LogEntry>(insert + "token: t\ntoken: t\n"), Exception);
    const auto forget = header + "type: forget mutation\nepoch: " + id + "\nid: " + id + "-f1\n"
        "resolved: 0\t0\t0\t0\nreplica: r1\ncreated: 1\nforget mutation: 0000000001\n";
    EXPECT_NO_THROW(parseRecord<LogEntry>(forget));
    EXPECT_THROW(parseRecord<LogEntry>(forget + "forget mutation: 0000000001\n"), Exception);
    EXPECT_NO_THROW(parseRecord<BlockNumbers>(header + "base: 0\nvoid: 1\t2\nvoid: 1\t2\n"));
}

TEST(SharedMergeTreeRecords, Escapes)
{
    Epoch value;
    value.session_timeout_ms = 30000;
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
            + "\nsupported layout: 1\ncreated: 1\nsession timeout: 30000\n"), Exception);
}

TEST(SharedMergeTreeRecords, PackedPart)
{
    auto part = checkFixture<PartRecord>(packed_record);
    EXPECT_EQ(part.partition, String("\x01\x00\xab\x00", 4));
    ASSERT_EQ(part.minmax.size(), 2);
    EXPECT_EQ(part.minmax[1].data, "\x02\xfd");
    ASSERT_EQ(part.blobs.size(), 2);
    EXPECT_EQ(part.blobs[1].path, "p.proj/data.packed");
    EXPECT_LT(serializeRecord(part).size(), 1024);

    const auto text = serializeRecord(part);
    auto reject = [&](std::string_view from, std::string_view to)
    {
        auto malformed = text;
        ASSERT_NE(malformed.find(from), String::npos);
        malformed.replace(malformed.find(from), from.size(), to);
        EXPECT_THROW(parseRecord<PartRecord>(malformed), Exception) << to;
    };
    reject("01fe", "01FE");
    reject("minmax_y.idx", "minmax_x.idx");
    reject("0100ab00", "0100ab0");
    reject("ABCDEF", "abcdef");
    reject("packed\nhead", "new\nhead");
    reject("8\t16", "20\t16");
    reject("8\t16", "8\t81");
    reject("p.proj/data.packed", "../data.packed");
    reject("p.proj/data.packed", "data.packed");
    reject("i0/1", "i0/0");
    reject("i0/1", "i1/1");
    reject("i0/1", "i0/01");
    reject("03/", "f/");
    reject("own bytes: 100", "own bytes: 99");
    reject("own blobs: 2", "own blobs: 1");
    reject("metadata hash: 47e8", "metadata hash: 47E8");
    reject("metadata hash: 47e8", "metadata hash: 7e8");
    reject("metadata hash: 47e8b52dc506e03e34ab77aab3852e54\n", "");
    reject("projection: p\t12\tf1ef4e1aaf98b116874d2e9c279cbabe\n", "");
    reject("p\t12\tf1ef", "p\t12\tF1ef");
    reject("p\t12\t", "q\t12\t");
    reject("p\t12\t", "p.proj\t12\t");
    reject("p\t12\t", "p\t0\t");
    reject("p\t12\t", "p\t21\t");
    /// One more line than there are archives.
    for (const auto * name : {"p", "q"})
        reject("own blobs", String("projection: ") + name + "\t12\tf1ef4e1aaf98b116874d2e9c279cbabe\nown blobs");
    part.own_blobs = 3;
    part.own_bytes += 10;
    part.blobs[1].key.back() = '2';
    EXPECT_EQ(parseRecord<PartRecord>(serializeRecord(part)).own_blobs, 3);
    EXPECT_THROW(parseRecord<PartRecord>(text + "small files: data\n"), Exception);
}

TEST(SharedMergeTreeRecords, BlobLocation)
{
    auto part = checkFixture<PartRecord>(packed_record);
    EXPECT_NO_THROW(part.checkOwnKeys(incarnation, 16));
    EXPECT_THROW(part.checkOwnKeys(String(32, 'f'), 16), Exception);
    EXPECT_THROW(part.checkOwnKeys(incarnation, 1), Exception);
    auto full = checkFixture<PartRecord>(full_record);
    auto manifest = checkFixture<Manifest>(manifest_record);
    auto clone = checkFixture<PartRecord>(clone_record);
    EXPECT_NO_THROW(full.checkOwnKeys(incarnation, 16, &manifest));
    EXPECT_NO_THROW(clone.checkOwnKeys(String(32, 'f'), 1, &manifest));
    manifest.blobs.front().key[0] = 'a';
    EXPECT_THROW(full.checkOwnKeys(incarnation, 16, &manifest), Exception);
    full.manifest->key[0] = 'a';
    EXPECT_THROW(full.checkOwnKeys(incarnation, 16), Exception);
}

TEST(SharedMergeTreeRecords, ManifestAndClone)
{
    auto full = checkFixture<PartRecord>(full_record);
    auto clone = checkFixture<PartRecord>(clone_record);
    auto retired = checkFixture<Retired>(retired_record);
    auto manifest = checkFixture<Manifest>(manifest_record);
    EXPECT_EQ(retired.uid, clone.uid);
    EXPECT_NE(clone.uid, manifest.uid);
    ASSERT_EQ(manifest.files.size(), 2);
    EXPECT_EQ(manifest.files[1].data, "a\nb\n");
    ASSERT_TRUE(full.manifest);
    EXPECT_EQ(full.manifest->size, sizeof(manifest_record));
    EXPECT_NO_THROW(full.checkManifest(manifest));
    EXPECT_NO_THROW(clone.checkManifest(manifest));
    auto text = serializeRecord(manifest);
    EXPECT_THROW(parseRecord<Manifest>(text + "x"), Exception);
    EXPECT_THROW(parseRecord<Manifest>(text.substr(0, text.size() - 1)), Exception);
    text.replace(text.find("count.txt\t3"), 11, "count.txt\t18446744073709551615");
    EXPECT_THROW(parseRecord<Manifest>(text), Exception);
    manifest.files[0].data = String("a\0\nb", 4);
    EXPECT_EQ(parseRecord<Manifest>(serializeRecord(manifest)).files[0].data, manifest.files[0].data);

    manifest.uid = clone.uid;
    EXPECT_THROW(clone.checkManifest(manifest), Exception);
    clone.deps.clear();
    expectInvalidRecord(clone);
    full.manifest->key.back() = '0';
    expectInvalidRecord(full);
}

TEST(SharedMergeTreeRecords, FullPartHasManifestAndNoProjections)
{
    auto part = checkFixture<PartRecord>(full_record);
    part.projections.push_back({"p", 12, String(32, '0')});
    expectInvalidRecord(part);
    part.projections.clear();
    part.manifest.reset();
    part.blobs = checkFixture<Manifest>(manifest_record).blobs;
    part.own_blobs = 1;
    part.own_bytes = 100;
    expectInvalidRecord(part);
}

TEST(SharedMergeTreeRecords, TTLHashes)
{
    const auto part = checkFixture<PartRecord>(packed_record);
    EXPECT_FALSE(part.ttl_hash);
    EXPECT_FALSE(part.column_ttl_hash);

    auto both = part;
    both.ttl_hash = "0123456789abcdef0123456789abcdef";
    both.column_ttl_hash = "fedcba9876543210fedcba9876543210";
    const auto text = serializeRecord(both);
    EXPECT_TRUE(text.contains(
        "\nttl hash: 0123456789abcdef0123456789abcdef\ncolumn ttl hash: fedcba9876543210fedcba9876543210\n"));
    EXPECT_EQ(serializeRecord(parseRecord<PartRecord>(text)), text);

    /// Each one can be there without the other.
    for (auto key : {&PartRecord::ttl_hash, &PartRecord::column_ttl_hash})
    {
        auto one = part;
        one.*key = "0123456789abcdef0123456789abcdef";
        const auto parsed = parseRecord<PartRecord>(serializeRecord(one));
        EXPECT_EQ(parsed.ttl_hash, one.ttl_hash);
        EXPECT_EQ(parsed.column_ttl_hash, one.column_ttl_hash);
        for (const auto * wrong : {"", "0123456789abcdef0123456789abcde", "0123456789ABCDEF0123456789ABCDEF"})
        {
            one.*key = wrong;
            expectInvalidRecord(one);
        }
    }
}

/// The hashes are stored in the parts, but common code writes the text that is hashed. If this test fails because it writes something else now,
/// the bounds in all old parts do not count any more. Then both texts have to be accepted. See `ttl hash` in section 20 of `ARCHITECTURE.md`.
TEST(SharedMergeTreeRecords, TextOfTTLHashes)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    ParserCreateQuery parser;
    const auto ast = parseQuery(parser, R"(
        CREATE TABLE t
        (
            time DateTime64(3, 'Asia/Tokyo'),
            kind Enum8('a' = 1, 'b' = 2),
            k UInt64,
            s UInt64 TTL DATE(time) + INTERVAL 1 MONTH,
            day Date DEFAULT toDate(time + 1),
            `a b` Nullable(String) TTL toDateTime(time) + INTERVAL 2 HOUR,
            unused String DEFAULT toString(k)
        )
        ENGINE = SharedMergeTree ORDER BY k
        TTL toDateTime(time) + INTERVAL 1 DAY DELETE WHERE (kind = 'b') AND (k IN (1, 2)),
            DATE(time) + toIntervalYear(3) GROUP BY k SET s = sum(s),
            day + INTERVAL 1 WEEK TO DISK 'cold',
            day + INTERVAL 10 YEAR DELETE
        )", /*max_query_size=*/ 0, /*max_parser_depth=*/ 1000, /*max_parser_backtracks=*/ 1000000);
    const auto & create = ast->as<const ASTCreateQuery &>();

    StorageInMemoryMetadata metadata;
    metadata.setColumns(InterpreterCreateQuery::getColumnsDescription(
        *create.columns_list, getContext().context, LoadingStrictnessLevel::ATTACH));
    TTLTableDescription ttl;
    ttl.definition_ast = create.storage->ttl_table->clone();
    metadata.setTableTTLs(ttl);

    const auto hashes = SharedMergeTree::getTTLHashes(metadata);
    EXPECT_EQ(hashes.rows, sipHash128String(String(
        "toDateTime(time) + toIntervalDay(1) WHERE (kind = 'b') AND (k IN (1, 2))\n"
        "DATE(time) + toIntervalYear(3) GROUP BY k SET s = sum(s)\n"
        "day + toIntervalYear(10)\n"
        "\n"
        "`day` Date DEFAULT toDate(time + 1)\n"
        "`k` UInt64\n"
        "`kind` Enum8('a' = 1, 'b' = 2)\n"
        "`s` UInt64\n"
        "`time` DateTime64(3, 'Asia/Tokyo')\n")));
    EXPECT_EQ(hashes.columns, sipHash128String(String(
        "`a b` toDateTime(time) + toIntervalHour(2)\n"
        "`s` DATE(time) + toIntervalMonth(1)\n"
        "\n"
        "`time` DateTime64(3, 'Asia/Tokyo')\n")));
}

TEST(SharedMergeTreeRecords, InvalidatedColumns)
{
    auto part = checkFixture<PartRecord>(packed_record);
    EXPECT_FALSE(part.invalidated_columns);
    part.invalidated_columns = "_block_number\n_block_offset\n";
    const auto text = serializeRecord(part);
    EXPECT_TRUE(text.contains("\ninvalidated columns: _block_number\\n_block_offset\\n\n"));
    EXPECT_EQ(parseRecord<PartRecord>(text).invalidated_columns, part.invalidated_columns);
    part.invalidated_columns = "";
    expectInvalidRecord(part);

    /// It would cost a request whenever the part is opened.
    part.invalidated_columns.reset();
    auto wrong = part;
    wrong.own_blobs = 3;
    wrong.own_bytes += 10;
    wrong.blobs.push_back({AttemptID::parse(part.uid).blobKey(incarnation, 16, 2), 10, "other.txt"});
    EXPECT_NO_THROW(serializeRecord(wrong));
    wrong.blobs.back().path = "invalidated_system_columns.txt";
    expectInvalidRecord(wrong);

    /// A full part has it in the manifest.
    auto full = checkFixture<PartRecord>(full_record);
    full.invalidated_columns = "_block_number\n";
    expectInvalidRecord(full);
    auto manifest = checkFixture<Manifest>(manifest_record);
    manifest.files.push_back({"invalidated_system_columns.txt", "_block_number\n"});
    EXPECT_EQ(parseRecord<Manifest>(serializeRecord(manifest)).files.back().data, "_block_number\n");
    full.invalidated_columns.reset();
    EXPECT_NO_THROW(full.checkManifest(manifest));

    /// The block numbers of a patch part always count. A merge can write one with either storage.
    const AttemptID id{epoch, 'm', 0};
    const auto patch = String("patch-") + epoch + "-all_1_2_1_5";
    part.uid = full.uid = manifest.uid = id.toString();
    part.name = full.name = patch;
    for (size_t i = 0; i < part.blobs.size(); ++i)
        part.blobs[i].key = id.blobKey(incarnation, 16, i);
    EXPECT_NO_THROW(serializeRecord(part));
    part.invalidated_columns = "_block_number\n";
    expectInvalidRecord(part);
    manifest.blobs.front().key = id.blobKey(incarnation, 16, 0);
    full.manifest->key = id.blobKey(incarnation, 16, 1);
    EXPECT_THROW(full.checkManifest(manifest), Exception);
    manifest.files.pop_back();
    EXPECT_NO_THROW(full.checkManifest(manifest));
}

TEST(SharedMergeTreeRecords, MetadataHashOfSmallFiles)
{
    /// The function is a part of the format. `getSipHash128AsHexString` writes the bytes in the other order.
    EXPECT_EQ(sipHash128String(String{}), "f711edcba8b6b5e5e983a656dbc1b532");

    const auto packed = serializeRecord(checkFixture<LogEntry>(insert_record));
    auto change = [](String text, std::string_view from, std::string_view to)
    {
        /// Otherwise it could change another line, for example the epoch.
        EXPECT_EQ(text.find(from), text.rfind(from)) << from;
        return text.replace(text.find(from), from.size(), to);
    };
    /// One damaged copy must not stop the log, because the part can be opened without it. But nobody writes such an entry.
    EXPECT_NO_THROW(checkFixture<LogEntry>(insert_record).added.front().checkSmallFiles());
    for (const auto & [from, to] : std::initializer_list<std::pair<std::string_view, std::string_view>>{
             {"\\0cdef\n", "\\0cdeg\n"}, {"\\0cdef\n", "\\0cde\n"}, {"metadata hash: 4", "metadata hash: 5"}})
    {
        const auto damaged = parseRecord<LogEntry>(change(packed, from, to));
        EXPECT_THROW(damaged.added.front().checkSmallFiles(), Exception);
        expectInvalidRecord(damaged);
    }

    const std::string_view manifest(reinterpret_cast<const char *>(manifest_record), sizeof(manifest_record));
    auto entry = checkFixture<LogEntry>(insert_record);
    auto & added = entry.added.front();
    added.part = checkFixture<PartRecord>(full_record);
    added.small_files = manifest;
    entry.id = added.part.uid;
    EXPECT_EQ(sipHash128String(*added.small_files), added.part.metadata_hash);
    EXPECT_EQ(parseRecord<LogEntry>(serializeRecord(entry)).added.front().small_files, manifest);
    const auto full = serializeRecord(entry);
    /// Still a valid manifest of the same size.
    added.small_files = change(String(manifest), "10\na\nb", "11\na\nb");
    EXPECT_NO_THROW(added.part.checkManifest(parseRecord<Manifest>(*added.small_files)));
    expectInvalidRecord(entry);
    /// Not a manifest at all. Reading does not parse it.
    const auto damaged = parseRecord<LogEntry>(change(full, "small files: format version: 1", "small files: format version: x"));
    EXPECT_THROW(parseRecord<Manifest>(*damaged.added.front().small_files), Exception);
    EXPECT_THROW(damaged.added.front().checkSmallFiles(), Exception);
    /// The hash fits, but not the owner.
    added.small_files = change(String(manifest), "-i1", "-i2");
    added.part.metadata_hash = sipHash128String(*added.small_files);
    EXPECT_THROW(added.checkSmallFiles(), Exception);
    expectInvalidRecord(entry);
}

TEST(SharedMergeTreeRecords, EmptyFileInPackedPart)
{
    auto manifest = checkFixture<Manifest>(empty_file_record);
    ASSERT_EQ(manifest.files.size(), 2);
    EXPECT_EQ(manifest.files.front().data, "10\n");
    EXPECT_TRUE(manifest.files.back().data.empty());
    auto part = checkFixture<PartRecord>(packed_record);
    part.manifest = ManifestLocation{part.blobs.back().key, sizeof(empty_file_record)};
    part.blobs.clear();
    part.own_bytes = 80 + sizeof(empty_file_record);
    /// The record alone does not say which archives there are.
    EXPECT_THROW(parseRecord<PartRecord>(serializeRecord(part)).checkManifest(manifest), Exception);
    part.projections.clear();
    EXPECT_NO_THROW(parseRecord<PartRecord>(serializeRecord(part)).checkManifest(manifest));

    /// Its metadata is still in the archive, and not in the manifest.
    const String head(part.metadata_end, 'a');
    part.metadata_hash = sipHash128String(head);
    EXPECT_TRUE(part.isMetadata(head));
    EXPECT_FALSE(part.isMetadata(head + "a"));
    const std::string_view contents(reinterpret_cast<const char *>(empty_file_record), sizeof(empty_file_record));
    part.metadata_hash = sipHash128String(contents.data(), contents.size());
    EXPECT_FALSE(part.isMetadata(contents));
}

TEST(SharedMergeTreeRecords, WidePart)
{
    auto part = checkFixture<PartRecord>(full_record);
    auto manifest = checkFixture<Manifest>(manifest_record);
    auto id = AttemptID::parse(part.uid);
    manifest.blobs.clear();
    constexpr UInt64 columns = 1000;
    for (UInt64 i = 0; i < columns; ++i)
        for (const auto * suffix : {".bin", ".mrk2"})
        {
            auto key = id.blobKey(incarnation, 16, manifest.blobs.size());
            manifest.blobs.push_back({key, 1024, fmt::format("column_{}{}", i, suffix)});
        }
    auto bytes = serializeRecord(manifest);
    part.manifest = ManifestLocation{id.blobKey(incarnation, 16, manifest.blobs.size()), bytes.size()};
    part.own_blobs = manifest.blobs.size() + 1;
    part.own_bytes = bytes.size() + manifest.blobs.size() * 1024;
    auto record = serializeRecord(part);
    EXPECT_LT(record.size(), 1024);
    EXPECT_GT(bytes.size(), 100 * 1024);
    EXPECT_NO_THROW(parseRecord<PartRecord>(record).checkManifest(parseRecord<Manifest>(bytes)));
}

TEST(SharedMergeTreeRecords, LogEntries)
{
    auto create = checkFixture<LogEntry>(create_record);
    EXPECT_EQ(create.metadata, "metadata format version: 1\nprimary key: x\n");
    auto insert = checkFixture<LogEntry>(insert_record);
    ASSERT_EQ(insert.added.size(), 1);
    EXPECT_EQ(insert.added.front().small_files, String("a\nb\0cdef", 8));
    EXPECT_EQ(serializeRecord(insert.added.front().part), serializeRecord(checkFixture<PartRecord>(packed_record)));

    auto detach = checkFixture<LogEntry>(detach_record);
    ASSERT_EQ(detach.detached.size(), 1);
    EXPECT_EQ(serializeRecord(detach.detached.front()), serializeRecord(checkFixture<PartRecord>(clone_record)));
    auto merge = checkFixture<LogEntry>(merge_record);
    ASSERT_EQ(merge.removed.size(), 2);
    EXPECT_EQ(merge.removed[0].own_bytes, 295);

    auto retired = checkFixture<Retired>(retired_record);
    retired.name = "all_3_3_0";
    merge.removed.push_back(retired);
    merge.added.front().part.name = "all_1_3_1";
    auto parsed = parseRecord<LogEntry>(serializeRecord(merge));
    ASSERT_EQ(parsed.removed.back().deps.size(), 1);
    EXPECT_EQ(parsed.removed.back().deps.front().own_bytes, 295);

    create.type = "alter";
    create.mutation = Mutation{"0000000001", "format version: 1\ncommands: x\ty\n"};
    EXPECT_EQ(parseRecord<LogEntry>(serializeRecord(create)).mutation->text, create.mutation->text);
    create.mutation->id = "1";
    expectInvalidRecord(create);
}

TEST(SharedMergeTreeRecords, RejectInvalidChanges)
{
    const auto text = serializeRecord(checkFixture<LogEntry>(insert_record));
    auto reject = [&](std::string_view from, std::string_view to)
    {
        auto malformed = text;
        ASSERT_NE(malformed.find(from), String::npos);
        malformed.replace(malformed.find(from), from.size(), to);
        EXPECT_THROW(parseRecord<LogEntry>(malformed), Exception) << to;
    };
    reject("type: insert", "type: unknown");
    reject("type: insert", "type: empty");
    reject("type: insert", "type: attach");
    reject("add: 2", "add: 3");
    reject("uid: ", "format version: 1\nuid: ");
    reject("epoch: 0", "epoch: 1");
    reject("-i0\nresolved", "-i1\nresolved");
    reject("small files: a", "small files: \\x61");
    reject("\n\nx-a:", "\nx-a:");
    reject("x-extra:", "unknown:");
    reject("x-a:", "unknown:");
    EXPECT_THROW(parseRecord<LogEntry>(text + "remove: a\tbad\t0\t0\n"), Exception);
    EXPECT_THROW(parseRecord<LogEntry>(text + "columns: data\n"), Exception);

    auto label = text;
    label.insert(label.find("add: ") + 5, "a\t");
    label.insert(label.find("name: ") + 6, "a\\t");
    EXPECT_THROW(parseRecord<LogEntry>(label), Exception);

    auto detach = serializeRecord(checkFixture<LogEntry>(detach_record));
    detach.insert(detach.find("own bytes: "), "small files: data\n");
    EXPECT_THROW(parseRecord<LogEntry>(detach), Exception);
    auto merge = checkFixture<LogEntry>(merge_record);
    merge.removed.push_back(merge.removed.front());
    expectInvalidRecord(merge);
}

/// A merge that leaves no rows only removes its sources.
TEST(SharedMergeTreeRecords, MergeWithoutResult)
{
    auto merge = checkFixture<LogEntry>(merge_record);
    merge.added.clear();
    const auto parsed = parseRecord<LogEntry>(serializeRecord(merge));
    EXPECT_TRUE(parsed.added.empty());
    ASSERT_EQ(parsed.removed.size(), 2);

    /// The sources do not have to be neighbours.
    auto changed = merge;
    changed.removed.back().name = "all_5_5_0";
    EXPECT_NO_THROW(serializeRecord(changed));
    changed.removed.back().name = "other_2_2_0";
    expectInvalidRecord(changed);

    changed = merge;
    std::ranges::reverse(changed.removed);
    expectInvalidRecord(changed);

    changed = merge;
    changed.removed.clear();
    expectInvalidRecord(changed);

    changed = merge;
    changed.id = String(epoch) + "-f0";
    expectInvalidRecord(changed);

    /// A mutation keeps its part, even if it has no rows any more.
    changed = merge;
    changed.type = "mutate";
    changed.removed.pop_back();
    expectInvalidRecord(changed);
}

TEST(SharedMergeTreeRecords, CloneKinds)
{
    auto entry = checkFixture<LogEntry>(detach_record);
    auto clone = entry.detached.front();
    entry.detached.front().uid = String(epoch) + "-m0";
    expectInvalidRecord(entry);
    entry.detached.clear();
    entry.void_ranges.clear();
    entry.removed.clear();
    entry.type = "drop";
    expectInvalidRecord(entry);
    entry.type = "replace";
    entry.added.push_back({clone, {}});
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
    entry.added.front().part.uid = String(epoch) + "-m0";
    expectInvalidRecord(entry);
    entry.type = "move in";
    entry.cross = CrossTableMove{entry.id, incarnation};
    expectInvalidRecord(entry);
    entry.added.front().part = clone;
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
    entry.tokens = {"all_1"};
    expectInvalidRecord(entry);
    entry.type = "attach";
    entry.cross.reset();
    entry.id = clone.uid;
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
    entry.tokens.clear();
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));

    /// Only a recovery clones patch parts, and the log does not show that.
    const String patch = "patch-x-all_2_2_0_5";
    entry.added.front().part.name = patch;
    expectInvalidRecord(entry);
    entry.type = "replace";
    expectInvalidRecord(entry);
    entry.type = "move in";
    entry.cross = CrossTableMove{entry.id, incarnation};
    expectInvalidRecord(entry);
    entry = checkFixture<LogEntry>(detach_record);
    entry.removed.front().name = entry.detached.front().name = patch;
    entry.removed.front().uid = String(epoch) + "-u0";
    entry.detached.front().deps.front().uid = entry.removed.front().uid;
    expectInvalidRecord(entry);
}

TEST(SharedMergeTreeRecords, OwnerInventoryAcrossLogEntry)
{
    auto detach = checkFixture<LogEntry>(detach_record);
    auto text = serializeRecord(detach);
    const auto offset = text.find("\t2\t295\n");
    ASSERT_NE(offset, String::npos);
    for (const auto * changed : {"\t1\t295\n", "\t2\t294\n"})
    {
        auto malformed = text;
        malformed.replace(offset, 7, changed);
        EXPECT_THROW(parseRecord<LogEntry>(malformed), Exception);
    }

    auto & source = detach.removed.front();
    source.own_blobs = 1;
    expectInvalidRecord(detach);
    source.own_blobs = 2;
    source.own_bytes = 294;
    expectInvalidRecord(detach);

    auto merge = checkFixture<LogEntry>(merge_record);
    Dependency shared{String(epoch) + "-i9", incarnation, 5, 400};
    for (auto & part : merge.removed)
        part.deps.push_back(shared);
    text = serializeRecord(merge);
    EXPECT_NO_THROW(parseRecord<LogEntry>(text));
    auto & other = merge.removed.back().deps.front();
    other.incarnation = String(32, 'f');
    expectInvalidRecord(merge);
    text.replace(text.find(incarnation), 32, other.incarnation);
    EXPECT_THROW(parseRecord<LogEntry>(text), Exception);
    other = shared;
    ++other.own_bytes;
    expectInvalidRecord(merge);
}

TEST(SharedMergeTreeRecords, NamesInDetachAndReplace)
{
    auto entry = checkFixture<LogEntry>(detach_record);
    auto text = serializeRecord(entry);
    text.replace(text.find("all_1_1_0"), 9, "all_2_2_0");
    EXPECT_THROW(parseRecord<LogEntry>(text), Exception);
    entry.removed.front().name = "all_2_2_0";
    expectInvalidRecord(entry);

    auto first = entry.detached.front();
    auto second = first;
    second.uid = String(epoch) + "-c1";
    second.name = "all_2_2_0";
    entry.detached.push_back(second);
    entry.removed.push_back({String(epoch) + "-m2", first.name, 0, 0, first.deps});
    entry.void_ranges.front().last = 2;
    expectInvalidRecord(entry);
    std::swap(entry.removed[0], entry.removed[1]);
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));

    entry.type = "replace";
    entry.detached.clear();
    entry.removed.clear();
    entry.added = {{first, {}}, {second, {}}};
    text = serializeRecord(entry);
    EXPECT_NO_THROW(parseRecord<LogEntry>(text));
    for (size_t pos = text.find(second.name); pos != String::npos; pos = text.find(second.name, pos + first.name.size()))
        text.replace(pos, second.name.size(), first.name);
    EXPECT_THROW(parseRecord<LogEntry>(text), Exception);
    entry.added.back().part.name = first.name;
    expectInvalidRecord(entry);

    /// Two different detached records may have the same original name.
    entry.type = "drop";
    entry.added.clear();
    entry.void_ranges.clear();
    second.name = first.name;
    entry.removed = {first, second};
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
}

TEST(SharedMergeTreeRecords, LocationOfRemovedParts)
{
    auto entry = checkFixture<LogEntry>(detach_record);
    auto clone = entry.detached.front();
    entry.detached.clear();
    entry.type = "drop";
    entry.removed = {clone};
    EXPECT_FALSE(entry.isDetachedRemoval(clone));
    auto text = serializeRecord(entry);
    EXPECT_NO_THROW(parseRecord<LogEntry>(text));
    text.replace(text.find(clone.name), clone.name.size(), "all_2_2_0");
    EXPECT_THROW(parseRecord<LogEntry>(text), Exception);
    entry.void_ranges.front().first = 2;
    entry.void_ranges.front().last = 2;
    expectInvalidRecord(entry);
    entry.void_ranges.clear();
    EXPECT_TRUE(entry.isDetachedRemoval(clone));
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));

    auto patch = checkFixture<PartRecord>(packed_record);
    patch.name = "patch-x-all_2_2_0_5";
    patch.uid = String(epoch) + "-u0";
    EXPECT_FALSE(entry.isDetachedRemoval(patch));
    entry.removed.push_back(patch);
    expectInvalidRecord(entry);
    entry.removed = {patch};
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));

    entry.type = "attach";
    entry.added.push_back({clone, {}});
    entry.id = entry.added.front().part.uid = String(epoch) + "-c1";
    expectInvalidRecord(entry);
    entry.removed = {checkFixture<PartRecord>(full_record)};
    expectInvalidRecord(entry);
    entry.removed = {clone};
    EXPECT_TRUE(entry.isDetachedRemoval(clone));
    text = serializeRecord(entry);
    EXPECT_NO_THROW(parseRecord<LogEntry>(text));
    text.replace(text.find("-c0"), 3, "-m0");
    EXPECT_THROW(parseRecord<LogEntry>(text), Exception);
}

TEST(SharedMergeTreeRecords, JobInputsAndTarget)
{
    const auto id = String(epoch);
    const auto read = [&](const String & type, const String & target, const VectorWithMemoryTracking<String> & inputs)
    {
        auto data = "format version: 1\ntype: " + type + "\nuid: " + id + "-m0\ntarget: " + target + "\n";
        for (const auto & input : inputs)
            data += "input: " + input + "\n";
        return parseRecord<Job>(data + "created: 1\n");
    };
    auto job = read("merge", "all_1_4_2", {"all_1_1_0", "all_3_4_1"});
    EXPECT_NO_THROW(job.checkNode("all", id + "-f1"));
    EXPECT_THROW(job.checkNode("other", id + "-f1"), Exception);
    EXPECT_THROW(job.checkNode("all", String(incarnation) + "-f1"), Exception);
    EXPECT_THROW(job.checkNode("all", id + "-m1"), Exception);
    EXPECT_NO_THROW(read("merge", "all_1_4_3", {"all_1_4_2"}));
    EXPECT_NO_THROW(read("merge", "all_1_8_1_7", {"all_1_1_0_7", "all_8_8_0"}));
    EXPECT_NO_THROW(read("mutate", "all_1_4_2_9", {"all_1_4_2_7"}));
    EXPECT_THROW(read("merge", "all_1_2_1", {"all_1_1_0", "other_2_2_0"}), Exception);
    EXPECT_THROW(read("merge", "all_1_2_1", {"all_2_2_0", "all_1_1_0"}), Exception);
    EXPECT_THROW(read("merge", "all_1_2_2", {"all_1_2_1", "all_2_2_0"}), Exception);
    EXPECT_THROW(read("merge", "all_0_2_1", {"all_1_1_0", "all_2_2_0"}), Exception);
    EXPECT_THROW(read("merge", "all_1_3_1", {"all_1_1_0", "all_2_2_0"}), Exception);
    EXPECT_THROW(read("merge", "all_1_3_1", {"all_1_1_0", "all_2_3_1"}), Exception);
    EXPECT_THROW(read("merge", "all_1_8_1", {"all_1_1_0_7", "all_8_8_0"}), Exception);
    EXPECT_THROW(read("mutate", "all_1_4_3_7", {"all_1_4_2"}), Exception);
    EXPECT_THROW(read("mutate", "all_1_4_2_7", {"all_1_4_2_7"}), Exception);
    EXPECT_THROW(read("mutate", "all_1_2_0_7", {"all_1_1_0", "all_2_2_0"}), Exception);
    job.inputs.front() = "other_1_1_0";
    expectInvalidRecord(job);
}

TEST(SharedMergeTreeRecords, ClonesBelongToTheCommittingEpoch)
{
    auto entry = checkFixture<LogEntry>(detach_record);
    auto check = [&]
    {
        auto bytes = serializeRecord(entry);
        const String other(32, 'f');
        /// Change the author, leaving the clone and its source alone.
        bytes.replace(bytes.find("epoch: ") + 7, 32, other);
        bytes.replace(bytes.find("id: ") + 4, 32, other);
        EXPECT_THROW(parseRecord<LogEntry>(bytes), Exception);
        auto wrong = entry;
        wrong.epoch = other;
        wrong.id = other + "-f1";
        expectInvalidRecord(wrong);
    };
    check();
    entry.type = "replace";
    entry.added.push_back({entry.detached.front(), {}});
    entry.detached.clear();
    check();
    entry.type = "move in";
    entry.removed.clear();
    entry.void_ranges.clear();
    entry.cross = CrossTableMove{String(epoch) + "-f2", incarnation};
    check();
}

TEST(SharedMergeTreeRecords, ReplaceMergedAndMutatedSource)
{
    auto entry = checkFixture<LogEntry>(detach_record);
    auto clone = entry.detached.front();
    entry.detached.clear();
    entry.type = "replace";
    entry.removed.front().uid = String(epoch) + "-m1";
    entry.removed.front().name = "all_1_2_2_3";
    clone.deps.front().uid = entry.removed.front().uid;
    clone.manifest->key = AttemptID::parse(clone.deps.front().uid).blobKey(incarnation, 16, 1);
    entry.void_ranges.front().last = 2;
    clone.name = "all_4_4_0";
    entry.added.push_back({clone, {}});
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
    auto & target = entry.added.front().part;
    target.name = "all_4_5_0";
    expectInvalidRecord(entry);
    target.name = "all_4_4_0_3";
    expectInvalidRecord(entry);
    target.name = "patch-0123456789abcdef0123456789abcdef-all_4_4_0";
    expectInvalidRecord(entry);
}

TEST(SharedMergeTreeRecords, PatchRequiresOriginalPartitionVersion)
{
    auto entry = checkFixture<LogEntry>(insert_record);
    entry.type = "update";
    entry.id = String(epoch) + "-f0";
    const AttemptID id{epoch, 'u', 0};
    auto & part = entry.added.front().part;
    part.uid = id.toString();
    for (size_t i = 0; i < part.blobs.size(); ++i)
        part.blobs[i].key = id.blobKey(incarnation, 16, i);
    const auto patch = String("patch-") + epoch + "-all";
    for (const auto * suffix : {"_0_0_0_1", "_7_7_0_5"})
    {
        part.name = patch + suffix;
        EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(entry)));
    }
    part.name = patch + "_1_1_0";
    expectInvalidRecord(entry);
    part.name = "all_7_7_0_5";
    expectInvalidRecord(entry);
    part.name = patch + "_7_7_1_5";
    expectInvalidRecord(entry);
    part.name = patch + "_7_8_0_5";
    expectInvalidRecord(entry);
}

TEST(SharedMergeTreeRecords, UpdateAddsManyPatchParts)
{
    const auto source = checkFixture<LogEntry>(insert_record).added.front().part;
    auto patch = [&](UInt64 number, const String & partition = "all")
    {
        const AttemptID id{epoch, 'u', number};
        auto part = source;
        part.uid = id.toString();
        part.name = fmt::format("patch-{}-{}_{}_{}_0_5", epoch, partition, number, number);
        for (size_t i = 0; i < part.blobs.size(); ++i)
            part.blobs[i].key = id.blobKey(incarnation, 16, i);
        return AddedPart{part, {}};
    };
    auto entry = checkFixture<LogEntry>(insert_record);
    entry.type = "update";
    entry.id = String(epoch) + "-f0";

    entry.added.clear();
    expectInvalidRecord(entry);
    /// Two parts of one original partition, and one of another.
    entry.added = {patch(0), patch(1), patch(2, "other")};
    EXPECT_EQ(parseRecord<LogEntry>(serializeRecord(entry)).added.size(), 3);

    auto wrong = entry;
    wrong.added[2].part.name = wrong.added[1].part.name;
    expectInvalidRecord(wrong);
    wrong = entry;
    wrong.added[2] = patch(1, "other");
    expectInvalidRecord(wrong);
    /// There can be several parts, so none of them is the id.
    wrong = entry;
    wrong.id = wrong.added[0].part.uid;
    expectInvalidRecord(wrong);
    /// Another epoch has written this part.
    wrong = entry;
    wrong.added[2].part.uid.replace(0, 32, 32, 'f');
    for (auto & blob : wrong.added[2].part.blobs)
        blob.key.replace(blob.key.find(epoch), 32, 32, 'f');
    expectInvalidRecord(wrong);
    /// A merge writes patch parts, too.
    wrong = entry;
    wrong.added[2].part.uid = String(epoch) + "-m2";
    for (auto & blob : wrong.added[2].part.blobs)
        blob.key.replace(blob.key.find("/u2/"), 4, "/m2/");
    EXPECT_NO_THROW(serializeRecord(wrong.added[2].part));
    expectInvalidRecord(wrong);

    entry.added.clear();
    for (size_t i = 0; i < max_parts_of_update; ++i)
        entry.added.push_back(patch(i));
    EXPECT_EQ(max_parts_of_update, 1000);
    EXPECT_EQ(parseRecord<LogEntry>(serializeRecord(entry)).added.size(), 1000);
    entry.added.push_back(patch(max_parts_of_update));
    expectInvalidRecord(entry);

    /// An insert has only one.
    entry = checkFixture<LogEntry>(insert_record);
    const AttemptID second{epoch, 'i', 5};
    auto part = source;
    part.uid = second.toString();
    part.name = "202601_5_5_0";
    for (size_t i = 0; i < part.blobs.size(); ++i)
        part.blobs[i].key = second.blobKey(incarnation, 16, i);
    EXPECT_NO_THROW(serializeRecord(part));
    entry.added.push_back({part, {}});
    expectInvalidRecord(entry);
}

TEST(SharedMergeTreeRecords, LogBlockRanges)
{
    auto merge = checkFixture<LogEntry>(merge_record);
    auto text = serializeRecord(merge);
    text.replace(text.find("all_2_2_0"), 9, "all_3_3_0");
    EXPECT_THROW(parseRecord<LogEntry>(text), Exception);
    auto insert = checkFixture<LogEntry>(insert_record);
    insert.added.front().part.name = "202601_0_0_1";
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(insert)));
    insert.added.front().part.name = "202601_0_1_1";
    expectInvalidRecord(insert);
    insert.added.front().part.name = "202601_0_0_2";
    expectInvalidRecord(insert);

    auto detach = checkFixture<LogEntry>(detach_record);
    detach.removed.front().uid = String(epoch) + "-m1";
    detach.removed.front().name = "all_2_4_1";
    auto & clone = detach.detached.front();
    clone.deps.front().uid = detach.removed.front().uid;
    clone.manifest->key = AttemptID::parse(clone.deps.front().uid).blobKey(incarnation, 16, 1);
    detach.detached.front().name = detach.removed.front().name;
    detach.void_ranges = {{{1, 4}, "all"}, {{2, 2}, "all"}, {{1, 5}, "other"}};
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(detach)));
    detach.void_ranges.front().last = 3;
    expectInvalidRecord(detach);

    detach.type = "drop";
    detach.detached.clear();
    detach.void_ranges.clear();
    expectInvalidRecord(detach);
    const auto patch = String("patch-") + epoch + "-all";
    detach.removed.front().name = patch + "_2_4_1";
    detach.removed.front().uid = String(epoch) + "-i1";
    expectInvalidRecord(detach);
    detach.removed.front().uid = AttemptID{epoch, 'm', 0}.toString();
    EXPECT_NO_THROW(parseRecord<LogEntry>(serializeRecord(detach)));
    detach.void_ranges.emplace_back(BlockRange{1, 4}, patch);
    expectInvalidRecord(detach);
}

TEST(SharedMergeTreeRecords, MergeWithOneHundredSources)
{
    auto merge = checkFixture<LogEntry>(merge_record);
    merge.removed.clear();
    for (UInt64 i = 0; i < 100; ++i)
    {
        AttemptID id{epoch, 'i', i};
        merge.removed.push_back({id.toString(), fmt::format("0123456789abcdef0123456789abcdef_{}_{}_0", i, i), 1, 1048576, {}});
    }
    auto & part = merge.added.front().part;
    part.name = "0123456789abcdef0123456789abcdef_0_99_1";
    merge.resolved[0] = 100;
    auto text = serializeRecord(merge);
    EXPECT_LT(text.size(), 15 * 1024);
    EXPECT_EQ(parseRecord<LogEntry>(text).removed.size(), 100);
}

}
}
