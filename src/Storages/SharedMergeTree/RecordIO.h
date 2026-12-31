#pragma once

#include <Storages/SharedMergeTree/Records.h>
#include <Storages/SharedMergeTree/RecordValidation.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <base/demangle.h>
#include <charconv>
#include <concepts>
#include <type_traits>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::SharedMergeTree::RecordIO
{

String unescape(std::string_view value);

template <typename T>
void checkUnique(const VectorWithMemoryTracking<T> & values, std::string_view field)
{
    if (values.size() < 2)
        return;

    using Key = std::conditional_t<std::same_as<T, String>, std::string_view, T>;
    UnorderedSetWithMemoryTracking<Key> seen;
    for (const auto & value : values)
        require(seen.emplace(value).second, field);
}

template <typename T>
T number(std::string_view text)
{
    require(!text.empty() && text.front() >= '0' && text.front() <= '9' && (text.size() == 1 || text.front() != '0'), "integer");
    T result;
    auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), result);
    require(error == std::errc{} && end == text.data() + text.size(), "integer");
    return result;
}

/// Split before decoding. In particular a backslash must never hide a raw tab or a line boundary.
class Columns
{
public:
    explicit Columns(std::string_view value_) : value(value_) {}

    void operator()(String & result) { result = unescape(next()); }

    template <std::integral T> void operator()(T & result) { result = number<T>(next()); }

    template <typename T, typename... Rest>
    void operator()(T & first, Rest &... rest) requires (sizeof...(rest) > 0)
    {
        (*this)(first);
        (*this)(rest...);
    }

    bool done() const { return !value; }
    std::string_view next();

private:
    std::optional<std::string_view> value;
};

class Row
{
public:
    explicit Row(WriteBuffer & out_) : out(out_) {}

    template <typename... Args>
    void operator()(const Args &... args)
    {
        (write(args), ...);
    }

private:
    WriteBuffer & out;
    bool first = true;

    void write(const auto & value)
    {
        if (!first)
            out << '\t';
        first = false;
        if constexpr (std::is_signed_v<std::remove_cvref_t<decltype(value)>>)
            require(value >= 0, "integer");
        out << escape << value;
    }
};

/// The last column of a row.
template <typename T>
void optionalColumn(Columns & columns, std::optional<T> & value)
{
    if (!columns.done())
        columns(value.emplace());
}

template <typename T>
void optionalColumn(Row & row, const std::optional<T> & value)
{
    if (value)
        row(*value);
}

/// A fixed number of passes over the lines, independent of the number of repeated values.
/// Views point into the caller's input. Nothing in a returned record refers to the input.
class Reader
{
public:
    static int userInputError() { return ErrorCodes::CORRUPTED_DATA; }

    /// With `Payload`, an empty line ends the lines, and raw bytes follow.
    enum class Kind { Record, Log, Segment, Nested, Payload };
    explicit Reader(std::string_view text, Kind kind = Kind::Record);

    void field(std::string_view key, auto &... values)
    {
        one(key, [&](Columns & columns) { columns(values...); });
    }

    template <typename T>
    void optional(std::string_view key, std::optional<T> & value)
    {
        one(key, [&](Columns & columns) { columns(value.emplace()); }, false);
    }

    template <typename T>
    void list(std::string_view key, VectorWithMemoryTracking<T> & values)
    {
        each(key, values, [](auto & columns, auto & item) { columns(item); });
    }

    template <typename T>
    void each(std::string_view key, VectorWithMemoryTracking<T> & values, auto process)
    {
        for (auto & line : lines)
            if (line.key == key)
            {
                consume(line, [&](Columns & columns) { process(columns, values.emplace_back()); });
            }
    }

    void one(std::string_view key, auto process, bool required = true)
    {
        bool seen = false;
        for (auto & line : lines)
            if (line.key == key)
            {
                require(!seen, key);
                consume(line, process);
                seen = true;
            }
        require(seen || !required, key);
    }

    template <typename T>
    void optionalRow(std::string_view key, std::optional<T> & value, auto process)
    {
        one(key, [&](Columns & row) { process(row, value.emplace()); }, false);
    }

    void applied(Int64 & value);
    void finish(Extensions & extensions);

    struct Line
    {
        std::string_view key;
        std::string_view value;
        std::string_view nested;
    };

    VectorWithMemoryTracking<Line> lines;
    std::string_view payload;

private:
    static void addContext(Exception & e, const Line & line);

    static void consume(Line & line, auto process)
    {
        try
        {
            Columns columns(line.value);
            process(columns);
            require(columns.done(), line.key);
        }
        catch (Exception & e)
        {
            addContext(e, line);
            throw;
        }
        line.key = {};
    }
};

class Writer
{
public:
    static int userInputError() { return ErrorCodes::BAD_ARGUMENTS; }

    explicit Writer(WriteBuffer & out_) : out(out_) {}

    void field(std::string_view key, const auto &... values)
    {
        one(key, [&](Row & row) { row(values...); });
    }

    template <typename T>
    void optional(std::string_view key, const std::optional<T> & value)
    {
        if (value)
            field(key, *value);
    }

    template <typename T>
    void list(std::string_view key, const VectorWithMemoryTracking<T> & values)
    {
        for (const auto & value : values)
            field(key, value);
    }

    void each(std::string_view key, const auto & values, auto process)
    {
        for (const auto & value : values)
            one(key, [&](Row & row) { process(row, value); });
    }

    void one(std::string_view key, auto process)
    {
        out << key << ": ";
        Row row(out);
        process(row);
        out << '\n';
    }

    template <typename T>
    void optionalRow(std::string_view key, const std::optional<T> & value, auto process)
    {
        if (value)
            one(key, [&](Row & row) { process(row, *value); });
    }

    void applied(Int64 value);
    void finish(const Extensions & extensions);

    WriteBuffer & out;
};

/// For objects whose last lines are repeated ones: without a last line of its own, a cut object would be a valid shorter one.
/// It has no colon, so no other line looks like it. The codec asks for it with `has_end_mark`.
constexpr std::string_view end_mark = "end\n";

template <typename Visitor>
concept HasEndMark = requires { std::remove_cvref_t<Visitor>::has_end_mark; };

/// For the objects of the recovery. After a loss of Keeper they are the only copy, and nothing else shows that a byte of them has changed.
/// The last line, before the end mark, is a hash of everything before it. The codec asks for it with `checksum`.
enum class Checksum : uint8_t
{
    None,
    /// `x-checksum`: tables without recovery and older versions have such objects without it. Older versions ignore the key.
    Optional,
    /// `checksum`
    Required,
};

template <typename Visitor>
consteval Checksum getChecksum()
{
    if constexpr (requires { std::remove_cvref_t<Visitor>::checksum; })
        return std::remove_cvref_t<Visitor>::checksum;
    else
        return Checksum::None;
}

void addChecksum(String & text, Checksum checksum);
/// Compares and removes the line, before anything else is read.
void checkChecksum(std::string_view & text, Checksum checksum);

template <typename T>
T read(std::string_view text, auto visit, Reader::Kind kind = Reader::Kind::Record)
{
    bool is_complete = true;
    if constexpr (HasEndMark<decltype(visit)>)
    {
        is_complete = text.ends_with("\nend\n");
        if (is_complete)
            text.remove_suffix(end_mark.size());
    }
    checkChecksum(text, getChecksum<decltype(visit)>());

    T result;
    /// It checks the version first, because another version can end in another way.
    Reader reader(text, kind);
    require(is_complete, "end");
    visit(reader, result);
    reader.finish(result.extensions);
    return result;
}

/// Invalid user-supplied names and paths have their own error code.
/// A writer producing an unreadable record has violated an invariant.
template <typename T>
String serialize(auto write, Checksum checksum = Checksum::None, bool with_end_mark = false)
{
    try
    {
        WriteBufferFromOwnString out;
        write(out);
        auto text = std::move(out.str());
        addChecksum(text, checksum);
        if (with_end_mark)
            text += end_mark;
        return text;
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CORRUPTED_DATA && e.code() != ErrorCodes::UNKNOWN_FORMAT_VERSION)
            throw;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot serialize {}: {}", demangle(typeid(T).name()), e.message());
    }
}

inline void write(WriteBuffer & out, const auto & record, auto visit)
{
    out << "format version: 1\n";
    Writer writer(out);
    visit(writer, record);
    writer.finish(record.extensions);
}

}

namespace DB::SharedMergeTree
{

template <typename T> struct Codec;

/// Each record describes its fields once. Keep template instantiations in the .cpp files.
template <typename T> T parseRecord(std::string_view text)
{
    return RecordIO::read<T>(text, Codec<T>{});
}

template <typename T> String serializeRecord(const T & record)
{
    return RecordIO::serialize<T>(
        [&](WriteBuffer & out) { RecordIO::write(out, record, Codec<T>{}); }, RecordIO::getChecksum<Codec<T>>(), RecordIO::HasEndMark<Codec<T>>);
}

}

#define INSTANTIATE_SHARED_MERGE_TREE_RECORD(Type) \
    template Type parseRecord<Type>(std::string_view); \
    template String serializeRecord<Type>(const Type &)
