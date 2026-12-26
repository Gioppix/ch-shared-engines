#pragma once

#include <Storages/SharedMergeTree/Records.h>
#include <Common/Exception.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <base/demangle.h>
#include <charconv>
#include <concepts>
#include <type_traits>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int BAD_ARGUMENTS;
}

namespace DB::SharedMergeTree::RecordIO
{

inline void require(bool valid, std::string_view field)
{
    if (!valid)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid SharedMergeTree field '{}'", field);
}

void checkUUID(std::string_view value);
void checkName(std::string_view value);
String unescape(std::string_view value);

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

/// A fixed number of passes over the lines, independent of the number of repeated values.
/// Views point into the caller's input. Nothing in a returned record refers to the input.
class Reader
{
public:
    enum class Kind { Record, Log, Nested, Manifest };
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

template <typename T>
T read(std::string_view text, auto visit, Reader::Kind kind = Reader::Kind::Record)
{
    T result;
    Reader reader(text, kind);
    visit(reader, result);
    reader.finish(result.extensions);
    return result;
}

/// The writer also validates paths and names supplied by a user. Reject
/// invalid arguments before publishing any bytes to Keeper or object storage.
template <typename T>
String serialize(auto write)
{
    try
    {
        WriteBufferFromOwnString out;
        write(out);
        return std::move(out.str());
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CORRUPTED_DATA)
            throw;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot serialize {}: {}", demangle(typeid(T).name()), e.message());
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
    return RecordIO::serialize<T>([&](WriteBuffer & out) { RecordIO::write(out, record, Codec<T>{}); });
}

}

#define INSTANTIATE_SHARED_MERGE_TREE_RECORD(Type) \
    template Type parseRecord<Type>(std::string_view); \
    template String serializeRecord<Type>(const Type &)
