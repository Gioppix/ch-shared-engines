#include <Storages/SharedMergeTree/RecordIO.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Common/SipHash.h>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
}

namespace DB::SharedMergeTree::RecordIO
{

void checkUUID(std::string_view value)
{
    require(value.size() == 32 && value.find_first_not_of("0123456789abcdef") == std::string_view::npos, "UUID");
}

void checkName(std::string_view value, int error_code)
{
    if (value.empty() || value == "." || value == ".." || value.find_first_of("/\0", 0, 2) != std::string_view::npos)
        throw Exception(error_code, "Invalid SharedMergeTree node name");
}

MergeTreePartInfo parsePartName(std::string_view value)
{
    auto info = MergeTreePartInfo::tryParsePartName(value, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
    require(info && isValidPartitionID(info->getPartitionId()) && info->min_block >= 0
            && info->max_block <= MergeTreePartInfo::MAX_BLOCK_NUMBER && info->level < MergeTreePartInfo::MAX_LEVEL
            && info->mutation <= MergeTreePartInfo::MAX_BLOCK_NUMBER && info->getPartNameV1() == value,
            "part name");
    return std::move(*info);
}

void checkPartName(std::string_view value)
{
    parsePartName(value);
}

void checkMutationID(std::string_view value)
{
    require(value.size() == 10 && value.find_first_not_of("0123456789") == std::string_view::npos, "mutation id");
}

String unescape(std::string_view value)
{
    if (value.find_first_of("\b\f\r\t\n\0\\'", 0, 8) == std::string_view::npos)
        return String(value);

    /// The general TSV reader also accepts e.g. a null marker as an empty string.
    /// Require exactly the encoding that `writeEscapedString` produced.
    for (auto pos = value.find('\\'); pos != std::string_view::npos; pos = value.find('\\', pos + 2))
        require(pos + 1 < value.size() && std::string_view("bfrtn0\\'").contains(value[pos + 1]), "escaped string");
    String result;
    ReadBufferFromString in(value);
    readEscapedString(result, in);
    require(in.eof(), "escaped string");
    WriteBufferFromOwnString out;
    writeEscapedString(result, out);
    require(out.stringView() == value, "escaped string");
    return result;
}

std::string_view Columns::next()
{
    require(value.has_value(), "missing column");
    auto token = *value;
    if (auto tab = token.find('\t'); tab != std::string_view::npos)
    {
        value = token.substr(tab + 1);
        return token.substr(0, tab);
    }
    value.reset();
    return token;
}

namespace
{

std::string_view getChecksumKey(Checksum checksum)
{
    return checksum == Checksum::Required ? "checksum: " : "x-checksum: ";
}

void skipVersion(std::string_view & text)
{
    /// Only a valid number is a version that a newer server can have written. Anything else is damage.
    constexpr std::string_view key = "format version: ";
    const auto end = text.find('\n');
    require(text.starts_with(key) && end != std::string_view::npos, "format version");
    const auto version = number<UInt64>(text.substr(key.size(), end - key.size()));
    if (version != 1)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unknown format version {} of a SharedMergeTree record", version);
    text.remove_prefix(end + 1);
}

}

void addChecksum(String & text, Checksum checksum)
{
    if (checksum == Checksum::None)
        return;
    const auto hash = sipHash128String(text);
    text += getChecksumKey(checksum);
    text += hash;
    text += '\n';
}

void checkChecksum(std::string_view & text, Checksum checksum)
{
    if (checksum == Checksum::None)
        return;
    const auto key = getChecksumKey(checksum);
    const auto content = text.substr(0, text.size() - std::min(text.size(), key.size() + 32 + 1));
    const auto line = text.substr(content.size());
    if (line.starts_with(key) && line.ends_with('\n') && content.ends_with('\n')
        && line.substr(key.size(), 32) == sipHash128String(content.data(), content.size()))
    {
        text = content;
        return;
    }
    /// If the key is anywhere else, something has changed around it.
    if (checksum == Checksum::Optional && !text.contains(key))
        return;
    /// Another version can end in another way.
    skipVersion(text);
    if (!text.contains(key))
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "The record has no checksum: it was cut, or a test version from before the frozen format has written it");
    throw Exception(ErrorCodes::CORRUPTED_DATA, "The checksum of the record does not fit, so it is damaged");
}

Reader::Reader(std::string_view text, Kind kind)
{
    if (kind != Kind::Nested)
        skipVersion(text);

    while (!text.empty())
    {
        auto end = text.find('\n');
        require(end != std::string_view::npos, "line terminator");
        auto line = text.substr(0, end);
        text.remove_prefix(end + 1);
        if (kind == Kind::Payload && line.empty())
        {
            payload = text;
            return;
        }

        auto separator = line.find(": ");
        require(separator != 0 && separator != std::string_view::npos, "key");
        auto key = line.substr(0, separator);
        require(key.find_first_of("\t\r\0", 0, 3) == std::string_view::npos, "key");
        auto & item = lines.emplace_back(key, line.substr(separator + 2), std::string_view{});
        if ((kind == Kind::Log && (key == "add" || key == "detach")) || (kind == Kind::Segment && key == "part"))
        {
            auto stop = text.find("\n\n");
            require(stop != std::string_view::npos, "nested record terminator");
            item.nested = text.substr(0, stop + 1);
            text.remove_prefix(stop + 2);
        }
    }
    require(kind != Kind::Payload, "payload");
}

void Reader::addContext(Exception & e, const Line & line)
{
    /// Do not include an endpoint, a query or the bytes of a file in a diagnostic.
    if (line.key == "next" || line.key == "base" || line.key == "created" || line.key == "applied"
        || line.key == "writes" || line.key == "supported layout" || line.key == "layout version" || line.key == "shards")
        e.addMessage("while reading '{}' with value '{}'", line.key, line.value.substr(0, 64));
    else
        e.addMessage("while reading '{}'", line.key.substr(0, 64));
}

void Reader::applied(Int64 & value)
{
    one("applied", [&](Columns & columns)
    {
        auto token = columns.next();
        value = token == "-1" ? -1 : number<Int64>(token);
    });
}

void Writer::applied(Int64 value)
{
    require(value >= -1, "applied");
    out << "applied: " << value << '\n';
}

namespace
{

void checkExtension(std::string_view key, std::string_view value)
{
    auto alphanumeric = [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'); };
    require(key.starts_with("x-") && key.size() > 2 && alphanumeric(key[2]) && alphanumeric(key.back()), "extension key");
    for (char c : key.substr(2))
        require(alphanumeric(c) || c == ' ' || c == '-', "extension key");

    Columns columns(value);
    while (!columns.done())
        unescape(columns.next());
}

}

void Reader::finish(Extensions & extensions)
{
    for (const auto & line : lines)
    {
        if (line.key.empty())
            continue;
        if (!line.key.starts_with("x-"))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown SharedMergeTree key '{}'", line.key.substr(0, 64));
        checkExtension(line.key, line.value);
        extensions.emplace_back(fmt::format("{}: {}", line.key, line.value));
    }
}

void Writer::finish(const Extensions & extensions)
{
    for (std::string_view line : extensions)
    {
        auto separator = line.find(": ");
        require(separator != std::string_view::npos && line.find('\n') == std::string_view::npos, "extension");
        checkExtension(line.substr(0, separator), line.substr(separator + 2));
        out << line << '\n';
    }
}

}
