#include <Storages/SharedMergeTree/RecoveryRecords.h>
#include <IO/Deflate/Checksums.h>
#include <Storages/SharedMergeTree/RecordIO.h>


namespace DB::SharedMergeTree
{

using namespace RecordIO;

namespace
{

constexpr size_t generation_digits = 10;
constexpr size_t position_digits = 20;
constexpr size_t id_size = 32;

/// Numbers in names have leading zeros, so that a listing has them in the right order.
template <typename T>
T fixedNumber(std::string_view text, std::string_view field)
{
    require(std::ranges::all_of(text, isNumericASCII), field);
    const auto first = text.find_first_not_of('0');
    return number<T>(first == std::string_view::npos ? "0" : text.substr(first));
}

String checkGeneration(UInt64 generation)
{
    /// The generation 0 is the one of a table that was never on.
    require(generation != 0 && generation < 10'000'000'000ULL, "generation");
    return fmt::format("{:0{}}", generation, generation_digits);
}

}

StateName StateName::parse(std::string_view text)
{
    constexpr std::string_view first_prefix = "first-";
    constexpr std::string_view base_prefix = "base-";

    StateName result;
    result.is_first = text.starts_with(first_prefix);
    require(result.is_first || text.starts_with(base_prefix), "name of a state");
    text.remove_prefix(result.is_first ? first_prefix.size() : base_prefix.size());

    require(text.size() == generation_digits + 1 + position_digits + 1 + id_size && text[generation_digits] == '-'
            && text[generation_digits + 1 + position_digits] == '-', "name of a state");
    result.generation = fixedNumber<UInt64>(text.substr(0, generation_digits), "generation");
    result.position = fixedNumber<Int64>(text.substr(generation_digits + 1, position_digits), "position");
    result.id = text.substr(generation_digits + 1 + position_digits + 1);
    checkGeneration(result.generation);
    checkUUID(result.id);
    return result;
}

String StateName::toString() const
{
    checkUUID(id);
    require(position >= 0, "position");
    return fmt::format("{}-{}-{:0{}}-{}", is_first ? "first" : "base", checkGeneration(generation), position, position_digits, id);
}

String getDeltaName(UInt64 generation, Int64 from)
{
    require(from >= 0, "position");
    return fmt::format("delta-{}-{:0{}}", checkGeneration(generation), from, position_digits);
}

String getGenerationEndName(UInt64 generation)
{
    return "generation-" + checkGeneration(generation);
}

String getGenerationStartName(UInt64 generation)
{
    return "start-" + checkGeneration(generation);
}

String getRecoveryIndexName(const String & table_path)
{
    return fmt::format("{:08x}", Deflate::crc32(0, table_path.data(), table_path.size()));
}

String getSegmentName(const StateName & state, UInt64 number)
{
    const auto name = state.toString();
    return fmt::format("segment{}-{}", name.substr(name.find('-')), number);
}

String getMarkName(UInt64 number)
{
    require(number != 0, "number");
    return fmt::format("mark-{:0{}}", number, position_digits);
}

std::optional<UInt64> tryParseMarkName(std::string_view name)
{
    constexpr std::string_view prefix = "mark-";
    if (!name.starts_with(prefix) || name.size() != prefix.size() + position_digits)
        return {};
    name.remove_prefix(prefix.size());
    if (!std::ranges::all_of(name, isNumericASCII))
        return {};
    const auto number = fixedNumber<UInt64>(name, "number");
    return number ? std::make_optional(number) : std::nullopt;
}

String getRecoveryAttemptName(const String & incarnation)
{
    checkUUID(incarnation);
    return "attempt-" + incarnation;
}

std::optional<String> tryParseRecoveryAttemptName(std::string_view name)
{
    constexpr std::string_view prefix = "attempt-";
    if (!name.starts_with(prefix) || name.size() != prefix.size() + id_size
        || name.find_first_not_of("0123456789abcdef", prefix.size()) != std::string_view::npos)
        return {};
    return String(name.substr(prefix.size()));
}

RecoveryObjectKind getRecoveryObjectKind(std::string_view name)
{
    if (name == "table")
        return RecoveryObjectKind::Table;
    if (name == incarnation_end_name || name == after_drop_name)
        return RecoveryObjectKind::Decision;
    if (name == "predecessors" || name.starts_with("attempt-"))
        return RecoveryObjectKind::Relative;

    VectorWithMemoryTracking<std::string_view> fields;
    for (size_t begin = 0; begin <= name.size();)
    {
        const auto end = std::min(name.find('-', begin), name.size());
        fields.push_back(name.substr(begin, end - begin));
        begin = end + 1;
    }
    auto is_number = [&](size_t field, size_t digits)
    {
        return fields[field].size() == digits && std::ranges::all_of(fields[field], isNumericASCII);
    };
    auto is_id = [&](size_t field)
    {
        return fields[field].size() == id_size && fields[field].find_first_not_of("0123456789abcdef") == std::string_view::npos;
    };

    const auto type = fields.front();
    if (type == "scratch" && fields.size() == 2 && is_id(1))
        return RecoveryObjectKind::Chain;
    if (fields.size() < 2 || !is_number(1, generation_digits))
        return RecoveryObjectKind::Unknown;
    if (fields.size() == 2)
        return type == "start" || type == "generation" ? RecoveryObjectKind::Decision : RecoveryObjectKind::Unknown;
    if (!is_number(2, position_digits))
        return RecoveryObjectKind::Unknown;
    const bool is_chain = (type == "delta" && fields.size() == 3)
        || ((type == "first" || type == "base") && fields.size() == 4 && is_id(3))
        || (type == "segment" && fields.size() == 5 && is_id(3) && !fields[4].empty() && is_number(4, fields[4].size()));
    return is_chain ? RecoveryObjectKind::Chain : RecoveryObjectKind::Unknown;
}

template <> struct Codec<GenerationEnd>
{
    static constexpr auto checksum = Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("decision", r.decision);
        require(r.decision == "closed" || r.decision == "disabled", "decision");
    }
};

template <> struct Codec<GenerationStart>
{
    static constexpr auto checksum = Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("first", r.first);
        require(StateName::parse(r.first).is_first, "first");
    }
};

template <> struct Codec<RecoveryIndexEntry>
{
    static constexpr auto checksum = Checksum::Optional;
    static constexpr bool has_end_mark = true;

    void operator()(auto & io, auto & r) const { io.field("path", r.table_path); }
};

template <> struct Codec<IncarnationEnd>
{
    static constexpr auto checksum = Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("decision", r.decision);
        io.field("root id", r.root_id);
        io.optional("successor", r.successor);
        require(r.decision == "dropped" || r.decision == "successor", "decision");
        checkUUID(r.root_id);
        require(r.successor.has_value() == (r.decision == "successor"), "successor");
        if (r.successor)
            checkUUID(*r.successor);
    }
};

template <> struct Codec<AfterDrop>
{
    static constexpr auto checksum = Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("decision", r.decision);
        io.field("root id", r.root_id);
        io.optional("successor", r.successor);
        require(r.decision == "deleted" || r.decision == "successor", "decision");
        checkUUID(r.root_id);
        require(r.successor.has_value() == (r.decision == "successor"), "successor");
        if (r.successor)
            checkUUID(*r.successor);
    }
};

template <> struct Codec<RecoveryAttempt>
{
    static constexpr auto checksum = Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("root id", r.root_id);
        checkUUID(r.root_id);
    }
};

template <> struct Codec<Mark>
{
    static constexpr auto checksum = Checksum::Optional;

    void operator()(auto & io, auto & r) const
    {
        io.field("id", r.id);
        checkUUID(r.id);
    }
};

template <> struct Codec<AnnouncedMark>
{
    void operator()(auto & io, auto & r) const
    {
        io.field("number", r.number);
        io.field("id", r.id);
        io.optional("previous id", r.previous_id);
        require(r.number != 0, "number");
        checkUUID(r.id);
        require(r.previous_id.has_value() == (r.number != 1), "previous id");
        if (r.previous_id)
            checkUUID(*r.previous_id);
    }
};

template <> struct Codec<Predecessors>
{
    static constexpr auto checksum = Checksum::Optional;
    static constexpr bool has_end_mark = true;

    void operator()(auto & io, auto & r) const
    {
        io.each("predecessor", r.predecessors, [](auto & row, auto & predecessor)
        {
            row(predecessor.incarnation, predecessor.root_id, predecessor.shards);
            checkUUID(predecessor.incarnation);
            checkUUID(predecessor.root_id);
            require(predecessor.shards >= 1 && predecessor.shards <= 256, "shards");
        });
        require(!r.predecessors.empty(), "predecessor");
        for (size_t i = 0; i < r.predecessors.size(); ++i)
            for (size_t j = 0; j < i; ++j)
                require(r.predecessors[i].incarnation != r.predecessors[j].incarnation, "duplicate predecessor");
    }
};

INSTANTIATE_SHARED_MERGE_TREE_RECORD(GenerationEnd);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(GenerationStart);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(IncarnationEnd);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(AfterDrop);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(RecoveryAttempt);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Mark);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(AnnouncedMark);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(Predecessors);
INSTANTIATE_SHARED_MERGE_TREE_RECORD(RecoveryIndexEntry);

}
