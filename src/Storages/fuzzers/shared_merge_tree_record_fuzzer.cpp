#include <Storages/SharedMergeTree/LogEntry.h>
#include <Common/Exception.h>

#include <cstdint>


namespace DB::SharedMergeTree
{
namespace
{

void removeDamagedCopies(const auto &) {}

/// An entry with damaged small files can be read, but not written.
void removeDamagedCopies(LogEntry & entry)
{
    for (auto & added : entry.added)
    {
        try
        {
            added.checkSmallFiles();
        }
        catch (const Exception &)
        {
            added.small_files.reset();
        }
    }
}

template <typename T>
void checkRecord(std::string_view text)
{
    T record;
    try
    {
        record = parseRecord<T>(text);
    }
    catch (const Exception &)
    {
        /// Only rejection of the original input is expected.
        return;
    }
    removeDamagedCopies(record);
    auto bytes = serializeRecord(record);
    if (serializeRecord(parseRecord<T>(bytes)) != bytes)
        __builtin_trap();
}

constexpr void (*parsers[])(std::string_view) =
{
    checkRecord<PartRecord>, checkRecord<LogEntry>, checkRecord<Manifest>, checkRecord<Retired>,
    checkRecord<Position>, checkRecord<Epoch>, checkRecord<Replica>, checkRecord<Active>, checkRecord<ClosedEpoch>,
    checkRecord<ClosedEpochs>, checkRecord<RootID>, checkRecord<TableMarker>, checkRecord<TableObject>, checkRecord<RegistryEntry>,
    checkRecord<Format>, checkRecord<Recovery>, checkRecord<Reference>, checkRecord<Token>, checkRecord<BlockNumbers>,
    checkRecord<Cleaning>, checkRecord<Mutations>, checkRecord<Attempt>, checkRecord<Job>,
};

}
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    using namespace DB::SharedMergeTree;
    if (size)
        parsers[data[0] % std::size(parsers)](std::string_view(reinterpret_cast<const char *>(data + 1), size - 1));
    return 0;
}
