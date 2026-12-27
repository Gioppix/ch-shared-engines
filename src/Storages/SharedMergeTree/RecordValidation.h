#pragma once

#include <Common/Exception.h>
#include <string_view>


namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace DB
{
struct MergeTreePartInfo;
}

namespace DB::SharedMergeTree::RecordIO
{

inline void require(bool valid, std::string_view field)
{
    if (!valid)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid SharedMergeTree field '{}'", field);
}

void checkUUID(std::string_view value);
void checkName(std::string_view value, int error_code = ErrorCodes::CORRUPTED_DATA);
MergeTreePartInfo parsePartName(std::string_view value);
void checkPartName(std::string_view value);
void checkMutationID(std::string_view value);

}
