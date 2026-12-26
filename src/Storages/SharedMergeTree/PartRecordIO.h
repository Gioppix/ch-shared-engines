#pragma once

#include <Storages/SharedMergeTree/PartRecord.h>
#include <Storages/SharedMergeTree/RecordIO.h>


namespace DB::SharedMergeTree::RecordIO
{

void checkRemovedPart(const RemovedPart & part);
std::string_view ownIncarnation(const PartRecord & part);

inline void dependency(auto & row, auto & dep)
{
    row(dep.uid, dep.incarnation, dep.own_blobs, dep.own_bytes);
}

void readNested(std::string_view text, PartRecord & part, std::optional<String> * small_files);
void writeNested(WriteBuffer & out, const PartRecord & part, const std::optional<String> * small_files);

}
