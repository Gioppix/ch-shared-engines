#pragma once

#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>


namespace DB
{

struct StorageInMemoryMetadata;

namespace SharedMergeTree
{

/// The hashes of the TTLs that delete rows or change values, for `ttl hash` and `column ttl hash` in the record of a part. The texts are
/// described in section 20 of the design. A hash is empty if the table has no TTL of this kind.
DataTTLHashes getTTLHashes(const StorageInMemoryMetadata & metadata);

}

}
