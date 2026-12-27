#pragma once

#include <base/types.h>


namespace DB
{

struct StorageInMemoryMetadata;

namespace SharedMergeTree
{

/// The hash of the TTLs that delete rows or change values, for `ttl hash` in the record of a part. The text is described in section 20 of the
/// design. Empty if the table has no such TTL.
String getTTLHash(const StorageInMemoryMetadata & metadata);

}

}
