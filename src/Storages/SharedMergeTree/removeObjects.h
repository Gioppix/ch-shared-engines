#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>


namespace DB::SharedMergeTree
{

/// Deletes the objects and their cache entries. A storage with a cache, which `IDisk::getObjectStorage` returns for a
/// disk with a cache, forgets only the cache entries, keeps the objects and reports success for all of them.
/// Returns the objects for which the storage behind all caches has confirmed that they do not exist any more.
StoredObjects removeObjects(ObjectStoragePtr storage, const StoredObjects & objects);

}
