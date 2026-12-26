#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>


namespace DB::SharedMergeTree
{

/// Deletes the objects and their cache entries. A storage with a cache, which `IDisk::getObjectStorage` returns
/// for a disk with a cache, forgets only the cache entries of a removed object and keeps the object itself.
void removeObjects(ObjectStoragePtr storage, const StoredObjects & objects);

}
