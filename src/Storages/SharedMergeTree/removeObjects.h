#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>


namespace DB::SharedMergeTree
{

/// The server setting `shared_merge_tree_delete_objects`, an emergency brake. While it is off, this server deletes no object of
/// any `SharedMergeTree` table.
void setObjectDeletionEnabled(bool enabled);
bool isObjectDeletionEnabled();

/// Deletes the objects and their cache entries. A storage with a cache, which `IDisk::getObjectStorage` returns for a
/// disk with a cache, forgets only the cache entries, keeps the objects and reports success for all of them.
/// Returns the objects for which the storage behind all caches has confirmed that they do not exist any more. These are none
/// while the deletion is switched off.
StoredObjects removeObjects(ObjectStoragePtr storage, const StoredObjects & objects);
/// The same, but `removed` also has what was confirmed before an exception. S3 throws if it refuses only one of many objects.
void removeObjects(ObjectStoragePtr storage, const StoredObjects & objects, StoredObjects & removed);

}
