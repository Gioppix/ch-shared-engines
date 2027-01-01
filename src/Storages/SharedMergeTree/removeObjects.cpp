#include <Storages/SharedMergeTree/removeObjects.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <atomic>


namespace DB::SharedMergeTree
{

namespace
{

std::atomic_bool is_object_deletion_enabled = true;

}

void setObjectDeletionEnabled(bool enabled)
{
    is_object_deletion_enabled = enabled;
}

bool isObjectDeletionEnabled()
{
    return is_object_deletion_enabled;
}

StoredObjects removeObjects(ObjectStoragePtr storage, const StoredObjects & objects)
{
    StoredObjects removed;
    removeObjects(std::move(storage), objects, removed);
    return removed;
}

void removeObjects(ObjectStoragePtr storage, const StoredObjects & objects, StoredObjects & removed)
{
    removed.clear();
    if (!isObjectDeletionEnabled())
        return;

    while (storage)
    {
        const auto underlying = storage->getUnderlying();
        /// What a cache confirms says nothing about the objects.
        storage->removeObjectsIfExist(objects, underlying ? nullptr : &removed);
        storage = underlying;
    }
}

}
