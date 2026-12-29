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
    if (!isObjectDeletionEnabled())
        return {};

    StoredObjects removed;
    for (; storage; storage = storage->getUnderlying())
    {
        removed.clear();
        storage->removeObjectsIfExist(objects, &removed);
    }
    return removed;
}

}
