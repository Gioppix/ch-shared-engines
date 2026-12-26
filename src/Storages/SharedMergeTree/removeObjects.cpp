#include <Storages/SharedMergeTree/removeObjects.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>


namespace DB::SharedMergeTree
{

StoredObjects removeObjects(ObjectStoragePtr storage, const StoredObjects & objects)
{
    StoredObjects removed;
    for (; storage; storage = storage->getUnderlying())
    {
        removed.clear();
        storage->removeObjectsIfExist(objects, &removed);
    }
    return removed;
}

}
