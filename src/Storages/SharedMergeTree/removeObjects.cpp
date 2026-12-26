#include <Storages/SharedMergeTree/removeObjects.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>


namespace DB::SharedMergeTree
{

void removeObjects(ObjectStoragePtr storage, const StoredObjects & objects)
{
    for (; storage; storage = storage->getUnderlying())
        storage->removeObjectsIfExist(objects);
}

}
