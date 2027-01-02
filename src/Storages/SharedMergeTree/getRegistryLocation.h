#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Storages/SharedMergeTree/Records.h>


namespace DB::SharedMergeTree
{

/// The registration of a table in Keeper says where its objects are. Returns one with only this part.
RegistryEntry getRegistryLocation(const IObjectStorage & storage);

}
