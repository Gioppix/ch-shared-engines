#include <Storages/SharedMergeTree/getRegistryLocation.h>

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <base/EnumReflection.h>

#include <boost/algorithm/string/case_conv.hpp>


namespace DB::SharedMergeTree
{

RegistryEntry getRegistryLocation(const IObjectStorage & storage)
{
    RegistryEntry location;
    location.object_storage = boost::algorithm::to_lower_copy(String(magic_enum::enum_name(storage.getType())));
    location.endpoint = storage.getDescription();
    location.bucket = storage.getObjectsNamespace();
    location.prefix = storage.getCommonKeyPrefix();
    return location;
}

}
