#pragma once
#include <Core/Types.h>
#include <memory>

namespace DB
{

class IDatabase;
using DatabasePtr = std::shared_ptr<IDatabase>;

String getReplicatedDatabaseShardName(const DatabasePtr & database);
String getReplicatedDatabaseReplicaName(const DatabasePtr & database);
/// "default" or the name of an auxiliary Keeper cluster.
String getReplicatedDatabaseZooKeeperName(const DatabasePtr & database);
String getReplicatedDatabaseZooKeeperPath(const DatabasePtr & database);
/// See `DatabaseReplicated::isReplicaRegistered`.
bool isReplicatedDatabaseReplicaRegistered(const DatabasePtr & database);

}
