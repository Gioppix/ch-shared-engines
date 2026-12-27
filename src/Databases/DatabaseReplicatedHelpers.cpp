#include <Common/assert_cast.h>
#include <Databases/DatabaseReplicatedHelpers.h>
#include <Databases/DatabaseReplicated.h>

namespace DB
{

String getReplicatedDatabaseShardName(const DatabasePtr & database)
{
    return assert_cast<const DatabaseReplicated *>(database.get())->getShardName();
}

String getReplicatedDatabaseReplicaName(const DatabasePtr & database)
{
    return assert_cast<const DatabaseReplicated *>(database.get())->getReplicaName();
}

String getReplicatedDatabaseZooKeeperName(const DatabasePtr & database)
{
    return assert_cast<const DatabaseReplicated *>(database.get())->getZooKeeperName();
}

String getReplicatedDatabaseZooKeeperPath(const DatabasePtr & database)
{
    return assert_cast<const DatabaseReplicated *>(database.get())->getZooKeeperPath();
}

bool isReplicatedDatabaseReplicaRegistered(const DatabasePtr & database)
{
    return assert_cast<const DatabaseReplicated *>(database.get())->isReplicaRegistered();
}

}
