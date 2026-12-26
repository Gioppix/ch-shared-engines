#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace SharedMergeTree
{

using Coordination::Error;

Coordination::RequestPtr checkIdentity(const String & path, Int64 czxid, Int32 version, Int32 cversion)
{
    if (czxid == -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing creation zxid for {}", path);
    return zkutil::makeCheckRequest(path, -1, false, Coordination::Stat{
        .czxid = czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = version, .cversion = cversion,
        .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1});
}

Error tryWrite(
    zkutil::ZooKeeper & keeper, const Coordination::Requests & ops, Coordination::Responses & responses,
    ZooKeeperWithFaultInjection * client, SharedMergeTreeKeeperBackoff::Write write)
{
    try
    {
        return client ? client->tryMulti(ops, responses) : keeper.tryMulti(ops, responses);
    }
    catch (const Coordination::Exception & e)
    {
        if (e.code == Error::ZOUTOFMEMORY)
        {
            LockMemoryExceptionInThread lock(VariableContext::Global);
            SharedMergeTreeKeeperBackoff::get(keeper)->reportIfRefused(write, e.code);
        }
        throw;
    }
}

}

}
