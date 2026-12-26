#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Common/ZooKeeper/IKeeper.h>


namespace DB
{

class ZooKeeperWithFaultInjection;

namespace SharedMergeTree
{

/// Whether this is still the same node. After a drop, a path belongs to everybody, and the versions of a new node begin at 0 again.
Coordination::RequestPtr checkIdentity(const String & path, Int64 czxid, Int32 version = -1, Int32 cversion = -1);

/// `tryMulti` throws on `ZOUTOFMEMORY`. Keep the actual session even if
/// an injected fault disconnects the client before the caller sees it.
Coordination::Error tryWrite(
    zkutil::ZooKeeper & keeper, const Coordination::Requests & ops, Coordination::Responses & responses,
    ZooKeeperWithFaultInjection * client = nullptr,
    SharedMergeTreeKeeperBackoff::Write write = SharedMergeTreeKeeperBackoff::Write::Growing);

}

}
