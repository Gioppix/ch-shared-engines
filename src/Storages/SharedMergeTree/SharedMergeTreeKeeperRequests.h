#pragma once

#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>
#include <Common/ZooKeeper/IKeeper.h>


namespace DB
{

class ZooKeeperWithFaultInjection;

namespace SharedMergeTree
{

/// What this Keeper node lacks of what every table needs, for a message. Sends no request.
std::optional<String> findMissingFeature(const zkutil::ZooKeeper & keeper);

/// Throws if something is missing.
void checkFeatures(const zkutil::ZooKeeper & keeper);

/// Below some names, nothing can be looked for or created, because their parent would look like a table.
void checkPathComponents(std::string_view path);

void persistent(Coordination::Requests & ops, const String & path, const String & data = {});

/// Creates what is missing above `path`, and checks that nothing there belongs to a table or a database.
void prepareAncestors(zkutil::ZooKeeper & keeper, Coordination::Requests & ops, const String & path);

/// The same for the path of a new table, which can be an empty node already. Everything that takes a path has to use this.
void prepareTablePath(zkutil::ZooKeeper & keeper, Coordination::Requests & ops, const String & path);

void checkCreateResult(Coordination::Error code, const Coordination::Requests & ops, const Coordination::Responses & responses);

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
