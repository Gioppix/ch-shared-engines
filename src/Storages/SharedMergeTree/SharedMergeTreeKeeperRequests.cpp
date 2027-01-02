#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>

#include <Storages/SharedMergeTree/Records.h>

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>

#include <base/EnumReflection.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace SharedMergeTree
{

using Coordination::Error;
using Coordination::Requests;
using Coordination::Responses;
using zkutil::joinZooKeeperPath;
using zkutil::makeCheckRequest;
using zkutil::makeCreateRequest;

std::optional<String> findMissingFeature(const zkutil::ZooKeeper & keeper)
{
    /// Nobody here sends this request. It is the sign for a Keeper of version 26.10 or newer: an older one does not have the flag, and it is on by
    /// default since then. The replicas wait for the next entry of the log with a watch on a sequential node that does not exist yet. Only since
    /// 26.10, such a watch fires when the node is created. With an older Keeper, they would stay behind without an error.
    if (!keeper.isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_OPTIONS))
        return "SharedMergeTree requires ClickHouse Keeper 26.10 or newer, best the one of the same build as the servers. An older one does not tell "
            "the other replicas about new data. This one does not have the feature flag `list_with_options`. Update Keeper, or turn the flag on, if "
            "it was turned off in the configuration of Keeper";
    for (auto feature : {KeeperFeatureFlag::MULTI_READ, KeeperFeatureFlag::CHECK_NOT_EXISTS,
                         KeeperFeatureFlag::CREATE_IF_NOT_EXISTS, KeeperFeatureFlag::CHECK_STAT})
        if (!keeper.isFeatureEnabled(feature))
            return fmt::format("SharedMergeTree requires Keeper feature {}", magic_enum::enum_name(feature));
    return {};
}

void checkFeatures(const zkutil::ZooKeeper & keeper)
{
    if (const auto missing = findMissingFeature(keeper))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "{}", *missing);
}

void checkPathComponents(std::string_view path)
{
    checkKeeperPath(path);
    while (!path.empty())
    {
        path.remove_prefix(1);
        const auto component = path.substr(0, path.find('/'));
        if (component == "format" || component == "replicas" || component == "dropped"
            || component.starts_with("table-") || component.starts_with("dropping-")
            || component.starts_with("recovering-") || component.starts_with("abandoning-"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Reserved SharedMergeTree path component '{}'", component);
        path.remove_prefix(component.size());
    }
}

void persistent(Requests & ops, const String & path, const String & data)
{
    ops.emplace_back(makeCreateRequest(path, data, zkutil::CreateMode::Persistent));
}

void prepareAncestors(zkutil::ZooKeeper & keeper, Requests & ops, const String & path)
{
    Strings parents;
    for (auto pos = path.find('/', 1); pos != String::npos; pos = path.find('/', pos + 1))
        parents.emplace_back(path.substr(0, pos));
    if (parents.empty())
        return;

    /// A replicated database keeps its name in the root node even after it
    /// removes the last replica. Checking only the children can miss a drop.
    auto reads = keeper.tryGet(parents);
    for (size_t i = 0; i < parents.size(); ++i)
    {
        const auto & parent = parents[i];
        const auto & read = reads[i];
        if (read.error == Error::ZNONODE)
        {
            /// A concurrent creator must make us re-read its data and markers.
            persistent(ops, parent);
            continue;
        }
        if (read.error != Error::ZOK)
            throw Coordination::Exception::fromPath(read.error, parent);
        if (!read.data.empty() || read.stat.ephemeralOwner)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "SharedMergeTree ancestor {} has data or is ephemeral", parent);
        ops.emplace_back(checkIdentity(parent, read.stat.czxid, read.stat.version));
        for (const auto * reserved : {"format", "replicas", "dropped", "max_log_ptr"})
            ops.emplace_back(makeCheckRequest(joinZooKeeperPath(parent, reserved), -1, true));
    }
}

void prepareTablePath(zkutil::ZooKeeper & keeper, Requests & ops, const String & path)
{
    prepareAncestors(keeper, ops, path);
    Coordination::Stat stat;
    if (keeper.exists(path, &stat))
    {
        if (stat.ephemeralOwner || stat.dataLength != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an empty persistent node at {}", path);
        if (stat.numChildren)
            throw Coordination::Exception::fromPath(Error::ZNODEEXISTS, path);
        ops.emplace_back(makeCheckRequest(path, -1, false, Coordination::Stat{
            .czxid = stat.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = stat.version, .cversion = stat.cversion,
            .aversion = -1, .ephemeralOwner = 0, .dataLength = 0, .numChildren = 0, .pzxid = -1}));
    }
    else
        persistent(ops, path);
}

void checkCreateResult(Error code, const Requests & ops, const Responses & responses)
{
    if (code == Error::ZNODEEXISTS)
    {
        const auto & op = ops.at(zkutil::getFailedOpIndex(code, responses));
        if (const auto * check = dynamic_cast<const Coordination::CheckRequest *>(op.get()); check && check->not_exists)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Reserved table or database marker {} exists", check->path);
    }
    zkutil::KeeperMultiException::check(code, ops, responses);
}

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
