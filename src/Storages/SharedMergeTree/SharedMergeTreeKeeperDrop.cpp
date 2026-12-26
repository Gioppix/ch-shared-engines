#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/ZooKeeper.h>

#include <algorithm>


namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

using namespace SharedMergeTree;
using Coordination::Error;

void checkDependencies(const RemovedPart & part)
{
    /// A later layout can share blobs. Releasing a reference must be atomic
    /// with removal of this record. Leave both intact until that is supported.
    if (!part.deps.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot drop a SharedMergeTree record with references for {}", part.uid);
}

bool isDirectory(std::string_view name)
{
    static constexpr std::string_view directories[] =
    {
        "parts", "detached", "retired", "log", "block_numbers", "jobs", "attempts", "deduplication_hashes", "mutations", "closed_epochs",
    };
    return std::ranges::contains(directories, name);
}

void checkNode(std::string_view path, std::string_view data)
{
    auto slash = path.find('/');
    const auto parent = path.substr(0, slash);
    if (slash == std::string_view::npos)
    {
        if (parent == "cleaning")
            parseRecord<Cleaning>(data);
        else if (parent == "recovery")
            parseRecord<Recovery>(data);
        else if (parent == "closed_epochs")
            parseRecord<ClosedEpochs>(data);
        else if (parent == "mutations")
            parseRecord<Mutations>(data);
        else if (parent != "columns" && parent != "metadata" && (!data.empty() || !isDirectory(parent)))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected SharedMergeTree node or content at {}", path);
        return;
    }

    auto name = path.substr(slash + 1);
    if (parent == "parts" || parent == "detached")
    {
        auto part = parseRecord<PartRecord>(data);
        if (name != (parent == "parts" ? part.name : part.uid))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree part at {}", path);
        checkDependencies(part);
    }
    else if (parent == "retired")
    {
        auto part = parseRecord<Retired>(data);
        if (part.uid != name)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree retired owner at {}", path);
        checkDependencies(part);
    }
    else if (parent == "log")
    {
        SharedMergeTreeKeeper::parseLogName(name);
        auto entry = parseRecord<LogEntry>(data);
        for (const auto & part : entry.removed)
            checkDependencies(part);
        for (const auto & part : entry.detached)
            checkDependencies(part);
        for (const auto & addition : entry.added)
            checkDependencies(addition.part);
    }
    else if (parent == "block_numbers")
    {
        if (auto split = name.find('/'); split == std::string_view::npos)
            parseRecord<BlockNumbers>(data);
        else
            SharedMergeTreeBlockNumbers(String(name.substr(0, split)), 0).parse(name.substr(split + 1), data);
    }
    else if (parent == "jobs")
    {
        if (name.contains('/'))
            parseRecord<Job>(data);
        else if (!data.empty())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected job partition data at {}", path);
    }
    else if (parent == "attempts")
        parseRecord<Attempt>(data);
    else if (parent == "deduplication_hashes")
        parseRecord<Token>(data);
    else if (parent == "closed_epochs")
        parseRecord<ClosedEpoch>(data);
    else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot remove unsupported SharedMergeTree record at {}", path);
}

}

void SharedMergeTreeKeeper::finishDrop(zkutil::ZooKeeper & keeper, const std::function<void()> & check_cancelled) const
{
    const auto dropping_name = "dropping-" + marker.incarnation;
    const auto dropping = tablePath() + "/" + dropping_name;
    const auto format = tablePath() + "/format";
    keeper.sync(tablePath());
    if (!keeper.exists(dropping))
        return;
    auto table = readTable(keeper, true);

    /// Every successful batch makes the remaining tree smaller. Nothing can
    /// add nodes after the last replica replaced the table marker. A failed
    /// marker check means even the list of names no longer belongs to us.
    auto remove = [&](const Strings & paths)
    {
        for (size_t start = 0; start < paths.size();)
        {
            if (check_cancelled)
                check_cancelled();
            const auto end = std::min(start + zkutil::MULTI_BATCH_SIZE, paths.size());
            auto records = keeper.tryGet(paths.begin() + start, paths.begin() + end);
            Coordination::Requests ops{table.checkMarker(dropping), zkutil::makeCheckRequest(format, table.format_version)};
            for (size_t i = start; i < end; ++i)
            {
                const auto & record = records[i - start];
                if (record.error == Error::ZNONODE)
                    continue;
                if (record.error != Error::ZOK)
                    throw Coordination::Exception::fromPath(record.error, paths[i]);
                checkNode(std::string_view(paths[i]).substr(tablePath().size() + 1), record.data);
                ops.emplace_back(zkutil::makeRemoveRequest(paths[i], record.stat.version));
            }

            Coordination::Responses responses;
            auto code = keeper.tryMulti(ops, responses);
            if (code == Error::ZNONODE || code == Error::ZBADVERSION)
            {
                auto failed = zkutil::getFailedOpIndex(code, responses);
                if (failed == 0)
                    return false;
                /// A fence expired or another process made progress. Read the
                /// same range again and omit just the records that are gone.
                if (code == Error::ZNONODE && failed >= 2)
                    continue;
            }
            zkutil::KeeperMultiException::check(code, ops, responses);
            start = end;
        }
        return true;
    };

    auto childrenOf = [&](const String & path)
    {
        Strings children;
        if (keeper.tryGetChildren(path, children) == Error::ZNONODE)
            return Strings{};
        for (auto & child : children)
            child = zkutil::joinZooKeeperPath(path, child);
        return children;
    };

    Strings top;
    if (keeper.tryGetChildren(tablePath(), top) == Error::ZNONODE)
        return;
    if (!std::ranges::contains(top, dropping_name))
        return;
    for (const auto & name : top)
        if (name != dropping_name && name != "format" && name != "metadata" && name != "columns"
            && name != "cleaning" && name != "recovery" && !isDirectory(name))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected node {} under dropping table {}", name, tablePath());

    /// A table has only two levels below its directories, with the extra
    /// level used by partition fences. Never recurse into an unknown tree.
    Strings remaining;
    for (const auto & name : top)
    {
        if (name == dropping_name || name == "format")
            continue;
        const auto & path = remaining.emplace_back(zkutil::joinZooKeeperPath(tablePath(), name));
        if (!isDirectory(name))
            continue;
        if (check_cancelled)
            check_cancelled();
        auto records = childrenOf(path);
        if (name == "block_numbers" || name == "jobs")
            for (const auto & partition : records)
            {
                if (check_cancelled)
                    check_cancelled();
                if (!remove(childrenOf(partition)))
                    return;
            }
        if (!remove(records))
            return;
    }

    if (!remove(remaining))
        return;
    if (check_cancelled)
        check_cancelled();
    Coordination::Requests ops{
        table.checkMarker(dropping),
        zkutil::makeRemoveRequest(format, table.format_version),
        zkutil::makeRemoveRequest(dropping, -1),
        zkutil::makeRemoveRequest(tablePath(), -1)};
    Coordination::Responses responses;
    auto code = keeper.tryMulti(ops, responses);
    if ((code == Error::ZNONODE || code == Error::ZBADVERSION) && zkutil::getFailedOpIndex(code, responses) == 0)
        return;
    zkutil::KeeperMultiException::check(code, ops, responses);
}

}
