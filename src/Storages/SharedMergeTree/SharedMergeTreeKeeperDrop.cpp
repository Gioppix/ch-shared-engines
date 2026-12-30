#include <Storages/SharedMergeTree/SharedMergeTreeKeeper.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperRequests.h>
#include <Storages/SharedMergeTree/RecordValidation.h>

#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <algorithm>


namespace DB
{
namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace
{

using namespace SharedMergeTree;
using Coordination::Error;

struct UsedOwner
{
    String owner;
    String referrer;
    auto operator<=>(const UsedOwner &) const = default;
};

bool isDirectory(std::string_view name)
{
    static constexpr std::string_view directories[] =
    {
        "parts", "detached", "retired", "log", "block_numbers", "jobs", "attempts", "deduplication_hashes", "mutations", "closed_epochs",
        "lightweight_updates",
    };
    return std::ranges::contains(directories, name);
}

/// Check a whole listing before acting on its first batch, including any
/// partition about to be traversed. A foreign child needs operator attention.
void checkChild(std::string_view parent, std::string_view name)
{
    if (parent == "block_numbers" || parent == "jobs")
        RecordIO::require(isValidPartitionID(name), "partition id");
    else if (parent.starts_with("jobs/") || parent == "attempts")
        RecordIO::require(AttemptID::parse(name).isFence(), "fence id");
    else if (parent.starts_with("block_numbers/"))
        SharedMergeTreeBlockNumbers(String(parent.substr(parent.find('/') + 1)), 0).fromNodeName(name);
    else if (parent == "parts")
        RecordIO::checkPartName(name);
    else if (parent == "detached")
        RecordIO::require(AttemptID::parse(name).kind == 'c', "detached part uid");
    else if (parent == "retired")
        RecordIO::require(!AttemptID::parse(name).isFence(), "part uid");
    else if (parent == "closed_epochs")
        RecordIO::checkUUID(name);
    else if (parent == "log")
        SharedMergeTreeKeeper::parseLogName(name);
    else if (parent == "mutations")
        RecordIO::checkMutationID(name);
    else if (parent == "lightweight_updates")
        RecordIO::require(name == "lock" || name == "in_progress", "node of the locks of updates");
    else if (parent == "lightweight_updates/in_progress")
        RecordIO::require(name.starts_with("update-"), "lock of an update");
}

/// Only these records can hold references.
bool canHaveReferences(std::string_view directory)
{
    return directory == "parts" || directory == "detached" || directory == "retired" || directory == "log";
}

/// Also returns whose objects the parts in this record use, or only those of one table.
VectorWithMemoryTracking<UsedOwner> checkRecord(std::string_view path, std::string_view data, const std::optional<String> & only_of)
{
    VectorWithMemoryTracking<UsedOwner> result;
    auto add_owners = [&](const RemovedPart & part)
    {
        for (const auto & dep : part.deps)
            if (!only_of || dep.incarnation == *only_of)
                result.push_back({dep.uid, part.uid});
    };

    const auto slash = path.find('/');
    const auto parent = path.substr(0, slash);
    const auto name = path.substr(slash + 1);
    if (parent == "parts" || parent == "detached")
    {
        auto part = parseRecord<PartRecord>(data);
        if (name != (parent == "parts" ? part.name : part.uid))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree part at {}", path);
        add_owners(part);
    }
    else if (parent == "retired")
    {
        auto part = parseRecord<Retired>(data);
        if (part.uid != name)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Wrong SharedMergeTree retired owner at {}", path);
        add_owners(part);
    }
    else
    {
        auto entry = parseRecord<LogEntry>(data);
        for (const auto & part : entry.removed)
            add_owners(part);
        for (const auto & part : entry.detached)
            add_owners(part);
        for (const auto & addition : entry.added)
            add_owners(addition.part);
    }
    return result;
}

void releaseReferences(
    zkutil::ZooKeeper & keeper, const String & root, const String & incarnation, const SetWithMemoryTracking<UsedOwner> & used,
    Coordination::Requests & ops)
{
    /// Several records can name the same part, and the first of them has released its references.
    Strings paths;
    for (const auto & item : used)
        paths.push_back(zkutil::joinZooKeeperPath(root, "refs", item.owner, item.referrer));
    auto reads = keeper.tryGet(paths);
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (reads[i].error == Error::ZNONODE)
            continue;
        if (reads[i].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[i].error, paths[i]);
        try
        {
            const auto reference = parseRecord<Reference>(reads[i].data);
            if (reference.incarnation != incarnation)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "The reference belongs to the table {}", reference.incarnation);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::CORRUPTED_DATA)
                throw;
            /// It stays, and that can only keep objects.
            LOG_ERROR(getLogger("SharedMergeTreeKeeper"), "Leaving the reference {} of the dropped table {}: {}",
                paths[i], incarnation, e.message());
            continue;
        }
        ops.emplace_back(zkutil::makeRemoveRequest(paths[i], reads[i].stat.version));
    }
}

}

void SharedMergeTreeKeeper::finishDrop(zkutil::ZooKeeper & keeper, const std::function<void()> & check_cancelled) const
{
    keeper.sync(tablePath());
    TableState table;
    try
    {
        table = readTable(keeper, true);
    }
    catch (const Coordination::Exception & e)
    {
        if (e.code == Error::ZNONODE)
            return;
        throw;
    }
    removeTree(
        keeper, tablePath(), marker.root, marker.incarnation, "dropping-" + marker.incarnation, table.marker_czxid, table.format_version,
        /// A table that can come back needs the objects of others until then. Whoever cleans those releases these references.
        table.has_recovery ? std::make_optional(marker.incarnation) : std::nullopt, check_cancelled);
}

void SharedMergeTreeKeeper::removeTree(
    zkutil::ZooKeeper & keeper, const String & table_path, const String & root, const String & incarnation, const String & marker_name,
    Int64 marker_czxid, Int32 format_version, const std::optional<String> & only_references_to, const std::function<void()> & check_cancelled)
{
    const auto marker_path = zkutil::joinZooKeeperPath(table_path, marker_name);
    const auto format = table_path + "/format";
    /// `CREATE` and a recovery make these two empty. The last replica of a table removes them, and an attempt never had one.
    const bool is_attempt = marker_name.starts_with("abandoning-");

    /// A second finisher may have freed the path for another table. Verify
    /// ownership in the same multi-read before interpreting names or data.
    auto still_ours = [&](const auto & read)
    {
        if (read.error == Error::ZNONODE)
            return false;
        if (read.error != Error::ZOK)
            throw Coordination::Exception::fromPath(read.error, marker_path);
        return read.stat.czxid == marker_czxid;
    };

    /// Every successful batch makes the remaining tree smaller. Nothing can
    /// add nodes after the last replica replaced the table marker. A failed
    /// marker check means even the list of names no longer belongs to us.
    auto remove = [&](const Strings & paths)
    {
        /// Records can have many references. As in a commit, all of one record go together with it.
        constexpr size_t max_requests = 10 * zkutil::MULTI_BATCH_SIZE;
        for (size_t start = 0; start < paths.size();)
        {
            if (check_cancelled)
                check_cancelled();
            auto end = std::min(start + zkutil::MULTI_BATCH_SIZE, paths.size());
            VectorWithMemoryTracking<String> batch(paths.begin() + start, paths.begin() + end);
            batch.push_back(marker_path);
            auto records = keeper.tryGet(batch.begin(), batch.end());
            if (!still_ours(records[batch.size() - 1]))
                return false;
            Coordination::Requests ops{checkIdentity(marker_path, marker_czxid), zkutil::makeCheckRequest(format, format_version)};
            SetWithMemoryTracking<UsedOwner> used;
            for (size_t i = start; i < end; ++i)
            {
                const auto & record = records[i - start];
                if (record.error == Error::ZNONODE)
                    continue;
                if (record.error != Error::ZOK)
                    throw Coordination::Exception::fromPath(record.error, paths[i]);
                const auto path = std::string_view(paths[i]).substr(table_path.size() + 1);
                if (canHaveReferences(path.substr(0, path.find('/'))) && path.contains('/'))
                {
                    try
                    {
                        const auto owners = checkRecord(path, record.data, only_references_to);
                        used.insert(owners.begin(), owners.end());
                    }
                    catch (Exception & e)
                    {
                        /// A newer server may have written what is unknown here, and can go on.
                        if (e.code() != ErrorCodes::CORRUPTED_DATA)
                        {
                            e.addMessage("while dropping {}", paths[i]);
                            throw;
                        }
                        /// Otherwise the table could never be removed. A reference that stays can only keep objects.
                        constexpr size_t max_logged_bytes = 1024;
                        LOG_ERROR(getLogger("SharedMergeTreeKeeper"), "Removing the damaged record {} of the dropped table {}. It has {} bytes, the first ones are {}: {}",
                            paths[i], incarnation, record.data.size(), quoteString(std::string_view(record.data).substr(0, max_logged_bytes)), e.message());
                    }
                }
                ops.emplace_back(zkutil::makeRemoveRequest(paths[i], record.stat.version));
                if (ops.size() + used.size() >= max_requests)
                    end = i + 1;
            }
            releaseReferences(keeper, root, incarnation, used, ops);

            Coordination::Responses responses;
            auto code = keeper.tryMulti(ops, responses);
            if (code == Error::ZNONODE || code == Error::ZBADVERSION)
            {
                auto failed = zkutil::getFailedOpIndex(code, responses);
                if (failed == 0)
                    return false;
                /// A fence expired or another process made progress. Read the
                /// same range again and omit just the records and references that are gone.
                if (code == Error::ZNONODE && failed >= 2)
                    continue;
            }
            zkutil::KeeperMultiException::check(code, ops, responses);
            start = end;
        }
        return true;
    };

    auto childrenOf = [&](const String & path, Strings & children)
    {
        auto reads = keeper.tryGetChildren(Strings{path, marker_path});
        if (!still_ours(reads[1]))
            return false;
        if (reads[0].error == Error::ZNONODE)
            return true;
        if (reads[0].error != Error::ZOK)
            throw Coordination::Exception::fromPath(reads[0].error, path);
        children = std::move(reads[0].names);
        if (path == table_path)
            return true;
        const auto parent = std::string_view(path).substr(table_path.size() + 1);
        for (auto & child : children)
        {
            try
            {
                checkChild(parent, child);
            }
            catch (Exception & e)
            {
                e.addMessage("while dropping {}/{}", path, child);
                throw;
            }
            child = zkutil::joinZooKeeperPath(path, child);
        }
        return true;
    };

    Strings top;
    if (!childrenOf(table_path, top))
        return;
    for (const auto & name : top)
        if (name != marker_name && name != "format" && name != "metadata" && name != "columns"
            && name != "cleaning" && name != "cleaner" && name != "last_cleaning" && name != "recovery" && name != "replaced"
            && !isDirectory(name) && !(is_attempt && (name == "members" || name == "epochs")))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected node {}/{} under dropping table", table_path, name);

    /// A table has only two levels below its directories, with the extra
    /// level used by partition fences and by the locks of updates. Never recurse into an unknown tree.
    Strings remaining;
    for (const auto & name : top)
    {
        if (name == marker_name || name == "format")
            continue;
        const auto & path = remaining.emplace_back(zkutil::joinZooKeeperPath(table_path, name));
        if (!isDirectory(name))
            continue;
        if (check_cancelled)
            check_cancelled();
        Strings records;
        if (!childrenOf(path, records))
            return;
        if (name == "block_numbers" || name == "jobs" || name == "lightweight_updates")
            for (const auto & parent : records)
            {
                if (check_cancelled)
                    check_cancelled();
                Strings fences;
                if (!childrenOf(parent, fences) || !remove(fences))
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
        checkIdentity(marker_path, marker_czxid),
        zkutil::makeRemoveRequest(format, format_version),
        zkutil::makeRemoveRequest(marker_path, -1),
        zkutil::makeRemoveRequest(table_path, -1)};
    Coordination::Responses responses;
    auto code = keeper.tryMulti(ops, responses);
    if ((code == Error::ZNONODE || code == Error::ZBADVERSION) && zkutil::getFailedOpIndex(code, responses) == 0)
        return;
    zkutil::KeeperMultiException::check(code, ops, responses);
}

}
