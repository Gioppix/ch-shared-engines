#include <Storages/SharedMergeTree/SharedMergeTreeMutations.h>

#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Common/Exception.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

std::shared_ptr<ReplicatedMergeTreeMutationEntry> SharedMergeTreeMutations::parse(const SharedMergeTree::Mutation & mutation)
{
    return std::make_shared<ReplicatedMergeTreeMutationEntry>(ReplicatedMergeTreeMutationEntry::parse(mutation.text, mutation.id));
}

static bool hasDropOrRename(const ReplicatedMergeTreeMutationEntry & entry)
{
    return std::ranges::any_of(entry.commands, &MutationCommand::isDropOrRename);
}

void SharedMergeTreeMutations::add(EntryPtr entry)
{
    const auto & id = entry->znode_name;
    if (!by_id.empty() && by_id.rbegin()->first >= id)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The mutation {} comes after the mutation {}", id, by_id.rbegin()->first);
    for (const auto & [partition, version] : entry->block_numbers)
        if (auto it = by_partition.find(partition); it != by_partition.end() && it->second.rbegin()->first >= version)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The mutation {} has the block number {} in the partition {}, but an earlier one has {}",
                id, version, partition, it->second.rbegin()->first);

    for (const auto & [partition, version] : entry->block_numbers)
        by_partition[partition].emplace(version, entry);
    if (entry->isAlterMutation())
    {
        ++alter_mutations;
        altered = std::max(altered, entry->alter_version);
    }
    else
        clear_mutations += hasDropOrRename(*entry);
    by_id.emplace(id, std::move(entry));
}

void SharedMergeTreeMutations::forget(const String & id)
{
    auto it = by_id.find(id);
    if (it == by_id.end())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "The mutation {} is not known, so it cannot be forgotten", id);

    for (const auto & [partition, version] : it->second->block_numbers)
    {
        auto in_partition = by_partition.find(partition);
        in_partition->second.erase(version);
        if (in_partition->second.empty())
            by_partition.erase(in_partition);
    }
    if (it->second->isAlterMutation())
    {
        --alter_mutations;
        forgotten_alter = std::max(forgotten_alter, it->second->alter_version);
    }
    else
        clear_mutations -= hasDropOrRename(*it->second);
    by_id.erase(it);
}

std::optional<MutationCommands> SharedMergeTreeMutations::getCommandsOfAlters(Int32 after, Int32 until) const
{
    if (after < forgotten_alter)
        return {};
    MutationCommands result;
    for (const auto & [_, entry] : by_id)
        if (entry->isAlterMutation() && entry->alter_version > after && entry->alter_version <= until)
            result.insert(result.end(), entry->commands.begin(), entry->commands.end());
    return result;
}

Int64 SharedMergeTreeMutations::getCurrentMutationVersion(const String & partition, Int64 data_version) const
{
    auto in_partition = by_partition.find(partition);
    if (in_partition == by_partition.end())
        return 0;
    auto it = in_partition->second.upper_bound(data_version);
    return it == in_partition->second.begin() ? 0 : std::prev(it)->first;
}

Int64 SharedMergeTreeMutations::getNextMutationVersion(const String & partition, Int64 data_version) const
{
    auto in_partition = by_partition.find(partition);
    if (in_partition == by_partition.end())
        return 0;
    auto it = in_partition->second.upper_bound(data_version);
    return it == in_partition->second.end() ? 0 : it->first;
}

std::optional<Int64> SharedMergeTreeMutations::chooseVersion(const MergeTreePartInfo & part, const Limits & limits) const
{
    auto in_partition = by_partition.find(part.getPartitionId());
    if (in_partition == by_partition.end())
        return {};

    std::optional<Int64> chosen;
    size_t count = 0;
    for (auto it = in_partition->second.upper_bound(part.getDataVersion()); it != in_partition->second.end(); ++it)
    {
        const auto & [version, entry] = *it;
        if (!limits.before.by_id.contains(entry->znode_name) || (limits.first_open_update && *limits.first_open_update < version))
            break;

        /// The job drops columns and indexes after all other commands, and those read the part as it was. So it would lose an `UPDATE` of a
        /// column that was cleared before.
        const bool is_alone = entry->isAlterMutation() || entry->commands.containBarrierCommand() || hasDropOrRename(*entry);
        if (chosen)
        {
            if (is_alone)
                break;
            const auto patch = limits.patches.upper_bound(*chosen);
            if (patch != limits.patches.end() && *patch < version)
                break;
        }

        chosen = version;
        ++count;
        if (is_alone || (limits.max_mutations && count == limits.max_mutations))
            break;
    }
    return chosen;
}

SharedMergeTreeMutations::EntryPtr SharedMergeTreeMutations::findPassedOverAlter(
    const MergeTreePartInfo & part, Int32 part_metadata_version, Int64 version, Int32 metadata_version) const
{
    if (auto in_partition = by_partition.find(part.getPartitionId()); in_partition != by_partition.end())
        for (auto it = in_partition->second.upper_bound(version); it != in_partition->second.end(); ++it)
            if (const auto alter_version = it->second->alter_version; alter_version > part_metadata_version && alter_version <= metadata_version)
                return it->second;
    return nullptr;
}

SharedMergeTreeMutations::EntryPtr SharedMergeTreeMutations::findMissedAlter(const MergeTreePartInfo & part, Int32 part_metadata_version) const
{
    /// Usually all that this function does.
    if (!alter_mutations || part_metadata_version >= altered)
        return nullptr;
    if (auto in_partition = by_partition.find(part.getPartitionId()); in_partition != by_partition.end())
        for (auto it = in_partition->second.begin(); it != in_partition->second.end() && it->first <= part.getDataVersion(); ++it)
            if (it->second->alter_version > part_metadata_version)
                return it->second;
    return nullptr;
}

VectorWithMemoryTracking<SharedMergeTreeMutations::EntryPtr> SharedMergeTreeMutations::getEntriesFor(const MergeTreePartInfo & part, Int64 version) const
{
    VectorWithMemoryTracking<EntryPtr> result;
    if (auto in_partition = by_partition.find(part.getPartitionId()); in_partition != by_partition.end())
        for (auto it = in_partition->second.upper_bound(part.getDataVersion()); it != in_partition->second.end() && it->first <= version; ++it)
            result.push_back(it->second);
    if (result.empty() || result.back()->block_numbers.at(part.getPartitionId()) != version)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no mutation with the version {} for the part {}", version, part.getPartNameForLogs());
    return result;
}

}
