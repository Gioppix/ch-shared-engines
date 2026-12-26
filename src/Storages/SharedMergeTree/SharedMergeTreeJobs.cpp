#include <Storages/SharedMergeTree/SharedMergeTreeJobs.h>

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

using namespace SharedMergeTree;
using Coordination::Error;

SharedMergeTreeJobs::Assignment::Assignment(
    std::shared_ptr<zkutil::ZooKeeper> session_, String fence_, Coordination::Requests release_)
    : session(std::move(session_)), fence(std::move(fence_)), release(std::move(release_))
{
}

SharedMergeTreeJobs::Assignment::~Assignment() noexcept
{
    if (!owned || session->expired())
        return;

    /// Also for the second block: to end the session needs memory too.
    LockMemoryExceptionInThread lock(VariableContext::Global);
    try
    {
        auto component_guard = Coordination::setCurrentComponent("SharedMergeTreeJobs::Assignment");
        Coordination::Responses responses;
        const auto code = session->tryMulti(release, responses);
        /// Either the job is gone already, or the table is, and somebody else can use its path now.
        if (code != Error::ZNONODE && code != Error::ZBADVERSION)
            zkutil::KeeperMultiException::check(code, release, responses);
        return;
    }
    catch (...)
    {
        tryLogCurrentException("SharedMergeTreeJobs", "Cannot give up a job, so its Keeper session has to end");
    }

    try
    {
        if (!session->expired())
            session->finalize("Cannot give up a job of SharedMergeTree");
    }
    catch (...)
    {
        tryLogCurrentException("SharedMergeTreeJobs", "Cannot end the session of a job");
    }
}

String SharedMergeTreeJobs::Assignment::handOver()
{
    if (!owned)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Job {} was handed over already", fence);
    String path = fence;
    owned = false;
    return path;
}

SharedMergeTreeJobs::SharedMergeTreeJobs(std::shared_ptr<const SharedMergeTreeKeeper> table_)
    : table(std::move(table_))
{
}

VectorWithMemoryTracking<SharedMergeTreeJobs::PartitionState> SharedMergeTreeJobs::read(
    zkutil::ZooKeeper & keeper, const Strings & partitions) const
{
    VectorWithMemoryTracking<PartitionState> result;
    if (partitions.empty())
        return result;

    /// One multi-read shows the version, the jobs and the open blocks of the same moment.
    static constexpr size_t reads_for_partition = 3;
    Coordination::Requests requests;
    requests.reserve(partitions.size() * reads_for_partition);
    for (const auto & partition : partitions)
    {
        requests.push_back(zkutil::makeListRequest(table->jobsPath(partition)));
        requests.push_back(zkutil::makeGetRequest(table->blockNumbersPath(partition)));
        requests.push_back(zkutil::makeListRequest(table->blockNumbersPath(partition)));
    }

    /// The returned code only repeats the first error of a single read. These are checked below.
    Coordination::Responses responses;
    keeper.tryMulti(requests, responses);

    Strings job_paths;
    for (size_t i = 0; i < partitions.size(); ++i)
    {
        const auto & partition = partitions[i];
        size_t missing = 0;
        for (size_t j = 0; j < reads_for_partition; ++j)
        {
            const auto error = responses.at(i * reads_for_partition + j)->error;
            if (error == Error::ZNONODE)
                ++missing;
            else if (error != Error::ZOK)
                throw Coordination::Exception::fromPath(error, requests[i * reads_for_partition + j]->getPath());
        }

        if (missing == reads_for_partition)
            continue;
        if (missing)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA, "Partition {} in {} has either no block numbers or no jobs", partition, table->tablePath());

        const auto & jobs = dynamic_cast<const Coordination::ListResponse &>(*responses[i * reads_for_partition]);
        const auto & numbers_node = dynamic_cast<const Coordination::GetResponse &>(*responses[i * reads_for_partition + 1]);
        const auto & blocks = dynamic_cast<const Coordination::ListResponse &>(*responses[i * reads_for_partition + 2]);

        auto & state = result.emplace_back();
        state.partition = partition;
        state.version = jobs.stat.version;

        const SharedMergeTreeBlockNumbers numbers(partition, parseRecord<BlockNumbers>(numbers_node.data).base);
        for (const auto & name : blocks.names)
            state.committing_blocks.emplace(CommittingBlock::Op::Unknown, numbers.fromNodeName(name));

        for (const auto & name : jobs.names)
        {
            if (!AttemptID::parse(name).isFence())
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA, "Unexpected job {} for partition {} in {}", name, partition, table->tablePath());
            state.jobs.emplace_back().fence_id = name;
            job_paths.push_back(table->jobsPath(partition) + "/" + name);
        }
    }

    if (job_paths.empty())
        return result;

    auto contents = keeper.tryGet(job_paths);
    size_t index = 0;
    for (auto & state : result)
    {
        VectorWithMemoryTracking<ListedJob> existing;
        existing.reserve(state.jobs.size());
        for (auto & listed : state.jobs)
        {
            const auto & path = job_paths[index];
            const auto & response = contents[index];
            ++index;

            /// The job has ended since. If it was committed, its result is in the log by now. If not, its inputs are free.
            if (response.error == Error::ZNONODE)
                continue;
            if (response.error != Error::ZOK)
                throw Coordination::Exception::fromPath(response.error, path);

            try
            {
                listed.job = parseRecord<Job>(response.data);
            }
            catch (Exception & e)
            {
                e.addMessage("while reading job {}", path);
                throw;
            }
            existing.push_back(std::move(listed));
        }
        state.jobs = std::move(existing);
    }

    return result;
}

std::optional<String> SharedMergeTreeJobs::findMistake(const Job & job, const String & partition)
{
    static constexpr auto format_version = MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING;

    if (job.inputs.empty())
        return "it has no inputs";

    const auto target = MergeTreePartInfo::fromPartName(job.target, format_version);
    if (target.getPartitionId() != partition)
        return "its target is in another partition";

    VectorWithMemoryTracking<MergeTreePartInfo> inputs;
    inputs.reserve(job.inputs.size());
    for (const auto & name : job.inputs)
    {
        const auto & input = inputs.emplace_back(MergeTreePartInfo::fromPartName(name, format_version));
        if (input.getPartitionId() != partition)
            return "input " + name + " is in another partition";
        if (inputs.size() > 1 && inputs[inputs.size() - 2].max_block >= input.min_block)
            return "input " + name + " is not above the previous one";
        if (job.type == "merge" && (input.level >= target.level || input.mutation > target.mutation))
            return "input " + name + " has a higher version than the target";
    }

    if (inputs.front().min_block != target.min_block || inputs.back().max_block != target.max_block)
        return "its target does not cover exactly the blocks of the inputs";

    if (job.type == "mutate"
        && (inputs.size() != 1 || inputs.front().level != target.level || inputs.front().mutation >= target.mutation))
        return "its target is not a mutation of one input";

    return {};
}

std::unique_ptr<SharedMergeTreeJobs::Assignment> SharedMergeTreeJobs::tryAssign(
    std::shared_ptr<zkutil::ZooKeeper> session,
    const SharedMergeTreeKeeper::JoinedEpoch & joined,
    const PartitionState & state,
    const AttemptID & fence,
    const Job & job) const
{
    /// `ZooKeeperWithFaultInjection` has no session after an injected fault.
    if (!session)
        throw zkutil::KeeperException::fromMessage(Error::ZSESSIONEXPIRED, "No Keeper session to assign a job");
    if (!fence.isFence() || fence.epoch != joined.epoch || AttemptID::parse(job.uid).epoch != joined.epoch)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Job {} with fence {} does not belong to epoch {}", job.uid, fence.toString(), joined.epoch);
    if (auto mistake = findMistake(job, state.partition))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Job {} for part {} is wrong: {}", job.uid, job.target, *mistake);

    const auto jobs_path = table->jobsPath(state.partition);
    const auto path = jobs_path + "/" + fence.toString();
    const Coordination::Requests ops{
        table->checkEpoch(joined),
        zkutil::makeSetRequest(jobs_path, "", state.version),
        zkutil::makeCreateRequest(path, serializeRecord(job), zkutil::CreateMode::Ephemeral)};

    /// Owned before the request is sent. If the reply is lost and the session goes on, the node can exist.
    std::unique_ptr<Assignment> assignment(new Assignment(session, path, {table->checkMarker(joined), zkutil::makeRemoveRequest(path, -1)}));
    assignment->owned = true;

    Coordination::Responses responses;
    Error code;
    try
    {
        code = session->tryMulti(ops, responses);
    }
    catch (const Coordination::Exception & e)
    {
        /// If Keeper is short of memory, all tables wait before they write again.
        LockMemoryExceptionInThread lock(VariableContext::Global);
        SharedMergeTreeKeeperBackoff::get(*session)->reportIfRefused(e.code);
        throw;
    }
    if (Coordination::isUserError(code))
        assignment->owned = false;
    if (code == Error::ZBADVERSION && zkutil::getFailedOpIndex(code, responses) == 1)
        return nullptr;
    zkutil::KeeperMultiException::check(code, ops, responses);
    return assignment;
}

}
