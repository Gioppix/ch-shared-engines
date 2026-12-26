#include <Storages/SharedMergeTree/SharedMergeTreeJobs.h>

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Storages/SharedMergeTree/SharedMergeTreeKeeperBackoff.h>

namespace ProfileEvents
{
    extern const Event SharedMergeTreeSessionsEndedByFence;
}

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
        {
            ProfileEvents::increment(ProfileEvents::SharedMergeTreeSessionsEndedByFence);
            LOG_ERROR(getLogger("SharedMergeTreeJobs"), "Ending the Keeper session, because the job {} could not be given up", fence);
            session->finalize("Cannot give up a job of SharedMergeTree");
        }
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
    zkutil::ZooKeeper & keeper, const Strings & partitions, bool read_operations) const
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

    struct OpenBlock
    {
        size_t state;
        SharedMergeTreeBlockNumbers numbers;
        String name;
    };
    VectorWithMemoryTracking<OpenBlock> open_blocks;
    Strings block_paths;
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
        {
            if (!read_operations)
            {
                state.committing_blocks.emplace(CommittingBlock::Op::Unknown, numbers.fromNodeName(name));
                continue;
            }
            open_blocks.push_back({result.size() - 1, numbers, name});
            block_paths.push_back(table->blockNumbersPath(partition) + "/" + name);
        }

        for (const auto & name : jobs.names)
        {
            if (!AttemptID::parse(name).isFence())
                throw Exception(
                    ErrorCodes::CORRUPTED_DATA, "Unexpected job {} for partition {} in {}", name, partition, table->tablePath());
            state.jobs.emplace_back().fence_id = name;
            job_paths.push_back(table->jobsPath(partition) + "/" + name);
        }
    }

    if (job_paths.empty() && block_paths.empty())
        return result;

    auto paths = job_paths;
    paths.insert(paths.end(), block_paths.begin(), block_paths.end());
    auto contents = keeper.tryGet(paths);
    for (size_t i = 0; i < open_blocks.size(); ++i)
    {
        const auto & response = contents[job_paths.size() + i];
        if (response.error == Error::ZNONODE)
            continue;
        if (response.error != Error::ZOK)
            throw Coordination::Exception::fromPath(response.error, block_paths[i]);
        result[open_blocks[i].state].committing_blocks.insert(open_blocks[i].numbers.parse(open_blocks[i].name, response.data));
    }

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
                listed.job.checkNode(state.partition, listed.fence_id);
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
    /// The inputs and the target are checked by `serializeRecord`.
    job.checkNode(state.partition, fence.toString());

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
