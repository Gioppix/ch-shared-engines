#pragma once

#include <Core/SettingsEnums.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DistributedQueryStatusSource.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

namespace DB
{
class DDLOnClusterQueryStatusSource final : public DistributedQueryStatusSource
{
public:
    DDLOnClusterQueryStatusSource(
        const String & zk_node_path,
        const String & zk_replicas_path,
        ContextPtr context_,
        const Strings & hosts_to_wait,
        bool is_executed_for_other_hosts_);

    String getName() const override { return "DDLOnClusterQueryStatus"; }

    Chunk generate() override;

protected:
    ExecutionStatus checkStatus(const String & host_id) override;
    Chunk generateChunkWithUnfinishedHosts() const override;
    Strings getNodesToWait() override;
    Chunk handleTimeoutExceeded() override;
    Chunk stopWaitingOfflineHosts() override;
    void handleNonZeroStatusCode(const ExecutionStatus & status, const String & host_id) override;
    void fillHostStatus(const String & host_id, const ExecutionStatus & status, MutableColumns & columns) override;

private:
    /// Adds to the error of one host what the other ones have reported.
    void addStatusOfOtherHosts();

    DistributedDDLOutputMode output_mode;
    /// One host can execute the query for others, see `DDLWorker::canBeExecutedOnLeader`. Then the error of a host does not mean that the table is
    /// unchanged.
    const bool is_executed_for_other_hosts;
    size_t num_hosts_succeeded = 0;
    bool has_error_of_host = false;
    /// The client gets only the first error. The code `ABORTED` of another host says that the query has changed the table, or that this is not known.
    String other_error_with_outcome;
    static bool nullableErrorAndStatusFields(DistributedDDLOutputMode output_mode);
    static Block getSampleBlock(DistributedDDLOutputMode output_mode);
};
}
