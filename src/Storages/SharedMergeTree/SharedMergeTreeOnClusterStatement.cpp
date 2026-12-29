#include <Storages/SharedMergeTree/SharedMergeTreeOnClusterStatement.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Interpreters/Context.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace FailPoints
{
    extern const char smt_on_cluster_fail_after_commit[];
}

namespace
{

struct State
{
    /// Empty for all other statements. One `ALTER` can have several commands that reach the table one after the other, for example `UPDATE` and
    /// `DROP PARTITION`, and is repeated as a whole. So the state stays until the next statement, which has another id, also if it is a repetition.
    String query_id;
    bool is_sent = false;
    bool has_committed = false;
};

thread_local State state;

}

void SharedMergeTreeOnClusterStatement::setSent()
{
    state.is_sent = true;
}

void SharedMergeTreeOnClusterStatement::setCommitted()
{
    state.is_sent = false;
    state.has_committed = true;
}

void SharedMergeTreeOnClusterStatement::setNotCommitted()
{
    state.is_sent = false;
}

void SharedMergeTreeOnClusterStatement::run(const ContextPtr & query_context, const std::function<void()> & execute)
{
    const bool is_on_cluster = query_context->isDDLOrOnClusterInternal() && !query_context->getZooKeeperMetadataTransaction();
    if (!is_on_cluster)
    {
        execute();
        return;
    }

    if (auto query_id = query_context->getCurrentQueryId(); state.query_id != query_id)
        state = {.query_id = std::move(query_id)};
    try
    {
        execute();
        fiu_do_on(FailPoints::smt_on_cluster_fail_after_commit,
        {
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected failure after the statement was committed");
        });
    }
    catch (...)
    {
        if (!state.is_sent && !state.has_committed)
            throw;
        /// Without memory for the message, the error would be one that is repeated.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        throw Exception(ErrorCodes::ABORTED, "{}: {}",
            state.has_committed
                ? "The statement has changed the table before this error, completely or in part, so it is not executed again. Look at the table before you repeat it"
                : "It is not known whether the statement has changed the table before this error, so it is not executed again. Look at the table first",
            getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
}

}
