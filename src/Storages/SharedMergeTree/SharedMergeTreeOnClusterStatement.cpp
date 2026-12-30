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
    /// The commit whose outcome is not known yet.
    String sent_id;
    String repeatable_id;
    bool has_committed = false;
};

thread_local State state;

}

void SharedMergeTreeOnClusterStatement::setSent(const String & id)
{
    if (state.repeatable_id != id)
        state.sent_id = id;
}

void SharedMergeTreeOnClusterStatement::setRepeatable(const String & id)
{
    state.repeatable_id = id;
}

void SharedMergeTreeOnClusterStatement::setCommitted(const String & id)
{
    if (state.sent_id != id)
        return;
    state.sent_id.clear();
    state.has_committed = true;
}

void SharedMergeTreeOnClusterStatement::setNotCommitted(const String & id)
{
    if (state.sent_id == id)
        state.sent_id.clear();
}

String SharedMergeTreeOnClusterStatement::describeError(bool has_changed, const String & error)
{
    return fmt::format("{}: {}",
        has_changed
            ? "The statement has changed the table before this error, completely or in part, so it is not executed again. Look at the table before you repeat it"
            : "It is not known whether the statement has changed the table before this error, so it is not executed again. Look at the table first",
        error);
}

void SharedMergeTreeOnClusterStatement::run(
    const ContextPtr & query_context, const std::function<void()> & execute, bool & error_names_outcome)
{
    error_names_outcome = false;
    const bool is_on_cluster = query_context->isDDLOrOnClusterInternal() && !query_context->getZooKeeperMetadataTransaction();
    if (!is_on_cluster)
    {
        execute();
        return;
    }

    state = {};
    try
    {
        execute();
        if (state.has_committed)
            fiu_do_on(FailPoints::smt_on_cluster_fail_after_commit,
            {
                throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected failure after the statement was committed");
            });
    }
    catch (...)
    {
        if (state.sent_id.empty() && !state.has_committed)
            throw;
        /// Without memory for the message, the error would be one that is repeated.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        error_names_outcome = true;
        throw Exception(ErrorCodes::ABORTED, "{}",
            describeError(state.has_committed, getCurrentExceptionMessage(/*with_stacktrace=*/ false)));
    }
}

}
