#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <functional>


namespace DB
{

/** `DDLWorker` executes a statement with `ON CLUSTER` again after many errors, up to four times, and also on another replica. If the statement
  * was committed before the error, this would change the table again: `UPDATE v = v + 1` would add more than 1, `ATTACH PARTITION ... FROM` would
  * add all rows once more, and `TRUNCATE` would remove what was inserted since. So each error after a commit gets the code `ABORTED`, which
  * `DDLWorker` does not repeat. An error before the first commit stays as it is.
  *
  * Not in a `Replicated` database: there the commit finishes the entry of the database too, so its worker may repeat the statement, and has to.
  *
  * The last commit also marks the entry of the queue (`SharedMergeTreeDatabaseEntry`), so nobody can change the table twice. But the next attempt
  * would find the mark and report the statement as executed, also if its mutation can never end. That is why the client gets the error.
  *
  * An error of `CREATE TABLE ... AS SELECT` after an insert is not repeated either, if the query runs in this thread. The table exists already then.
  *
  * `KILL MUTATION` counts too, although it could be repeated: after the first mutation is killed, an error ends it.
  *
  * Not covered: a server that dies after the commit, while it waits for the mutation. Another one finds the mark, and reports the statement
  * without an error and without waiting. If it cannot look, because its table has no session, it ends with an error, and
  * `DDLWorker::addOutcomeToError` finds the mark in the queue.
  */
class SharedMergeTreeOnClusterStatement
{
public:
    /// Only for `DDLWorker`. The statement has to be committed in this thread. `error_names_outcome` becomes true if the error that this throws
    /// comes from `describeError`.
    static void run(const ContextPtr & query_context, const std::function<void()> & execute, bool & error_names_outcome);

    /// The text for an error after which nobody may simply repeat the statement. Without `has_changed`, nobody knows what has happened.
    static String describeError(bool has_changed, const String & error);

    /// For `SharedMergeTreeKeeper::Commit`, except for the results of merges and mutations, which may be repeated. They only matter in the thread
    /// of such a statement.
    /// `id`: of the log entry. When a table shuts down, it also resolves the commits of other statements in this thread, and those do not count.
    static void setSent(const String & id);
    /// Before this commit is sent. It is not the last one of its statement, which can begin again after it, for example a `TRUNCATE` of several
    /// partitions. So it does not count.
    static void setRepeatable(const String & id);
    static void setCommitted(const String & id);
    /// It is proven that this commit is not in the log and never will be.
    static void setNotCommitted(const String & id);
};

}
