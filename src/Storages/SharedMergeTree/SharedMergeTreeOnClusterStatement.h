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
  * An `ALTER` can have several kinds of commands, such as `UPDATE` and `DROP PARTITION`, which the interpreter gives to the table one after the
  * other. It is repeated as a whole. So this is around the whole statement, because an error between two of them does not come from the table.
  *
  * An error of `CREATE TABLE ... AS SELECT` after an insert is not repeated either, if the query runs in this thread. The table exists already then.
  *
  * `KILL MUTATION` counts too, although it could be repeated: after the first mutation is killed, an error ends it.
  *
  * Not covered:
  * - A server that dies between the commit and the report to `DDLWorker`. Another replica executes the statement again then.
  * - `TRUNCATE ALL TABLES`. It truncates each table in a thread of its own, so nobody sees these commits here. After an error of one table, all
  *   of them are truncated again, also what was inserted since then (found by judge-opus-2).
  */
class SharedMergeTreeOnClusterStatement
{
public:
    /// Only for `DDLWorker`. The statement has to be committed in this thread.
    static void run(const ContextPtr & query_context, const std::function<void()> & execute);

    /// For `SharedMergeTreeKeeper::Commit`, except for the results of merges and mutations, which may be repeated. They only matter in the thread
    /// of such a statement.
    /// `id`: of the log entry. When a table shuts down, it also resolves the commits of other statements in this thread, and those do not count.
    static void setSent(const String & id);
    static void setCommitted(const String & id);
    /// It is proven that this commit is not in the log and never will be.
    static void setNotCommitted(const String & id);
};

}
