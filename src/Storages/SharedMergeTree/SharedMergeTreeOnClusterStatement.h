#pragma once

#include <Interpreters/Context_fwd.h>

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
  * Not covered: a server that dies between the commit and the report to `DDLWorker`. Another replica executes the statement again then. And an
  * `ALTER` with several kinds of commands, such as `UPDATE` and `DROP PARTITION`, if the interpreter refuses a later one after the first was
  * committed: this error does not come from the table.
  */
class SharedMergeTreeOnClusterStatement
{
public:
    /// In the thread that commits the statement.
    static void run(const ContextPtr & query_context, const std::function<void()> & execute);

    /// For `SharedMergeTreeKeeper::Commit`. They only matter in the thread of such a statement.
    static void setSent();
    static void setCommitted();
    /// It is proven that the last commit is not in the log and never will be.
    static void setNotCommitted();
};

}
