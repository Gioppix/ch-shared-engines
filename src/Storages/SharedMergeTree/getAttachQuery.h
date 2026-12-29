#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>


namespace DB
{
class ASTCreateQuery;
}

namespace DB::SharedMergeTree
{

struct TableState;

/// For `definition` of a state: always a `CREATE` of this one table, without the `SELECT` that has filled it, and with hidden secrets.
String getDefinition(const ASTCreateQuery & query);

/// The statement with which an operator can attach the table if all its definitions are lost, see "The definition after a total loss" in
/// `RECOVERY.md`. What all replicas share is from `metadata` and `columns` of the state, the rest is from `definition`. It is a proposal:
/// secrets are hidden, and the settings and the name can be older than the last `ALTER TABLE ... MODIFY SETTING` and `RENAME`. Empty if
/// the state has no `definition`.
String getAttachQuery(const TableState & state, ContextPtr context);

}
