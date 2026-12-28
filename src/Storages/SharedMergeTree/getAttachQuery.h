#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>


namespace DB::SharedMergeTree
{

struct TableState;

/// The statement with which an operator can attach the table if all its definitions are lost, see "The definition after a total loss" in
/// `RECOVERY.md`. What all replicas share is from `metadata` and `columns` of the state, the rest is from `definition`. It is a proposal:
/// secrets are hidden, and the settings can be older than the last `ALTER TABLE ... MODIFY SETTING`. Empty if the state has no `definition`.
String getAttachQuery(const TableState & state, ContextPtr context);

}
