#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB::SharedMergeTree
{

/// The columns that some expressions of a table read, also through the `DEFAULT`, `MATERIALIZED` and `ALIAS` expressions of other columns. It
/// goes by the names in the text. So it can find a column too many, for example if a parameter of a lambda function has the same name.
class ReadColumns
{
public:
    using Columns = MapWithMemoryTracking<String, ColumnDescription>;

    explicit ReadColumns(const ColumnsDescription & columns_) : columns(columns_) {}

    void add(const IAST & expression);
    /// The name of a column, of a subcolumn, or of a whole `Nested`. Anything else is ignored.
    void add(const String & name);

    const Columns & get() const { return read; }

private:
    const ColumnsDescription & columns;
    Columns read;
};

}
