#include <Storages/SharedMergeTree/ReadColumns.h>

#include <Parsers/IAST.h>


namespace DB::SharedMergeTree
{

void ReadColumns::add(const IAST & expression)
{
    IdentifierNameSet names;
    expression.collectIdentifierNames(names);
    for (const auto & name : names)
        add(name);
}

void ReadColumns::add(const String & name)
{
    const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
    if (!column)
    {
        for (const auto & nested : columns.getNested(name))
            add(nested.name);
        return;
    }
    const auto [it, inserted] = read.emplace(column->getNameInStorage(), columns.get(column->getNameInStorage()));
    if (inserted && it->second.default_desc.expression)
        add(*it->second.default_desc.expression);
}

}
