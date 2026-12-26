#pragma once

#include <Common/Exception.h>


namespace DB
{

/// `IStorage::drop` throws it if waiting does not help, because somebody has to do something first. `DatabaseCatalog` calls `drop`
/// again nevertheless, but `DROP TABLE ... SYNC` ends with this exception instead of waiting for ever.
class DropBlockedException : public Exception
{
public:
    explicit DropBlockedException(const Exception & reason) : Exception(reason) {}

    DropBlockedException * clone() const override { return new DropBlockedException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    const char * name() const noexcept override { return "DB::DropBlockedException"; }
    const char * className() const noexcept override { return "DB::DropBlockedException"; }
};

}
