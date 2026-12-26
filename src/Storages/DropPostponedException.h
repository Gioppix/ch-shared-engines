#pragma once

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNFINISHED;
}

/// `IStorage::drop` throws it if nothing has failed, but the table cannot be dropped before some time has passed.
/// `DatabaseCatalog` drops the other tables meanwhile, and calls `drop` again after that time.
class DropPostponedException : public Exception
{
public:
    template <typename... Args>
    DropPostponedException(UInt64 retry_after_ms_, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(ErrorCodes::UNFINISHED, std::move(fmt), std::forward<Args>(args)...)
        , retry_after_ms(retry_after_ms_)
    {
    }

    DropPostponedException * clone() const override { return new DropPostponedException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

    UInt64 getRetryAfterMs() const { return retry_after_ms; }

private:
    UInt64 retry_after_ms;

    const char * name() const noexcept override { return "DB::DropPostponedException"; }
    const char * className() const noexcept override { return "DB::DropPostponedException"; }
};

}
