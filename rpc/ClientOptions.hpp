#pragma once

#include <charconv>
#include <chrono>
#include <string_view>
#include <grpcpp/grpcpp.h>
inline constexpr std::chrono::milliseconds defaultRpcTimeout{5000};
inline bool ParseRpcTimeout(int argc, char* argv[], std::chrono::milliseconds& timeout)
{
    if (argc == 3) {
        return true;
    }
    if (argc != 5 || std::string_view(argv[3]) != "--rpc-timeout-ms") {
        return false;
    }
    std::string_view value(argv[4]);
    int milliseconds = 0;
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), milliseconds);
    if (error != std::errc{} || end != value.data() + value.size() || milliseconds <= 0) {
        return false;
    }
    timeout = std::chrono::milliseconds(milliseconds);
    return true;
}
enum class RpcOutcome { Ok, Failed, Timeout };
inline bool RecordRpcStatus(const grpc::Status& status, RpcOutcome* outcome)
{
    const bool ok = status.ok();
    if (outcome) {
        *outcome = ok ? RpcOutcome::Ok :
            (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED ?
                RpcOutcome::Timeout : RpcOutcome::Failed);
    }
    return ok;
}
inline const char* RpcOutcomeName(RpcOutcome outcome)
{
    switch (outcome) {
        case RpcOutcome::Ok: return "ok";
        case RpcOutcome::Failed: return "failed";
        case RpcOutcome::Timeout: return "timeout";
    }
    return "failed";
}
