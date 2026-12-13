#pragma once

#include <atomic>
#include <chrono>
#include <string>
#include "absl/log/log.h"
class CompletionFailureLimiter
{
public:
    bool ShouldLog()
    {
        const auto now = std::chrono::steady_clock::now();
        auto previous = last_.load(std::memory_order_relaxed);
        return (previous == Clock::time_point{} || now - previous >= std::chrono::seconds(1)) &&
            last_.compare_exchange_strong(previous, now, std::memory_order_relaxed);
    }
private:
    using Clock = std::chrono::steady_clock;
    std::atomic<Clock::time_point> last_{};
};
inline void LogCompletionFailure(const char* queue, const std::string& peer, const char* rpc)
{
    LOG(ERROR) << "RPC completion failed queue=" << queue << " cq_ok=false peer="
               << (peer.empty() ? "unavailable" : peer) << " rpc=" << rpc;
}
