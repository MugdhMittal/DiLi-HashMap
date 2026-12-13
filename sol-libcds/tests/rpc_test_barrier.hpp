#pragma once

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <thread>
inline void RpcTestBarrier()
{
    const char* path = std::getenv("DILI_RPC_TEST_BARRIER");
    if (!path || !std::filesystem::exists(path)) {
        return;
    }
    static std::atomic<unsigned> calls{0};
    const char* skip = std::getenv("DILI_RPC_TEST_SKIP");
    if (calls.fetch_add(1) < (skip ? std::strtoul(skip, nullptr, 10) : 0)) {
        return;
    }
    std::ofstream(std::string(path) + ".entered").close();
    while (std::filesystem::exists(path)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}
