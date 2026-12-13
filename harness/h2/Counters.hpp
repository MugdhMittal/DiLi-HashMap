#ifndef DILI_H2_COUNTERS_HPP
#define DILI_H2_COUNTERS_HPP
#include <atomic>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <string>
#include <thread>
struct alignas(64) H2Counters {
  std::atomic<bool> enabled{false};
  char pad0[64 - sizeof(std::atomic<bool>)];
  alignas(64) std::atomic<uint64_t> keys{0};
  alignas(64) std::atomic<uint64_t> sublists{0};
  alignas(64) std::atomic<uint64_t> movesInFlight{0};
  alignas(64) std::atomic<uint64_t> movesCompleted{0};
  alignas(64) std::atomic<uint64_t> splitsCompleted{0};
  alignas(64) std::atomic<uint64_t> bgActiveNs{0};
};
inline H2Counters g_h2Counters;
class H2CounterSampler {
public:
  H2CounterSampler() = default;
  ~H2CounterSampler() { stop(); }
  H2CounterSampler(const H2CounterSampler&) = delete;
  H2CounterSampler& operator=(const H2CounterSampler&) = delete;
  void start(const std::string& csvPath) {
    if (csvPath.empty()) return;
    csvPath_ = csvPath;
    g_h2Counters.enabled.store(true, std::memory_order_relaxed);
    stop_.store(false, std::memory_order_relaxed);
    thread_ = std::thread([this]() { run(); });
  }
  void stop() {
    if (!thread_.joinable()) return;
    stop_.store(true, std::memory_order_relaxed);
    thread_.join();
  }
private:
  std::string csvPath_;
  std::atomic<bool> stop_{false};
  std::thread thread_;
  void run() {
    std::ofstream out(csvPath_);
    if (!out.is_open()) return;
    out << "unix_time,keys,sublists,moves_in_flight,moves_completed,splits_completed,bg_busy_fraction\n"
        << std::flush;
    auto prevWall = std::chrono::steady_clock::now();
    uint64_t prevActiveNs = g_h2Counters.bgActiveNs.load(std::memory_order_relaxed);
    while (!stop_.load(std::memory_order_relaxed)) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
      auto nowWall = std::chrono::steady_clock::now();
      uint64_t wallNs = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(nowWall - prevWall).count());
      uint64_t curActiveNs = g_h2Counters.bgActiveNs.load(std::memory_order_relaxed);
      uint64_t deltaActiveNs = curActiveNs - prevActiveNs;
      prevWall = nowWall;
      prevActiveNs = curActiveNs;
      double busy = (wallNs > 0) ? static_cast<double>(deltaActiveNs) / static_cast<double>(wallNs) : 0.0;
      if (busy < 0.0) busy = 0.0;
      if (busy > 1.0) busy = 1.0;
      auto unixSec = std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      out << unixSec << ','
          << g_h2Counters.keys.load(std::memory_order_relaxed) << ','
          << g_h2Counters.sublists.load(std::memory_order_relaxed) << ','
          << g_h2Counters.movesInFlight.load(std::memory_order_relaxed) << ','
          << g_h2Counters.movesCompleted.load(std::memory_order_relaxed) << ','
          << g_h2Counters.splitsCompleted.load(std::memory_order_relaxed) << ','
          << std::fixed << std::setprecision(4) << busy << '\n'
          << std::flush;
    }
  }
};
#endif
