#include "client/Client.hpp"
#include "ShardHash.hpp"
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>
namespace fs = std::filesystem;
static constexpr int32_t kPageSize = 50000;
static constexpr size_t kChunkSize = 50000;
static std::vector<std::string> splitCsv(const std::string& csv) {
  std::vector<std::string> out;
  std::stringstream ss(csv);
  std::string item;
  while (std::getline(ss, item, ',')) {
    if (!item.empty()) {
      out.push_back(item);
    }
  }
  return out;
}
static std::string joinCsv(const std::vector<std::string>& items) {
  std::string out;
  for (size_t i = 0; i < items.size(); ++i) {
    if (i > 0) out += ',';
    out += items[i];
  }
  return out;
}
static bool writeControlAtomic(const std::string& path, const std::string& content) {
  std::string tmp = path + ".tmp." + std::to_string(getpid());
  {
    std::ofstream out(tmp);
    if (!out.is_open()) return false;
    out << content;
    out.flush();
    if (!out.good()) return false;
  }
  return std::rename(tmp.c_str(), path.c_str()) == 0;
}
static int countAckFiles(const std::string& controlPath) {
  fs::path p(controlPath);
  fs::path dir = p.has_parent_path() ? p.parent_path() : fs::path(".");
  std::string prefix = p.filename().string() + ".ack.";
  int count = 0;
  std::error_code ec;
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    std::string name = entry.path().filename().string();
    if (name.rfind(prefix, 0) == 0 && name.find(".tmp") == std::string::npos) {
      ++count;
    }
  }
  return count;
}
static bool dumpAllKeys(const std::string& addr, std::chrono::milliseconds timeout,
                        std::vector<int64_t>& outKeys) {
  HLLClient client(addr, timeout);
  outKeys.clear();
  int64_t cursor = 0;
  bool hasCursor = false;
  bool hasMore = true;
  while (hasMore) {
    std::vector<int64_t> page;
    int64_t nextCursor = 0;
    RpcOutcome outcome = RpcOutcome::Failed;
    if (!client.dumpKeysPage(cursor, hasCursor, kPageSize, page, nextCursor, hasMore, &outcome)) {
      std::cerr << "DumpKeys failed on " << addr << " (" << RpcOutcomeName(outcome) << ")\n";
      return false;
    }
    outKeys.insert(outKeys.end(), page.begin(), page.end());
    cursor = nextCursor;
    hasCursor = true;
    if (page.empty()) {
      break;
    }
  }
  return true;
}
int main(int argc, char* argv[]) {
  std::string dumpAddr;
  std::vector<std::string> fromAddrs;
  std::vector<std::string> toAddrs;
  std::string controlPath;
  int expectClients = 0;
  int ackTimeoutMs = 10000;
  int rpcTimeoutMs = 30000;
  for (int i = 1; i < argc; ++i) {
    std::string arg(argv[i]);
    if (arg == "--dump" && i + 1 < argc) {
      dumpAddr = argv[++i];
    } else if (arg == "--from" && i + 1 < argc) {
      fromAddrs = splitCsv(argv[++i]);
    } else if (arg == "--to" && i + 1 < argc) {
      toAddrs = splitCsv(argv[++i]);
    } else if (arg == "--control" && i + 1 < argc) {
      controlPath = argv[++i];
    } else if (arg == "--expect-clients" && i + 1 < argc) {
      expectClients = std::stoi(argv[++i]);
    } else if (arg == "--ack-timeout-ms" && i + 1 < argc) {
      ackTimeoutMs = std::stoi(argv[++i]);
    } else if (arg == "--rpc-timeout-ms" && i + 1 < argc) {
      rpcTimeoutMs = std::stoi(argv[++i]);
    } else {
      std::cerr << "Unknown or incomplete argument: " << arg << "\n";
      return 2;
    }
  }
  std::chrono::milliseconds rpcTimeout(rpcTimeoutMs);
  if (!dumpAddr.empty()) {
    std::vector<int64_t> keys;
    if (!dumpAllKeys(dumpAddr, rpcTimeout, keys)) {
      return 1;
    }
    for (int64_t k : keys) {
      std::cout << k << "\n";
    }
    return 0;
  }
  if (fromAddrs.empty() || toAddrs.empty() || controlPath.empty()) {
    std::cerr << "Usage: reshard --from <h:p,...> --to <h:p,...> --control <path> "
                 "[--expect-clients N] [--ack-timeout-ms MS] [--rpc-timeout-ms MS]\n";
    return 2;
  }
  auto totalStart = std::chrono::steady_clock::now();
  auto pauseStart = std::chrono::steady_clock::now();
  if (!writeControlAtomic(controlPath, "PAUSE\n" + joinCsv(fromAddrs) + "\n")) {
    std::cerr << "Failed to write control file " << controlPath << "\n";
    return 1;
  }
  if (expectClients > 0) {
    auto ackDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ackTimeoutMs);
    while (countAckFiles(controlPath) < expectClients) {
      if (std::chrono::steady_clock::now() >= ackDeadline) {
        int got = countAckFiles(controlPath);
        std::cerr << "Timed out waiting for pause acks: got " << got
                  << ", expected " << expectClients << "\n";
        writeControlAtomic(controlPath, "RUN\n" + joinCsv(fromAddrs) + "\n");
        return 1;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }
  std::set<std::string> toSet(toAddrs.begin(), toAddrs.end());
  std::map<std::string, std::vector<int64_t>> toInsert;
  std::map<std::string, std::vector<int64_t>> toRemove;
  uint64_t keysMoved = 0;
  for (const auto& srcAddr : fromAddrs) {
    std::vector<int64_t> keys;
    if (!dumpAllKeys(srcAddr, rpcTimeout, keys)) {
      writeControlAtomic(controlPath, "RUN\n" + joinCsv(fromAddrs) + "\n");
      return 1;
    }
    for (int64_t k : keys) {
      const std::string& dstAddr = toAddrs[shardForKey(k, toAddrs.size())];
      if (dstAddr != srcAddr) {
        toInsert[dstAddr].push_back(k);
        if (toSet.count(srcAddr)) {
          toRemove[srcAddr].push_back(k);
        }
        ++keysMoved;
      }
    }
  }
  for (const auto& [dstAddr, keys] : toInsert) {
    HLLClient client(dstAddr, rpcTimeout);
    for (size_t off = 0; off < keys.size(); off += kChunkSize) {
      size_t end = std::min(keys.size(), off + kChunkSize);
      std::vector<int64_t> chunk(keys.begin() + off, keys.begin() + end);
      int64_t inserted = 0;
      RpcOutcome outcome = RpcOutcome::Failed;
      if (!client.bulkInsert(chunk, inserted, &outcome)) {
        std::cerr << "BulkInsert failed on " << dstAddr << " (" << RpcOutcomeName(outcome) << ")\n";
        return 1;
      }
    }
  }
  for (const auto& [srcAddr, keys] : toRemove) {
    HLLClient client(srcAddr, rpcTimeout);
    for (size_t off = 0; off < keys.size(); off += kChunkSize) {
      size_t end = std::min(keys.size(), off + kChunkSize);
      std::vector<int64_t> chunk(keys.begin() + off, keys.begin() + end);
      int64_t removed = 0;
      RpcOutcome outcome = RpcOutcome::Failed;
      if (!client.bulkRemove(chunk, removed, &outcome)) {
        std::cerr << "BulkRemove failed on " << srcAddr << " (" << RpcOutcomeName(outcome) << ")\n";
        return 1;
      }
    }
  }
  if (!writeControlAtomic(controlPath, "RUN\n" + joinCsv(toAddrs) + "\n")) {
    std::cerr << "Failed to resume control file " << controlPath << "\n";
    return 1;
  }
  auto pauseEnd = std::chrono::steady_clock::now();
  auto totalEnd = pauseEnd;
  double pauseMs = std::chrono::duration<double, std::milli>(pauseEnd - pauseStart).count();
  double totalMs = std::chrono::duration<double, std::milli>(totalEnd - totalStart).count();
  uint64_t bytesMoved = keysMoved * sizeof(int64_t);
  std::cout << "pause_ms=" << pauseMs
            << " keys_moved=" << keysMoved
            << " bytes_moved=" << bytesMoved
            << " total_ms=" << totalMs << "\n";
  return 0;
}
