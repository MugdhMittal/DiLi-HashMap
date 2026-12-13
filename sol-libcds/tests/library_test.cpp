// SOL baseline spec 2.3 test 2: library mode. 8 threads run random insert / remove / find over
// 1M keys from per-thread files; at the end Size() must equal a sequential oracle that replays
// the same per-thread files. Thread t uses the keys k with k % 8 == t, so the oracle is exact.
//   ./library_test [opsPerThread=500000]      (writes files/testfile<t>.txt in the cwd)
#include <iostream>
#include <fstream>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>
#include <sys/stat.h>

#include "../SplitOrderedSet.hpp"

const int THREADS = 8;
const int64_t KEYS = 1000000;

int main(int argc, char** argv)
{
  long opsPerThread = argc > 1 ? atol(argv[1]) : 500000;
  mkdir("files", 0755);
  for (int t = 0; t < THREADS; t++) { // per-thread workload files
    std::mt19937_64 rng(100 + t);
    std::ofstream f("files/testfile" + std::to_string(t) + ".txt");
    for (long i = 0; i < opsPerThread; i++) {
      int64_t k = (int64_t)(rng() % (KEYS / THREADS)) * THREADS + t;
      int r = rng() % 10;
      f << (r < 4 ? "insert" : r < 7 ? "remove" : "find") << ' ' << k << '\n';
    }
  }

  cds::Initialize();
  cds::gc::HP hpGC(/*nHazardPtrCount*/ 0, /*nMaxThreadCount*/ 256);
  cds::threading::Manager::attachThread();
  HarrisList<int64_t>* set = new HarrisList<int64_t>();

  std::vector<std::vector<bool>> results(THREADS);
  std::vector<std::thread> threads;
  for (int t = 0; t < THREADS; t++) {
    threads.emplace_back([&, t]() {
      std::ifstream f("files/testfile" + std::to_string(t) + ".txt");
      std::string op;
      int64_t k;
      while (f >> op >> k)
        results[t].push_back(op == "insert" ? set->insert(k) : op == "remove" ? set->remove(k) : set->find(k));
    });
  }
  for (auto& th : threads) th.join();

  // Sequential oracle replaying the same files
  std::set<int64_t> oracle;
  long mismatches = 0, ops = 0;
  for (int t = 0; t < THREADS; t++) {
    std::ifstream f("files/testfile" + std::to_string(t) + ".txt");
    std::string op;
    int64_t k;
    size_t i = 0;
    while (f >> op >> k) {
      bool expect = op == "insert" ? oracle.insert(k).second : op == "remove" ? (oracle.erase(k) > 0) : (oracle.count(k) > 0);
      if (results[t][i++] != expect) mismatches++;
      ops++;
    }
  }
  size_t size = set->Size();
  std::cout << "[test 2] " << THREADS << " threads, " << ops << " operations over " << KEYS << " keys: Size() "
            << size << ", oracle " << oracle.size() << ", per-operation mismatches " << mismatches << std::endl;
  bool pass = size == oracle.size() && mismatches == 0;
  std::cout << (pass ? "[test 2] PASS" : "[test 2] FAIL") << std::endl;

  delete set;
  cds::threading::Manager::detachThread();
  cds::Terminate();
  return pass ? 0 : 1;
}
