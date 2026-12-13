// Library mode for comparison E1 (SOL baseline spec 2.4): the set is used directly by N
// threads, with no network. Same workload files and line split as v1's YCSB client:
//   ./libraryRun <numThreads>     run from <project>/cmake/build, reads ycsb_load.txt, ycsb_run.txt
// The load phase runs ycsb_load.txt, then the run phase ycsb_run.txt; thread t executes the
// lines with lineNo % numThreads == t (INSERT = insert, UPDATE = remove, else find, as in
// client/client_exp.cpp). Each operation is timed into v1's client result format:
// results/load/ and results/experiment/results_<epoch>client_<t>.txt. One summary line per
// phase goes to stdout: "LIBRARY <phase> threads <n> ops <ops> seconds <s> throughput <ops/s>".
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>
#include <limits>

#include "SplitOrderedSet.hpp"

using std::string;
using std::vector;
using std::cout;
using std::endl;

typedef std::chrono::_V2::system_clock::time_point TimeType;

const char* opNames[3] = {"Lookup", "InsertAfter", "Remove"}; // v1 client names
const int FIND = 0;
const int INSERT = 1;
const int REMOVE = 2;

HarrisList<int64_t>* HLL; // constructed in main after the libcds GC

struct Operation { int op; int64_t key; };
struct OpResult { int op; double ms; int64_t epoch; };

/// @brief Same key mapping as client/client_exp.cpp
int64_t ycsbKeyToInt(string key) {
    string trimmedKey = key.substr(4);
    uint64_t uint64tValue = std::stoull(trimmedKey);
    int64_t convertedValue = uint64tValue + std::numeric_limits<int64_t>::min();
    // If the key is reserved, then set it to 0 by default
    if(convertedValue == -1 || convertedValue == -2 || convertedValue == -3 ||
        convertedValue == -4 || convertedValue == -5)
        convertedValue = 0;
    return convertedValue;
}

vector<vector<Operation>> readWorkload(const string& file, int numThreads)
{
    vector<vector<Operation>> perThread(numThreads);
    std::ifstream in(file);
    string operation, ycsbKey;
    int64_t lineNo = 0;
    while (in >> operation >> ycsbKey) {
        int op = (operation == "INSERT") ? INSERT : (operation == "UPDATE") ? REMOVE : FIND;
        perThread[lineNo % numThreads].push_back({op, ycsbKeyToInt(ycsbKey)});
        lineNo++;
    }
    return perThread;
}

inline bool doOpn(const Operation& o)
{
    switch (o.op) {
        case INSERT: return HLL->insert(o.key);
        case REMOVE: return HLL->remove(o.key);
        default: return HLL->find(o.key);
    }
}

void runPhase(const string& phase, const string& file, const string& folder, int numThreads)
{
    vector<vector<Operation>> work = readWorkload(file, numThreads);
    vector<vector<OpResult>> timings(numThreads);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    vector<std::thread> threads;
    for (int t = 0; t < numThreads; t++) {
        threads.emplace_back([&, t]() {
            cdsAttach();
            timings[t].reserve(work[t].size());
            ready++;
            while (!go.load()) std::this_thread::yield();
            for (const Operation& o : work[t]) {
                TimeType startTime = std::chrono::high_resolution_clock::now();
                doOpn(o);
                TimeType finishTime = std::chrono::high_resolution_clock::now();
                timings[t].push_back({o.op, std::chrono::duration<double, std::milli>(finishTime - startTime).count(),
                    (int64_t)finishTime.time_since_epoch().count()});
            }
        });
    }
    while (ready.load() < numThreads) std::this_thread::yield();
    TimeType phaseStart = std::chrono::high_resolution_clock::now();
    go = true;
    for (auto& th : threads) th.join();
    TimeType phaseEnd = std::chrono::high_resolution_clock::now();
    uint64_t ops = 0;
    for (int t = 0; t < numThreads; t++) {
        ops += timings[t].size();
        std::ostringstream oss;
        oss << "results/" << folder << "/results_" << std::chrono::system_clock::now().time_since_epoch().count()
            << "client_" << t << ".txt";
        std::ofstream results(oss.str());
        results << "Operation " << "TimeTaken(ms) " << "Epochs(ns) " << "Retries" << endl;
        for (const OpResult& r : timings[t])
            results << opNames[r.op] << " " << r.ms << " " << r.epoch << " " << 0 << "\n";
    }
    double seconds = std::chrono::duration<double>(phaseEnd - phaseStart).count();
    cout << "LIBRARY " << phase << " threads " << numThreads << " ops " << ops << " seconds " << seconds
         << " throughput " << (uint64_t)(ops / seconds) << endl;
}

int main(int argc, char** argv)
{
    if (argc < 2) {
        cout << "Usage: " << argv[0] << " <numThreads>" << endl;
        return 1;
    }
    int numThreads = atoi(argv[1]);
    cds::Initialize();
    cds::gc::HP hpGC(/*nHazardPtrCount*/ 0, /*nMaxThreadCount*/ 256);
    cds::threading::Manager::attachThread();
    HLL = new HarrisList<int64_t>();

    runPhase("load", "ycsb_load.txt", "load", numThreads);
    runPhase("run", "ycsb_run.txt", "experiment", numThreads);
    cout << "LIBRARY size " << HLL->Size() << endl;

    delete HLL;
    cds::threading::Manager::detachThread();
    cds::Terminate();
    return 0;
}
