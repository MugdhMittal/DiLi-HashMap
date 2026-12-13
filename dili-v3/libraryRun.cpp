// Library mode for comparison E1 (SOL baseline spec 2.4): the list is used directly by N
// threads, with no network (one server, SERVERID 0, S = 1, so Split sends no RPCs). As in the
// DiLi paper's library mode, a background thread runs the balancer's Phase 1 (count) and
// Phase 2 (Split) every 100 ms with sublist_split_threshold from ../../parameters.
// Same workload files and line split as v1's YCSB client:
//   ./libraryRun <numThreads>     run from <project>/cmake/build, reads ycsb_load.txt, ycsb_run.txt
// The load phase runs ycsb_load.txt, then the run phase ycsb_run.txt; thread t executes the
// lines with lineNo % numThreads == t (INSERT = Insert, UPDATE = Remove, else Lookup, as in
// client/client_exp2.cpp). Each operation is timed into v1's client result format:
// results/load/ and results/experiment/results_<epoch>client_<t>.txt. One summary line per
// phase goes to stdout: "LIBRARY <phase> threads <n> ops <ops> seconds <s> throughput <ops/s>".
#define KEYTYPE int64_t
#define CLIENTKEY(k) (k)
#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>
#include <limits>
#include <cstdlib>

#include "DistributedLinkedList.hpp"
#include "Config.hpp"

using std::string;
using std::vector;
using std::cout;
using std::endl;

typedef std::chrono::_V2::system_clock::time_point TimeType;

const char* opNames[3] = {"Lookup", "InsertAfter", "Remove"}; // v1 client names
const int FIND = 0;
const int INSERT = 1;
const int REMOVE = 2;

DistributedLinkedList<KEYTYPE>* DLL;
static std::vector<DLL_AM_SERVERClient> noPeers; // S = 1: no other servers
std::atomic<bool> stopBackground{false};
std::atomic<bool> backgroundDone{false};
uint64_t splits = 0;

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
        case INSERT: return DLL->Insert(CLIENTKEY(o.key)) == OPN_RESPONSE_SUCCESS;
        case REMOVE: return DLL->Remove(CLIENTKEY(o.key)) == OPN_RESPONSE_SUCCESS;
        default: return DLL->Lookup(CLIENTKEY(o.key)) == OPN_RESPONSE_SUCCESS;
    }
}

// Run-phase statistics (driver only, final round): passes, walks, Phase-1 time and Splits while the run phase is on.
// Phase 1 walks every entry (the authors' periodic recount)
static std::atomic<bool> runPhaseOn{false};
static std::atomic<uint64_t> runPasses{0}, runWalks{0}, runPhase1Ns{0}, runSplits{0};
// Settle (final round, E1 method): after the load, the run waits until a background pass that started after the load completes
// with 0 Splits (cap 30 s)
static std::atomic<bool> loadDone{false}, settled{false};
static bool lastPassClean = false; // background thread only
/// @brief Phase 1 (count) and Phase 2 (Split) of server_exp2.cpp's background thread
void backgroundPass(uint64_t threshold)
{
    static RegistryValues<int64_t>* registrySS[MAX_SUBLISTS];
    DLL->GetRegistry()->getSS(registrySS);
    bool inRun = runPhaseOn.load();
    uint64_t splitsBefore = splits;
    auto p1 = std::chrono::steady_clock::now();
    uint64_t walks = 0;
    for (int i = 0; registrySS[i] != nullptr; i++) { // Phase 1
        walks++;
        RegistryValues<int64_t>* reg = registrySS[i];
        uint64_t slSize = 0;
        Item<int64_t>* properCurr = getProperItemAddress(loadNext(getProperItemAddress(reg->subhead.load())));
        while (properCurr->key != ST_KEY) {
            if (!isMarkedRef(loadNext(properCurr)))
                slSize++;
            properCurr = getProperItemAddress(loadNext(properCurr));
        }
        reg->itemCount = slSize;
    }
    if (inRun) { runPasses++; runWalks += walks; runPhase1Ns += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - p1).count(); }
    for (int i = 0; registrySS[i] != nullptr; i++) { // Phase 2
        RegistryValues<int64_t>* reg = registrySS[i];
        while (reg->itemCount > threshold) {
            uint64_t splitIndex = reg->itemCount / 2, liveCount = 0;
            Item<int64_t>* splitNode = reg->subhead.load();
            Item<int64_t>* properSplitNode = getProperItemAddress(splitNode);
            while (liveCount < splitIndex) {
                splitNode = getUnmarkedRef(loadNext(properSplitNode));
                properSplitNode = getProperItemAddress(splitNode);
                if (properSplitNode->key == ST_KEY)
                    break;
                if (!isMarkedRef(loadNext(properSplitNode)))
                    liveCount++;
            }
            if (properSplitNode->key == ST_KEY || liveCount < splitIndex)
                break;
            RegistryValues<int64_t>* newRegistryValue = DLL->Split(reg, splitNode);
            if (newRegistryValue == nullptr)
                continue;
            newRegistryValue->itemCount = reg->itemCount - reg->itemCount / 2;
            reg->itemCount = reg->itemCount / 2;
            splits++;
            if (inRun) runSplits++;
        }
    }
    lastPassClean = splits == splitsBefore; // settle: a pass with 0 Splits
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
            results << opNames[r.op] << " " << r.ms << " " << r.epoch << " " << -1 << "\n";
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
    Setup<KEYTYPE>(1, 0);
    serverAsClients = &noPeers;
    DLL = new DistributedLinkedList<KEYTYPE>();
    Parameters params = getParameters();
    std::thread background([&]() {
        while (!stopBackground.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            bool afterLoad = loadDone.load(); // settle: only a pass that started after the load counts
            backgroundPass(params.sublist_split_threshold);
            if (afterLoad && lastPassClean)
                settled = true;
        }
        backgroundDone = true;
    });

    runPhase("load", "ycsb_load.txt", "load", numThreads);
    { // settle (final round): wait for one clean background pass after the load, at most 30 s
        loadDone = true;
        auto t0 = std::chrono::steady_clock::now();
        while (!settled.load() && std::chrono::steady_clock::now() - t0 < std::chrono::seconds(30))
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        double sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
        cout << "LIBRARY settle seconds " << sec << " capped " << (settled.load() ? 0 : 1) << endl;
    }
    runPhaseOn = true; // run-phase statistics
    runPhase("run", "ycsb_run.txt", "experiment", numThreads);
    runPhaseOn = false;
    stopBackground = true;
    // The background thread may never return (a Split waiting on counters that no longer add
    // up, TODO-P1 / TODO-R2): report it and exit instead of waiting forever
    bool hung = true;
    for (int i = 0; i < 100 && hung; i++) {
        if (backgroundDone.load()) hung = false;
        else std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if (hung)
        cout << "LIBRARY background_hang splitCheckCount " << DLL->splitCheckCount << endl;
    else
        background.join();
    uint64_t liveSize = 0;
    static RegistryValues<int64_t>* finalSS[MAX_SUBLISTS];
    DLL->GetRegistry()->getSS(finalSS);
    for (int i = 0; finalSS[i] != nullptr; i++) {
        Item<int64_t>* properCurr = getProperItemAddress(loadNext(getProperItemAddress(finalSS[i]->subhead.load())));
        while (properCurr->key != ST_KEY) {
            if (!isMarkedRef(loadNext(properCurr)))
                liveSize++;
            properCurr = getProperItemAddress(loadNext(properCurr));
        }
    }
    cout << "LIBRARY size " << liveSize << endl;
    cout << "LIBRARY d9 run_passes " << runPasses.load() << " run_walks_per_pass " << (runPasses.load() ? (double) runWalks.load() / runPasses.load() : 0)
         << " run_phase1_ms_per_pass " << (runPasses.load() ? runPhase1Ns.load() / 1e6 / runPasses.load() : 0) << " run_splits " << runSplits.load() << endl;
    cout << "LIBRARY splits " << splits << " sublists " << DLL->GetRegistry()->getSize() << endl;
    if (hung)
        std::_Exit(3);
    return 0;
}
