// Library mode for comparison E1 (SOL baseline spec 2.4): the list is used directly by N
// threads, with no network (one server, SERVERID 0, S = 1, so Split sends no RPCs). As in the
// DiLi paper's library mode, a background thread runs Phase 0 (D8 F1+ index fill), the balancer's Phase 1 (count) and
// Phase 2 (Split) every 100 ms with sublist_split_threshold from ../../parameters.
// Same workload files and line split as v1's YCSB client:
//   ./libraryRun <numThreads>     run from <project>/cmake/build, reads ycsb_load.txt, ycsb_run.txt
// The load phase runs ycsb_load.txt, then the run phase ycsb_run.txt; thread t executes the
// lines with lineNo % numThreads == t (INSERT = Insert, UPDATE = Remove, else Lookup, as in
// client/client_exp2.cpp). Each operation is timed into v1's client result format:
// results/load/ and results/experiment/results_<epoch>client_<t>.txt. One summary line per
// phase goes to stdout: "LIBRARY <phase> threads <n> ops <ops> seconds <s> throughput <ops/s>".
#define KEYTYPE uint64_t
#define CLIENTKEY(k) so(k) // D4, as the client handlers do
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
#include "../harness/h2/Counters.hpp"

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
// Final-day test aid (DILI_BACKLOG_LOG=1; print-only, no effect on the list or on the background thread's decisions): one
// BACKLOG line per background pass, written as one complete line per write to backlog_log.txt (as commit 4e6815d's check lines)
static const bool backlogLog = getenv("DILI_BACKLOG_LOG") != nullptr;
static const auto processStart = std::chrono::steady_clock::now();
static void writeBacklogLine(const std::string& line)
{
    static std::ofstream f("backlog_log.txt", std::ios::app);
    f << line << '\n' << std::flush;
}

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

/// @brief Phase 1 walk of server_exp2.cpp: the unmarked regular items of a local sublist
uint64_t countLive(RegistryValues<uint64_t>* reg)
{
    uint64_t slSize = 0;
    Item<uint64_t>* properCurr = getProperItemAddress(loadNext(getProperItemAddress(reg->subhead.load())));
    while (properCurr->kind != Kind::ST) {
        if (properCurr->kind == Kind::REG && !isMarkedRef(loadNext(properCurr))) // D8: dummies are not counted
            slSize++;
        properCurr = getProperItemAddress(loadNext(properCurr));
    }
    return slSize;
}

// Pilot statistics (driver only): time in Phase 1, number and total time of Splits
static std::atomic<uint64_t> phase1Ns{0}, splitNs{0}, passes{0};
static std::atomic<uint64_t> phase0Ns{0}, phase0Calls{0}; // D8 F1+: time in Phase 0 and its fillIndex calls
// D9: run-phase statistics (driver only): passes, walks, Phase-1 time and Splits while the run phase is on
static std::atomic<bool> runPhaseOn{false};
static std::atomic<uint64_t> runPasses{0}, runWalks{0}, runPhase1Ns{0}, runSplits{0};
// Settle (final round, E1 method): after the load, the run waits until a background pass that started after the load completes
// with 0 Splits and 0 fillIndex calls (cap 30 s)
static std::atomic<bool> loadDone{false}, settled{false};
static bool lastPassClean = false; // background thread only

/// @brief Phase 1 (count) and Phase 2 (dyadic Split, recount) of server_exp2.cpp's background thread
void backgroundPass(uint64_t threshold)
{
    Registry<uint64_t>* registry = DLL->GetRegistry();
    uint64_t splitsBefore = splits;
    auto p0 = std::chrono::steady_clock::now(); // D8 F1+: Phase 0
    int fills = DLL->Phase0();
    phase0Calls += fills;
    phase0Ns += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - p0).count();
    auto p1 = std::chrono::steady_clock::now();
    uint64_t walks = 0;
    uint64_t blEntries = 0, blOver = 0, blOver2 = 0; int64_t blMax = 0; // BACKLOG (print-only)
    uint64_t h2Keys = 0, h2Sublists = 0;
    registry->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) { // D9: walk only the sublists that may cross the threshold
        bool walked = DLL->Phase1Count(reg, (int64_t) threshold, 0);
        walks += walked ? 1 : 0;
        h2Sublists++;
        h2Keys += reg->itemCount;
        if (backlogLog) { // best-known count: the walked count, else D9's bound itemCount + start delta (counter re-read here)
            std::atomic<int64_t>* sc = reg->startCount.load();
            int64_t now = sc->load();
            if (now < 0) return;
            int64_t best = (int64_t) reg->itemCount + (walked || sc != reg->lastCountPtr ? 0 : now - reg->lastCountSc);
            blEntries++;
            if (best > (int64_t) threshold) blOver++;
            if (best > 2 * (int64_t) threshold) blOver2++;
            if (best > blMax) blMax = best;
        }
    });
    uint64_t p1Ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - p1).count();
    phase1Ns += p1Ns;
    passes++;
    bool inRun = runPhaseOn.load();
    if (inRun) { runPasses++; runWalks += walks; runPhase1Ns += p1Ns; }
    registry->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) {
        while (reg->itemCount > threshold && reg->depth.load() < 64 - BUCKET_BITS) {
            auto s0 = std::chrono::steady_clock::now();
            RegistryValues<uint64_t>* newRegistryValue = DLL->Split(reg);
            if (newRegistryValue == nullptr)
                continue;
            newRegistryValue->itemCount = countLive(newRegistryValue);
            reg->itemCount = countLive(reg);
            splitNs += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - s0).count();
            splits++;
            if (inRun) runSplits++;
            if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
                g_h2Counters.splitsCompleted.fetch_add(1, std::memory_order_relaxed);
                h2Sublists++;
            }
        }
    });
    if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
        g_h2Counters.keys.store(h2Keys, std::memory_order_relaxed);
        g_h2Counters.sublists.store(h2Sublists, std::memory_order_relaxed);
    }
    lastPassClean = fills == 0 && splits == splitsBefore; // settle: a pass with 0 fillIndex calls and 0 Splits
    if (backlogLog) {
        auto end = std::chrono::steady_clock::now();
        std::ostringstream line;
        line << "BACKLOG t_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(end - processStart).count()
             << " entries=" << blEntries << " over_theta=" << blOver << " over_2theta=" << blOver2 << " max_count=" << blMax
             << " splits_this_pass=" << (splits - splitsBefore)
             << " pass_ms=" << std::chrono::duration<double, std::milli>(end - p0).count()
             << " run=" << (inRun ? 1 : 0);
        writeBacklogLine(line.str());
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
        cout << "Usage: " << argv[0] << " <numThreads> [--counters <csv_path>]" << endl;
        return 1;
    }
    int numThreads = atoi(argv[1]);
    std::string countersPath;
    for (int i = 2; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--counters" && i + 1 < argc) {
            countersPath = argv[++i];
        } else if (arg.rfind("--counters=", 0) == 0) {
            countersPath = arg.substr(11);
        }
    }
    H2CounterSampler h2Sampler;
    if (!countersPath.empty())
        h2Sampler.start(countersPath);
    Setup<KEYTYPE>(1, 0);
    serverAsClients = &noPeers;
    BUCKET_BITS = getParameters().bucket_bits; // D8: before the list creates its first bucket index
    BUCKET_LOAD = getParameters().bucket_load;
    DLL = new DistributedLinkedList<KEYTYPE>();
    Parameters params = getParameters();
    std::thread background([&]() {
        while (!stopBackground.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            auto bgT0 = std::chrono::steady_clock::now();
            bool afterLoad = loadDone.load(); // settle: only a pass that started after the load counts
            backgroundPass(params.sublist_split_threshold);
            if (afterLoad && lastPassClean)
                settled = true;
            if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
                auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - bgT0).count();
                if (ns > 0) g_h2Counters.bgActiveNs.fetch_add((uint64_t)ns, std::memory_order_relaxed);
            }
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
    runPhaseOn = true; // D9 statistics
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
    DLL->GetRegistry()->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) { liveSize += countLive(reg); });
    cout << "LIBRARY size " << liveSize << endl;
    if (backlogLog && !hung) { // final-day test aid: items per non-empty bucket, read-only walk after the run timer stopped
        uint64_t sublists = 0, buckets = 0, nonEmpty = 0, items = 0, maxItems = 0;
        DLL->GetRegistry()->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) {
            sublists++;
            uint64_t inBucket = 0;
            auto close = [&]() { buckets++; if (inBucket) { nonEmpty++; items += inBucket; if (inBucket > maxItems) maxItems = inBucket; } inBucket = 0; };
            Item<uint64_t>* p = getProperItemAddress(loadNext(getProperItemAddress(reg->subhead.load())));
            while (p->kind != Kind::ST) {
                if (p->kind == Kind::DUMMY) close();
                else if (p->kind == Kind::REG && !isMarkedRef(loadNext(p))) inBucket++;
                p = getProperItemAddress(loadNext(p));
            }
            close();
        });
        std::ostringstream line;
        line << "BUCKETS sublists=" << sublists << " buckets=" << buckets << " nonempty=" << nonEmpty << " items=" << items
             << " mean_per_nonempty=" << (nonEmpty ? (double) items / nonEmpty : 0) << " max=" << maxItems;
        cout << "LIBRARY " << line.str() << endl;
        writeBacklogLine(line.str());
    }
    cout << "LIBRARY background passes " << passes.load() << " phase1_ms_total " << phase1Ns.load() / 1e6 << " phase1_ms_per_pass " << (passes.load() ? phase1Ns.load() / 1e6 / passes.load() : 0)
         << " split_ms_total " << splitNs.load() / 1e6 << " split_ms_mean " << (splits ? splitNs.load() / 1e6 / splits : 0)
         << " phase0_ms_total " << phase0Ns.load() / 1e6 << " phase0_fillindex_calls " << phase0Calls.load() << endl; // D8 F1+
    cout << "LIBRARY d9 run_passes " << runPasses.load() << " run_walks_per_pass " << (runPasses.load() ? (double) runWalks.load() / runPasses.load() : 0)
         << " run_phase1_ms_per_pass " << (runPasses.load() ? runPhase1Ns.load() / 1e6 / runPasses.load() : 0) << " run_splits " << runSplits.load() << endl;
    cout << "LIBRARY splits " << splits << " sublists " << DLL->GetRegistry()->getSize() << " depth " << DLL->GetRegistry()->getDirectoryDepth() << endl;
    if (hung)
        std::_Exit(3);
    h2Sampler.stop();
    return 0;
}
