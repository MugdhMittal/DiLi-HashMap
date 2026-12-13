// DiLi-SO Section 11 tests, in-process on one server (SERVERID 0, S = 1), so Split and Merge
// send no RPCs. Built with DLL_FAULT_INJECTION for the test hooks. Keys inside the list are
// so-keys (D4). Run from tests/build (Setup reads constants.txt from the working directory):
//   ./unit_tests [all|f1|f1plus|d9|c1|c6|split|merge|so|directory|d1|class|halve|r4|r8|r7|r2|r3|r6|r1|r1reroute|hp|d6|d8|d8parent|d1off|d8noguard|d8hops]
//   r3: regression test of the deviations doc, Section 4 (fails before FIX-R3, passes after); run alone, it uses two servers
//   r4: regression test of the deviations doc, Section 10 (fails before FIX-R4, passes after)
//   r2: regression test of the deviations doc, Section 7 (fails before FIX-R2, passes after)
//   r7, r8: regression tests of the deviations doc, Section 8 (fail before FIX-R7 / FIX-R8, pass after)
//
//   companion tests 2, 3, 4 (+4b), 6 (6a-6c), with [lo, hi] classes
//   8 so(), 9 directory model, 10 D1 race (+ negative variant), 11 class invariant after load,
//   12 merge and halve
//
// Check results are either FAIL (unexplained) or KNOWN (TODO-Rn): a violation of the kind an
// open issue predicts, reported as evidence and not fixed. Variants 4b, 6c and 11 remove the
// interleaving behind TODO-R4 (two inserts into the same gap), so they must be clean of it.
#include "../DistributedLinkedList.hpp"

#include <thread>
#include <mutex>
#include <random>
#include <set>
#include <map>
#include <vector>
#include <functional>
#include <chrono>
#include <cstring>
#include <grpcpp/grpcpp.h>

using std::cout;
using std::endl;
using Key = uint64_t;
using DLL = DistributedLinkedList<Key>;
using ItemRef = Item<Key>*;
using Entry = RegistryValues<Key>;
const Key KMAX = std::numeric_limits<uint64_t>::max();
const Key HALF = Key(1) << 63;

static std::vector<DLL_AM_SERVERClient> noPeers;
static int failures = 0;
static std::map<std::string, int> known; // TODO id -> checks attributed to it

static void check(bool ok, const std::string& todo, const std::string& msg)
{
  if (ok) return;
  if (todo.empty()) { failures++; cout << "  FAIL: " << msg << endl; }
  else { known[todo]++; cout << "  KNOWN (" << todo << "): " << msg << endl; }
}
#define EXPECT(cond, msg) do { std::ostringstream o_; o_ << msg; check((cond), "", o_.str()); } while (0)

static ItemRef proper(ItemRef r) { return getProperItemAddress(r); }
static bool isSTItem(ItemRef p) { return p->kind == Kind::ST; }
static bool stuckThread = false; // a test left a thread spinning: exit without joining it

static bool waitFor(std::function<bool()> done, int ms)
{
  for (int i = 0; i < ms; i++) {
    if (done()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return done();
}
static Key classSize(int depth) { return depth == 0 ? 0 : (Key(1) << (64 - depth)); } // 0 = 2^64

/// @brief Local entries of the registry, in key order
static std::vector<Entry*> entries(DLL& list)
{
  static Entry* ss[MAX_SUBLISTS];
  list.GetRegistry()->getSS(ss);
  std::vector<Entry*> out;
  for (int i = 0; ss[i] != nullptr; i++) out.push_back(ss[i]);
  return out;
}

/// @brief Diagnostics for the drift check: the background operations that touched each entry
struct OpRecord { std::string last; bool split = false, merge = false; bool retired = false; };
static std::map<Entry*, OpRecord> opLog; // written only by the single background thread
static std::mutex currentOpMutex;
static std::string currentOp; // the Split / Merge the background thread is inside, "" if none
static void setCurrentOp(const std::string& op) { std::lock_guard<std::mutex> g(currentOpMutex); currentOp = op; }
static std::string classStr(Key lo, Key hi, int depth)
{
  std::ostringstream o; o << "[" << lo << ", " << hi << "] depth " << depth; return o.str();
}

struct WalkStats {
  long order = 0, range = 0, shape = 0, nonReg = 0, subtail = 0, stBound = 0, stLink = 0, adjacent = 0;
  long foreignCounters = 0, offset = 0, sublists = 0, items = 0;
  std::set<Key> live;
  std::vector<Entry*> offsetBad; // entries failing the drift check (diagnostics)
  std::vector<std::string> examples;
  void note(long& c, const std::string& e) { if (c++ < 3) examples.push_back(e); }
};

/// @brief Walks every sublist: test 4's invariants with [lo, hi] classes, and test 11's
/// @brief class invariant (every item in [lo, hi], ST.keyMax == hi for non-transparent STs)
static WalkStats walk(DLL& list)
{
  WalkStats w;
  std::vector<Entry*> es = entries(list);
  w.sublists = es.size();
  for (size_t i = 0; i < es.size(); i++) {
    Entry* e = es[i];
    Key lo = e->key_min, hi = e->key_max.load();
    int depth = e->depth.load();
    std::string where = "sublist " + std::to_string(i) + " [" + std::to_string(lo) + ", " + std::to_string(hi) + "] depth " + std::to_string(depth);
    Key expectLo = i == 0 ? 0 : es[i - 1]->key_max.load() + 1;
    if (lo != expectLo || (i + 1 == es.size() && hi != KMAX)) w.note(w.adjacent, where + ": entries do not partition [0, 2^64)");
    Key size = classSize(depth);
    if (hi - lo + 1 != size || (size != 0 && lo % size != 0)) w.note(w.shape, where + ": not a dyadic class of its depth");
    ItemRef sh = proper(e->subhead.load());
    ItemRef p = proper(loadNext(sh));
    bool first = true;
    Key last = 0;
    int lastRank = 0;
    while (!isSTItem(p)) {
      w.items++;
      if (p->kind != Kind::REG && p->kind != Kind::DUMMY) w.note(w.nonReg, where + ": a non-regular item inside the sublist");
      if (!first && (p->key < last || (p->key == last && rankOf(p->kind) <= lastRank))) // D8: (so-key, rank), strictly increasing
        w.note(w.order, where + ": " + std::to_string(last) + " then " + std::to_string(p->key));
      if (p->key < lo || p->key > hi)
        w.note(w.range, where + ": key " + std::to_string(p->key));
      if (p->startCount.load() != sh->startCount.load() || p->endCount.load() != sh->endCount.load())
        w.note(w.foreignCounters, where + ": item " + std::to_string(p->key) + " points at another sublist's counters");
      if (p->kind == Kind::REG && !isMarkedRef(loadNext(p))) w.live.insert(p->key);
      first = false;
      last = p->key;
      lastRank = rankOf(p->kind);
      p = proper(loadNext(p));
    }
    if (getItemRef(p) != getUnmarkedRef(e->subtail.load())) w.note(w.subtail, where + ": first ST is not the entry's subtail");
    if (p->transparent.load() || p->keyMax.load() != hi)
      w.note(w.stBound, where + ": ST bound " + std::to_string(p->keyMax.load()) + (p->transparent.load() ? " (transparent)" : ""));
    if (i + 1 < es.size() && getUnmarkedRef(loadNext(p)) != es[i + 1]->subhead.load())
      w.note(w.stLink, where + ": ST does not link to the next subhead");
    int64_t st = e->startCount.load()->load(), en = e->endCount.load()->load();
    if (st - en != e->offset.load()) {
      w.note(w.offset, where + ": stCt - endCt = " + std::to_string(st - en) + ", offset " + std::to_string(e->offset.load()));
      w.offsetBad.push_back(e);
    }
  }
  return w;
}

static void reportWalk(const WalkStats& w, const std::string& label, const std::string& orderTodo)
{
  cout << "  " << label << ": " << w.sublists << " sublists, " << w.items << " items, " << w.live.size() << " live" << endl;
  for (auto& e : w.examples) cout << "    e.g. " << e << endl;
  check(w.order == 0, orderTodo, label + ": " + std::to_string(w.order) + " keys out of order within a sublist");
  check(w.range == 0, orderTodo, label + ": " + std::to_string(w.range) + " keys outside their class [lo, hi]");
  long structure = w.shape + w.nonReg + w.subtail + w.stBound + w.stLink + w.adjacent;
  check(structure == 0, "", label + ": sublist / class structure broken (" + std::to_string(structure) + ")");
  check(w.foreignCounters == 0, "TODO-R2", label + ": " + std::to_string(w.foreignCounters) + " items keep another half's counter pointers");
  check(w.offset == 0, w.foreignCounters ? "TODO-R2" : "", label + ": " + std::to_string(w.offset) + " entries with stCt - endCt != offset");
}

static uint64_t countLive(Entry* reg)
{
  uint64_t n = 0;
  ItemRef p = proper(loadNext(proper(reg->subhead.load())));
  while (!isSTItem(p)) {
    if (p->kind == Kind::REG && !isMarkedRef(loadNext(p))) n++; // D8: dummies are not counted
    p = proper(loadNext(p));
  }
  return n;
}

/// @brief Phase 1 + Phase 2 of server_exp2.cpp (DiLi-SO), on one list
static int splitPass(DLL& list, uint64_t threshold)
{
  int splits = 0;
  for (Entry* reg : entries(list)) reg->itemCount = countLive(reg); // Phase 1
  list.GetRegistry()->forEachLocalEntry([&](Entry* reg) {         // Phase 2
    while (reg->itemCount > threshold && reg->depth.load() < 64 - BUCKET_BITS) { // D8
      std::string parent = classStr(reg->key_min, reg->key_max.load(), reg->depth.load());
      setCurrentOp("Split of " + parent);
      Entry* ne = list.Split(reg);
      setCurrentOp("");
      if (ne == nullptr) continue;
      opLog[reg].last = "Split of " + parent + " (kept the left half; right half " + classStr(ne->key_min, ne->key_max.load(), ne->depth.load()) + ")";
      opLog[reg].split = true;
      opLog[ne].last = "Split of " + parent + " (created as the right half)";
      opLog[ne].split = true;
      ne->itemCount = countLive(ne);
      reg->itemCount = countLive(reg);
      splits++;
    }
  });
  return splits;
}

/// @brief Phase 2b of server_exp2.cpp (DiLi-SO)
static int mergePass(DLL& list, uint64_t threshold)
{
  int merges = 0;
  Registry<Key>* registry = list.GetRegistry();
  registry->forEachLocalEntry([&](Entry* reg) {
    Entry* buddy = registry->buddyOf(reg);
    if (buddy != nullptr && reg->key_min < buddy->key_min && reg->itemCount + buddy->itemCount < threshold) {
      std::string l = classStr(reg->key_min, reg->key_max.load(), reg->depth.load());
      std::string r = classStr(buddy->key_min, buddy->key_max.load(), buddy->depth.load());
      setCurrentOp("Merge of " + l + " + " + r);
      list.Merge(reg, buddy);
      setCurrentOp("");
      opLog[reg].last = "Merge of " + l + " + " + r + " (survived as L)";
      opLog[reg].merge = true;
      opLog[buddy].last = "Merge of " + l + " + " + r + " (retired as R)";
      opLog[buddy].merge = true;
      opLog[buddy].retired = true;
      reg->itemCount += buddy->itemCount;
      merges++;
    }
  });
  return merges;
}

static void markItem(ItemRef p)
{
  while (true) {
    ItemRef nx = loadNext(p);
    if (p->next.compare_exchange_strong(nx, getMarkedRef(nx))) return;
  }
}

static ItemRef findRef(DLL& list, Key key)
{
  ItemRef left = nullptr;
  return list.LookupSublist(key, list.GetRegistry()->getByKey(key)->subhead.load(), left);
}

// ---------------------------------------------------------------- test 2
static void testC1()
{
  cout << "[test 2] C1 regression: SH -> a(marked) -> b -> ST, a's delink fails once, Find(b)" << endl;
  DLL list;
  list.Insert(100);
  list.Insert(200);
  ItemRef a = findRef(list, 100);
  ItemRef sh = list.GetRegistry()->getByKey(100)->subhead.load();
  markItem(proper(a));
  list.failDelinks = 1;
  OPN_RESPONSE r = list.Lookup(200);
  EXPECT(r == OPN_RESPONSE_SUCCESS, "Find(b) after a failed delink returned " << r);
  EXPECT(list.failDelinks == 0, "the delink fault was not consumed");
  EXPECT(getUnmarkedRef(loadNext(proper(sh))) != getUnmarkedRef(a), "a was not delinked by the retry");
  EXPECT(list.Lookup(100) == OPN_RESPONSE_FAILED, "deleted a is visible");
  reportWalk(walk(list), "C1", "");
}

// ---------------------------------------------------------------- test 3
static void testC6()
{
  cout << "[test 3] C6 regression: left marked between Search and the insert CAS" << endl;
  DLL list;
  list.Insert(100);
  ItemRef left = proper(findRef(list, 100));
  int fired = 0;
  list.afterInsertSearch = [&](ItemRef leftNode) {
    if (fired == 0 && leftNode == left) { fired++; markItem(leftNode); }
  };
  OPN_RESPONSE r = list.Insert(150);
  list.afterInsertSearch = nullptr;
  EXPECT(fired == 1, "the hook did not fire on left");
  EXPECT(r == OPN_RESPONSE_SUCCESS, "Insert(150) returned " << r);
  EXPECT(isMarkedRef(left->next.load()), "left (100) was un-deleted: its mark was cleared");
  EXPECT(list.Lookup(100) == OPN_RESPONSE_FAILED, "deleted key 100 is visible");
  EXPECT(list.Lookup(150) == OPN_RESPONSE_SUCCESS, "inserted key 150 is not found");
  int copies = 0;
  ItemRef p = proper(loadNext(proper(list.GetRegistry()->getByKey(150)->subhead.load())));
  while (!isSTItem(p)) {
    if (p->key == 150 && !isMarkedRef(loadNext(p))) copies++;
    p = proper(loadNext(p));
  }
  EXPECT(copies == 1, "key 150 present " << copies << " times");
  reportWalk(walk(list), "C6", "");
}

// ---------------------------------------------------------------- tests 4, 4b, 11
/// @param fenced false: the spec's test 4 (client keys of all threads interleave after so()).
/// @param fenced true: each thread owns a contiguous so-key range fenced by permanent keys,
/// @param fenced so no two threads ever insert into the same gap (no TODO-R4).
/// @param mergeThreshold > 0: the background thread also runs Phase 2b (test 11)
/// @param insertPct, insertPct2: insert share of the first and second half of the operations
/// @param mode 0: as specified; 1: Splits only (no Merge); 2: Merges only once every worker has
/// @param mode finished the insert-heavy first half (Splits only before that)
static void concurrentLoad(const std::string& label, bool fenced, uint64_t mergeThreshold, int insertPct, int insertPct2, int mode = 0)
{
  const int THREADS = 8, OPS = 40000;
  const Key PER_THREAD = 25000;
  const Key RANGE = Key(1) << 61, STEP = (RANGE - 2) / PER_THREAD;
  DLL& list = *new DLL(); // freed at the end unless the background thread is stuck on it
  if (fenced) {
    for (int t = 0; t < THREADS; t++) list.Insert(t * RANGE); // fences, never removed
    list.Insert(KMAX);
  }
  std::atomic<bool> stop{false};
  std::vector<std::set<Key>> oracle(THREADS);
  std::atomic<long> mismatches{0};
  std::atomic<int> merges{0};
  std::atomic<int> setupDone{0}; // workers past the first half (mode 2)
  const bool merging = mergeThreshold && mode != 1; // mode 1 keeps the workload, never merges
  opLog.clear();
  std::vector<std::thread> workers;
  for (int t = 0; t < THREADS; t++) {
    workers.emplace_back([&, t]() {
      std::mt19937_64 rng(1234 + t);
      int i = 0;
      auto pick = [&]() -> Key {
        // test 11, second half: concentrate on 1/8 of the range so its classes empty and merge
        if (fenced && mergeThreshold && i >= OPS / 2) return t * RANGE + 1 + (rng() % (PER_THREAD / 8)) * STEP;
        if (fenced) return t * RANGE + 1 + (rng() % PER_THREAD) * STEP;
        return so((int64_t)((rng() % PER_THREAD) * THREADS + t + 1)); // client key -> so-key
      };
      auto started = std::chrono::steady_clock::now();
      // test 11: keep the concentrated load running until 20 merges happened (at most 20 s)
      auto more = [&]() {
        return merging && merges.load() < 20 && std::chrono::steady_clock::now() - started < std::chrono::seconds(20);
      };
      for (i = 0; i < OPS || more(); i++) {
        if (i == OPS / 2) setupDone++;
        Key k = pick();
        bool ins = (int)(rng() % 100) < (i < OPS / 2 ? insertPct : insertPct2);
        bool had = oracle[t].count(k) > 0;
        bool ok = (ins ? list.Insert(k) : list.Remove(k)) == OPN_RESPONSE_SUCCESS;
        if (ins) { if (ok != !had) mismatches++; if (ok) oracle[t].insert(k); }
        else     { if (ok != had) mismatches++; if (ok) oracle[t].erase(k); }
        if (i % 5 == 0) {
          Key q = pick();
          if ((list.Lookup(q) == OPN_RESPONSE_SUCCESS) != (oracle[t].count(q) > 0)) mismatches++;
        }
      }
    });
  }
  int splits = 0, passes = 0;
  std::atomic<bool> backgroundExited{false};
  std::thread background([&]() {
    while (!stop.load()) {
      bool setup = setupDone.load() < THREADS;
      if (mode != 2 || setup) splits += splitPass(list, 50);
      else for (Entry* reg : entries(list)) reg->itemCount = countLive(reg); // mode 2: Phase 1 count only
      if (merging && (mode != 2 || !setup)) merges += mergePass(list, mergeThreshold);
      passes++;
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    backgroundExited = true;
  });
  for (auto& w : workers) w.join();
  stop = true;
  // Diagnostics: a Split / Merge that never returns would block the join forever
  bool backgroundHung = !waitFor([&]() { return backgroundExited.load(); }, 10000);
  if (backgroundHung) {
    std::lock_guard<std::mutex> g(currentOpMutex);
    cout << "  BACKGROUND HANG: the background thread is still inside: " << (currentOp.empty() ? "(between operations)" : currentOp) << endl;
  }
  if (backgroundHung) { background.detach(); stuckThread = true; }
  else background.join();

  std::set<Key> expected;
  for (auto& s : oracle) expected.insert(s.begin(), s.end());
  if (fenced) { for (int t = 0; t < THREADS; t++) expected.insert(t * RANGE); expected.insert(KMAX); }
  WalkStats w = walk(list);
  long notFound = 0;
  for (Key k : expected) if (list.Lookup(k) != OPN_RESPONSE_SUCCESS) notFound++;
  cout << "  splits: " << splits << ", merges: " << merges.load() << " in " << passes << " background passes; directory depth d = "
       << list.GetRegistry()->getDirectoryDepth() << endl;
  EXPECT(splits > 0, "no split happened");
  if (merging) EXPECT(merges.load() > 0, "no merge happened");
  // Lost inserts with merges running: TODO-R1 (an insert crossing the transparent middle ST)
  std::string resultTodo = !fenced ? "TODO-R4" : (merges.load() > 0 ? "TODO-R1" : "");
  reportWalk(w, "test " + label, fenced ? "" : "TODO-R4");
  for (Entry* e : w.offsetBad) { // diagnostics for the drift check
    Key lo = e->key_min, hi = e->key_max.load();
    int64_t st = e->startCount.load()->load(), en = e->endCount.load()->load(), off = e->offset.load();
    bool live = list.GetRegistry()->getByKey(lo) == e;
    OpRecord& r = opLog[e];
    cout << "  DRIFT entry " << classStr(lo, hi, e->depth.load()) << ": " << (live ? "live" : "retired")
         << " in the directory; stCt " << st << ", endCt " << en << ", offset " << off
         << ", stCt - endCt - offset = " << (st - en - off) << "; touched by "
         << (r.split && r.merge ? "Split and Merge" : r.split ? "Split" : r.merge ? "Merge" : "no background operation")
         << "; last: " << (r.last.empty() ? "-" : r.last) << endl;
  }
  check(mismatches.load() == 0, resultTodo, std::to_string(mismatches.load()) + " operation results disagree with the per-thread oracle");
  check(notFound == 0, resultTodo, std::to_string(notFound) + " live oracle keys not found by Find");
  check(w.live == expected, resultTodo, "walked live keys (" + std::to_string(w.live.size())
    + ") differ from the oracle (" + std::to_string(expected.size()) + ")");
  if (backgroundHung) EXPECT(false, "the background thread did not return within 10 s of the last client operation");
  else delete &list;
}

// ---------------------------------------------------------------- test 6
/// @brief rounds of Split(L) + Merge(L, R) on the depth-0 class while threads insert keys just
/// @brief above 2^63, i.e. at SH_R. Threads route through the registry or hold SH_R.
static void mergeUnderInserts(const std::string& label, int rounds, int threads)
{
  DLL list;
  for (Key k = 10; k <= 100; k += 10) list.Insert(k);
  list.Insert(KMAX - 5);
  std::atomic<Key> nextKey{HALF + 900000000}; // decreasing: every new key lands right after SH_R
  long ackRegistry = 0, ackStale = 0, lostRegistry = 0, lostStale = 0, duringMerge = 0;
  std::vector<std::pair<Key, bool>> ackedAll;
  for (int round = 0; round < rounds; round++) {
    Entry* L = list.GetRegistry()->getByKey(10);
    Entry* R = list.Split(L);
    if (R == nullptr) { EXPECT(false, "split failed in round " << round); break; }
    ItemRef staleSH = R->subhead.load();
    std::atomic<bool> stop{false}, merging{false};
    std::atomic<int> started{0};
    std::vector<std::vector<std::pair<Key, bool>>> acked(threads);
    std::vector<long> during(threads, 0);
    std::vector<std::thread> ins;
    for (int t = 0; t < threads; t++) {
      ins.emplace_back([&, t]() {
        started++;
        int n = 0;
        int cap = (threads == 1) ? 5000 : 300;
        while (!stop.load() && n < cap) {
          Key k = nextKey.fetch_sub(1);
          bool viaRegistry = (threads == 1) ? (n % 2 == 0) : (t % 2 == 0);
          bool m = merging.load();
          OPN_RESPONSE r = viaRegistry ? list.Insert(k) : list.Insert(k, staleSH);
          if (r == OPN_RESPONSE_SUCCESS) { acked[t].push_back({k, viaRegistry}); if (m) during[t]++; }
          n++;
        }
      });
    }
    while (started.load() < threads) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::microseconds(200));
    merging = true;
    list.Merge(L, R);
    merging = false;
    std::this_thread::sleep_for(std::chrono::microseconds(100));
    stop = true;
    for (auto& th : ins) th.join();
    for (int t = 0; t < threads; t++) {
      duringMerge += during[t];
      ackedAll.insert(ackedAll.end(), acked[t].begin(), acked[t].end());
    }
  }
  WalkStats w = walk(list);
  long sampled = 0, disagree = 0;
  for (size_t i = 0; i < ackedAll.size(); i++) {
    bool found = w.live.count(ackedAll[i].first) > 0;
    if (ackedAll[i].second) { ackRegistry++; if (!found) lostRegistry++; }
    else                    { ackStale++;    if (!found) lostStale++; }
    if (i % 97 == 0) {
      sampled++;
      if ((list.Lookup(ackedAll[i].first) == OPN_RESPONSE_SUCCESS) != found) disagree++;
    }
  }
  EXPECT(w.sublists == 1, "expected 1 sublist at the end, got " << w.sublists);
  EXPECT(list.GetRegistry()->getDirectoryDepth() == 0, "directory depth after the last merge: " << list.GetRegistry()->getDirectoryDepth());
  reportWalk(w, "test " + label, threads > 1 ? "TODO-R4" : "");
  check(disagree == 0, w.order ? "TODO-R4" : "", std::to_string(disagree) + " of " + std::to_string(sampled)
    + " sampled keys: Find disagrees with reachability");
  cout << "  acknowledged inserts: registry-routed " << ackRegistry << " (unreachable " << lostRegistry
       << "), holding SH_R " << ackStale << " (unreachable " << lostStale << "); acknowledged while Merge ran: "
       << duringMerge << endl;
  EXPECT(lostRegistry + lostStale == 0, (lostRegistry + lostStale) << " acknowledged inserts are unreachable after Merge (TODO-R1): registry-routed " << lostRegistry << ", holding SH_R " << lostStale);
}

static void testMerge()
{
  cout << "[test 6a] merge two buddy classes, no concurrent load" << endl;
  {
    DLL list;
    for (Key i = 1; i <= 200; i++) list.Insert(i << 56);
    Entry* L = list.GetRegistry()->getByKey(0);
    Entry* R = list.Split(L);
    EXPECT(R != nullptr, "split failed");
    EXPECT(entries(list).size() == 2 && R->key_min == HALF && L->key_max.load() == HALF - 1, "split did not cut at 2^63");
    EXPECT(list.GetRegistry()->buddyOf(L) == R && list.GetRegistry()->buddyOf(R) == L, "buddyOf");
    reportWalk(walk(list), "6a before merge", "");
    list.Merge(L, R);
    EXPECT(entries(list).size() == 1 && L->depth.load() == 0 && L->key_max.load() == KMAX, "not one depth-0 class after the merge");
    EXPECT(list.GetRegistry()->getDirectoryDepth() == 0, "directory did not halve to d = 0");
    WalkStats w = walk(list);
    reportWalk(w, "6a after merge", "");
    EXPECT(w.live.size() == 200, "live keys after merge: " << w.live.size());
    int notFound = 0;
    for (Key i = 1; i <= 200; i++) if (list.Lookup(i << 56) != OPN_RESPONSE_SUCCESS) notFound++;
    EXPECT(notFound == 0, notFound << " keys not found after merge");
    EXPECT(list.Insert(HALF + 7) == OPN_RESPONSE_SUCCESS && list.Lookup(HALF + 7) == OPN_RESPONSE_SUCCESS, "insert after merge");
  }
  cout << "[test 6b] 300 rounds of split + merge, 4 threads inserting at the right subhead" << endl;
  mergeUnderInserts("6b", 300, 4);
  cout << "[test 6c] 300 rounds of split + merge, 1 thread inserting at the right subhead" << endl;
  mergeUnderInserts("6c", 300, 1);
}

// ---------------------------------------------------------------- test 8
static void testSo()
{
  cout << "[test 8] so(): bijection and class semantics" << endl;
  std::vector<int64_t> edge = {std::numeric_limits<int64_t>::min(), -1, 0, 1, std::numeric_limits<int64_t>::max()};
  for (int64_t k : edge) EXPECT(unso(so(k)) == k, "unso(so(" << k << ")) = " << unso(so(k)));
  EXPECT(so(0) == 0 && so(1) == HALF && so(-1) == KMAX && so(std::numeric_limits<int64_t>::min()) == 1, "so() edge values");
  EXPECT(so(10) == (Key(0x50) << 56), "spec 2's worked example: so(10) is 01010000 in the top byte");
  std::mt19937_64 rng(8);
  long bad = 0, badClass = 0, badSplit = 0;
  for (int i = 0; i < 200000; i++) {
    int64_t k = (int64_t)rng();
    if (unso(so(k)) != k || so(unso((Key)k)) != (Key)k) bad++;
    int l = 1 + rng() % 64;
    Key low = (l == 64) ? KMAX : ((Key(1) << l) - 1);
    int64_t k2 = (int64_t)(((Key)k & low) | (rng() & ~low)); // same low l bits
    if ((so(k) >> (64 - l)) != (so(k2) >> (64 - l))) badClass++;
    int64_t k3 = (int64_t)((Key)k ^ (Key(1) << (rng() % l))); // differs in a low bit
    if ((so(k) >> (64 - l)) == (so(k3) >> (64 - l))) badSplit++;
  }
  EXPECT(bad == 0, bad << " keys fail unso(so(k)) == k");
  EXPECT(badClass == 0, badClass << " key pairs with equal low l bits have different top l so-key bits");
  EXPECT(badSplit == 0, badSplit << " key pairs with different low l bits share the top l so-key bits");
}

// ---------------------------------------------------------------- test 9
struct DirectoryModel {
  Registry<Key> registry;
  std::vector<Entry*> model; // the true partition, by lo
  std::mt19937_64 rng{9};
  long checks = 0, routed = 0;

  Entry* make(Key lo, Key hi, int depth) { return new Entry(nullptr, nullptr, 0, nullptr, nullptr, lo, hi, depth); }

  void checkRouting(const std::string& when)
  {
    checks++;
    auto probe = [&](Key k) {
      routed++;
      Entry* e = registry.getByKey(k);
      if (e == nullptr || k < e->key_min || k > e->key_max.load()) {
        failures++;
        if (failures < 10) cout << "  FAIL: " << when << ": so-key " << k << " routes to an entry not containing it" << endl;
      }
    };
    for (Entry* e : model) {
      Key lo = e->key_min, hi = e->key_max.load();
      probe(lo); probe(hi); probe(lo + (hi - lo) / 2);
      for (int i = 0; i < 8; i++) probe(lo + rng() % (hi - lo + (hi - lo < KMAX ? 1 : 0)));
    }
    for (int i = 0; i < 256; i++) probe(rng());
    int d = registry.getDirectoryDepth();
    for (Entry* e : model)
      if (e->depth.load() > d) { failures++; cout << "  FAIL: " << when << ": entry depth " << e->depth.load() << " > d " << d << endl; }
  }

  Entry* trueBuddy(Entry* e)
  {
    int l = e->depth.load();
    if (l == 0) return nullptr;
    Key siblingLo = e->key_min ^ classSize(l);
    for (Entry* m : model) if (m->key_min == siblingLo && m->depth.load() == l) return m;
    return nullptr;
  }

  void checkFull(const std::string& when, bool afterHalve)
  {
    checkRouting(when);
    // entries partition the space and are dyadic classes
    std::vector<Entry*> walked;
    Key key = 0;
    while (true) {
      Entry* e = registry.getByKey(key);
      walked.push_back(e);
      if (e->key_max.load() == KMAX) break;
      key = e->key_max.load() + 1;
    }
    if (walked != model) { failures++; cout << "  FAIL: " << when << ": the directory's entries differ from the model" << endl; }
    for (size_t i = 0; i < model.size(); i++) {
      Entry* e = model[i];
      Key lo = e->key_min, hi = e->key_max.load(), size = classSize(e->depth.load());
      if ((i == 0 ? 0 : model[i - 1]->key_max.load() + 1) != lo || hi - lo + 1 != size || (size && lo % size)) {
        failures++; cout << "  FAIL: " << when << ": entry [" << lo << ", " << hi << "] breaks Invariant D" << endl;
      }
      if (registry.buddyOf(e) != trueBuddy(e)) { failures++; cout << "  FAIL: " << when << ": buddyOf is not the true sibling" << endl; }
    }
    std::vector<Entry*> visited;
    registry.forEachLocalEntry([&](Entry* e) { visited.push_back(e); });
    if (visited != model) { failures++; cout << "  FAIL: " << when << ": forEachLocalEntry does not visit each entry once" << endl; }
    if (afterHalve) {
      int d = registry.getDirectoryDepth(), maxDepth = 0;
      for (Entry* e : model) maxDepth = std::max(maxDepth, e->depth.load());
      if (d != maxDepth) { failures++; cout << "  FAIL: " << when << ": after tryHalve d = " << d << " but the deepest entry has depth " << maxDepth << endl; }
    }
  }

  void split(size_t i)
  {
    Entry* e = model[i];
    int l = e->depth.load();
    Key cut = e->key_max.load() - (Key(1) << (63 - l));
    Entry* ne = make(cut + 1, e->key_max.load(), l + 1);
    registry.addEntry(ne);                 // ordering rule: addEntry before the left half shrinks
    checkRouting("split, after addEntry");
    e->key_max.store(cut);
    checkRouting("split, after hi shrank");
    e->depth.store(l + 1);
    model.insert(model.begin() + i + 1, ne);
    checkFull("after split", false);
  }

  void merge(size_t i)
  {
    Entry* L = model[i];
    Entry* R = model[i + 1];
    L->key_max.store(R->key_max.load());   // ordering rule: grow before repoint
    checkRouting("merge, after hi grew");
    L->depth.store(L->depth.load() - 1);
    checkRouting("merge, after depth shrank");
    registry.repoint(R, L);
    model.erase(model.begin() + i + 1);
    checkFull("merge, after repoint", false);
    registry.tryHalve();
    checkFull("merge, after tryHalve", true);
  }
};

static void testDirectory()
{
  const int STEPS = 4000, MAX_DEPTH = 14;
  cout << "[test 9] directory model: " << STEPS << " random Split / Merge steps, depth <= " << MAX_DEPTH << endl;
  DirectoryModel m;
  Entry* e0 = m.make(0, KMAX, 0);
  m.registry.addEntry(e0);
  m.model.push_back(e0);
  int failuresBefore = failures;
  m.checkFull("start", true);
  long splits = 0, merges = 0;
  int maxD = 0;
  for (int step = 0; step < STEPS && failures - failuresBefore < 10; step++) {
    std::vector<size_t> canSplit, canMerge;
    for (size_t i = 0; i < m.model.size(); i++) {
      if (m.model[i]->depth.load() < MAX_DEPTH) canSplit.push_back(i);
      Entry* b = m.trueBuddy(m.model[i]);
      if (b && m.model[i]->key_min < b->key_min) canMerge.push_back(i);
    }
    bool doSplit = canMerge.empty() || (!canSplit.empty() && m.rng() % 100 < 55);
    if (doSplit && !canSplit.empty()) { m.split(canSplit[m.rng() % canSplit.size()]); splits++; }
    else if (!canMerge.empty()) { m.merge(canMerge[m.rng() % canMerge.size()]); merges++; }
    maxD = std::max(maxD, m.registry.getDirectoryDepth());
  }
  cout << "  " << splits << " splits, " << merges << " merges, " << m.checks << " routing checks over " << m.routed
       << " probes; max d = " << maxD << ", final entries " << m.model.size() << ", final d = " << m.registry.getDirectoryDepth() << endl;
}

// ---------------------------------------------------------------- test 10
static void testD1(bool withD1, bool disableD1 = false) // disableD1 = true with withD1 = true: the positive assertions with D1 off (must fail)
{
  cout << "[test 10" << (withD1 ? "" : " negative") << "] D1 race: insert x with sItem.key < x <= cutKey between FindCut and the CAS"
       << (withD1 ? "" : ", D1 disabled") << endl;
  DLL list;
  list.Insert(100);
  list.Insert(HALF + 5);
  Entry* e = list.GetRegistry()->getByKey(0);
  // D8: FindCut starts at the dummy of bucket B/2 - 1 = 511, key HALF - 2^54, which is now the last item <= cutKey (sItem).
  // x must lie between that dummy and cutKey for the race
  Key x = HALF - 1000;
  Key sItemWanted = HALF - (Key(1) << (64 - BUCKET_BITS));
  int fired = 0;
  Key sItemKey = 0, seenCut = 0;
  list.disableD1 = !withD1 || disableD1;
  list.afterFindCut = [&](ItemRef sItem, Key cutKey) {
    if (fired++ == 0) { sItemKey = sItem->key; seenCut = cutKey; list.Insert(x); }
  };
  Entry* ne = list.Split(e);
  list.afterFindCut = nullptr;
  list.disableD1 = false;
  EXPECT(fired >= 1 && sItemKey == sItemWanted && seenCut == HALF - 1, "hook: fired " << fired << ", sItem " << sItemKey << ", cutKey " << seenCut);
  EXPECT(ne != nullptr, "split failed");
  bool found = list.Lookup(so(unso(x))) == OPN_RESPONSE_SUCCESS; // Find(unso(x)) as a client sees it
  WalkStats w = walk(list);
  if (withD1) {
    EXPECT(found, "Find(unso(x)) is false");
    EXPECT(list.GetRegistry()->getByKey(x) == e && w.live.count(x), "x is not in the left class");
    reportWalk(w, "test 10", "");
  } else {
    EXPECT(!found, "without D1, Find(unso(x)) should fail but is true");
    EXPECT(w.range == 1, "without D1, x should sit in the right class: " << w.range << " keys outside their class");
    cout << "  without D1: Find(unso(x)) = " << (found ? "true" : "false") << ", keys outside their class: " << w.range << " (expected 1)" << endl;
  }
}

// ---------------------------------------------------------------- test 12
static void testHalve()
{
  cout << "[test 12] merge buddies and halve the directory" << endl;
  DLL list;
  for (Key i = 0; i < 64; i++) list.Insert((i << 58) + 1);
  Registry<Key>* reg = list.GetRegistry();
  Entry* L1 = reg->getByKey(0);
  Entry* R1 = list.Split(L1);  // [0, 2^63-1] and [2^63, max], depth 1
  Entry* R2 = list.Split(R1);  // [2^63, 2^63+2^62-1] and [2^63+2^62, max], depth 2
  EXPECT(R1 && R2 && reg->getDirectoryDepth() == 2, "after two splits d = " << reg->getDirectoryDepth());
  EXPECT(reg->buddyOf(L1) == nullptr, "L1 (depth 1) has no same-depth buddy while R1 is split");
  EXPECT(reg->buddyOf(R1) == R2, "buddyOf(R1)");
  list.Merge(R1, R2);
  EXPECT(R1->depth.load() == 1 && reg->getDirectoryDepth() == 1, "after merging the depth-2 buddies: depth " << R1->depth.load() << ", d = " << reg->getDirectoryDepth());
  list.Merge(L1, R1);
  EXPECT(L1->depth.load() == 0 && reg->getDirectoryDepth() == 0, "after merging the depth-1 buddies: d = " << reg->getDirectoryDepth());
  WalkStats w = walk(list);
  reportWalk(w, "test 12", "");
  EXPECT(w.live.size() == 64, "live keys " << w.live.size());
}

// ---------------------------------------------------------------- deviations doc Section 7


/// @brief Section 7 test 2 (R2): an insert pauses between [125] and [126] while the background
/// @brief thread's Split walk passes left_node. Afterwards every right-half item must hold the right
/// @brief entry's counters. Then a second Split of the right class, with an insert after the new item
/// @brief paused across that Split's walk (the drift step of the deviations doc), must finish within 1 s.
/// @brief so-keys: B = 2^63 + 2^62, so B + 100 i lies in the right half of both dyadic cuts
static void testR2()
{
  const Key B = HALF + (Key(1) << 62);
  cout << "[R2] insert of B+505 (left_node B+500) paused between [125] and [126] while Split([0, max]) walks past B+500" << endl;
  DLL& list = *new DLL(); // never freed: an unfixed run leaves a Split spinning on it
  list.Insert(10);
  list.Insert(20);
  list.Insert(HALF + 7);
  for (Key i = 1; i <= 20; i++) list.Insert(B + 100 * i);
  Entry* L = list.GetRegistry()->getByKey(0);
  ItemRef left500 = proper(findRef(list, B + 500));
  std::thread splitter;
  Entry* R = nullptr;
  int fired = 0;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
    if (fired++ != 0 || leftNode != left500) return;
    std::atomic<int64_t>* before = leftNode->startCount.load();
    splitter = std::thread([&]() { R = list.Split(L); });
    waitFor([&]() { return leftNode->startCount.load() != before; }, 2000); // the walk re-pointed left_node
  };
  EXPECT(list.Insert(B + 505) == OPN_RESPONSE_SUCCESS, "Insert(B+505) failed");
  list.beforeInsertCAS = nullptr;
  splitter.join();
  EXPECT(fired >= 1 && R != nullptr && R->key_min == HALF, "the first Split did not cut at 2^63");
  long stale = 0;
  ItemRef p = proper(loadNext(proper(R->subhead.load())));
  while (!isSTItem(p)) {
    if (p->startCount.load() != R->startCount.load() || p->endCount.load() != R->endCount.load()) {
      stale++;
      cout << "  item B+" << (p->key - B) << " holds another sublist's counter pointers" << endl;
    }
    p = proper(loadNext(p));
  }
  EXPECT(stale == 0, stale << " right-half items do not hold the right entry's counters (TODO-R2)");

  cout << "[R2] second Split([2^63, max]) while an insert of B+506 (left_node B+505) is paused across its walk" << endl;
  ItemRef item505 = proper(findRef(list, B + 505));
  static std::atomic<bool> split2Done;
  split2Done = false;
  std::thread splitter2;
  fired = 0;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
    if (fired++ != 0 || leftNode != item505) return;
    std::atomic<int64_t>* before = leftNode->startCount.load();
    DLL* l = &list;
    Entry* r = R;
    splitter2 = std::thread([l, r]() { l->Split(r); split2Done = true; });
    waitFor([&]() { return leftNode->startCount.load() != before; }, 2000);
  };
  EXPECT(list.Insert(B + 506) == OPN_RESPONSE_SUCCESS, "Insert(B+506) failed");
  list.beforeInsertCAS = nullptr;
  bool finished = waitFor([&]() { return split2Done.load(); }, 1000);
  cout << "  second Split " << (finished ? "finished" : "still spinning after 1 s") << endl;
  EXPECT(finished, "the second Split did not finish within 1 s (counter drift, TODO-R2)");
  if (finished) splitter2.join();
  else { splitter2.detach(); stuckThread = true; return; }

  // The insert's start increment went to the stale counters P of the left sublist and its end
  // increment to the right half's: P is now one start ahead for good (deviations doc Section 3,
  // step 2), so the left sublist's next Split must still finish
  cout << "[R2] Split of the left sublist (counters P)" << endl;
  static std::atomic<bool> split3Done;
  split3Done = false;
  DLL* l = &list;
  Entry* lEntry = L;
  std::thread splitter3([l, lEntry]() { l->Split(lEntry); split3Done = true; });
  bool finished3 = waitFor([&]() { return split3Done.load(); }, 1000);
  cout << "  left Split " << (finished3 ? "finished" : "still spinning after 1 s") << endl;
  EXPECT(finished3, "the left sublist's Split did not finish within 1 s (counter drift, TODO-R2)");
  if (finished3) splitter3.join();
  else { splitter3.detach(); stuckThread = true; }
}

/// @brief Prints every entry's counters; returns how many have stCt - endCt != offset
static long reportOffsets(DLL& list, const std::string& label)
{
  long bad = 0;
  for (Entry* e : entries(list)) {
    int64_t st = e->startCount.load()->load(), en = e->endCount.load()->load(), off = e->offset.load();
    cout << "  " << label << " entry " << classStr(e->key_min, e->key_max.load(), e->depth.load()) << ": stCt " << st << ", endCt " << en << ", offset " << off
         << ", stCt - endCt - offset = " << (st - en - off) << endl;
    if (st - en != off) bad++;
  }
  return bad;
}

/// @brief Deviations doc Section 8 test 1 (R7): Split's offset wait pauses between the new
/// @brief half's start and end reads; in the pause one insert completes on the right half while
/// @brief another insert, paused after its start, is in flight on the left half
static void testR7()
{
  cout << "[R7] Split's wait paused inside its reads; insert Z completes on the right half while insert X is paused after its start on the left half" << endl;
  DLL& list = *new DLL(); // never freed: a failing run may leave a Split spinning on it
  for (Key k = 10; k <= 40; k += 10) list.Insert(k);
  for (Key i = 1; i <= 20; i++) list.Insert(HALF + 100 * i);
  Entry* L = list.GetRegistry()->getByKey(0);
  
  ItemRef leftX = proper(findRef(list, 20));
  static std::atomic<bool> xPaused, xRelease, zDone, splitDone;
  xPaused = false; xRelease = false; zDone = false; splitDone = false;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) { // X: after its start [122], before its CAS
    if (leftNode != leftX) return;
    xPaused = true;
    while (!xRelease.load()) std::this_thread::yield();
  };
  std::thread x([&]() { list.Insert(25); });
  EXPECT(waitFor([&]() { return xPaused.load(); }, 2000), "insert X did not pause");
  int fired = 0;
  list.offsetWaitHook = [&]() {
    if (fired++ != 0) return;
    list.Insert(HALF + 150); // Z: a complete insert on the right half
    zDone = true;
  };
  DLL* l = &list;
  std::thread s([l, L ]() { l->Split(L); splitDone = true; });
  bool exitedEarly = waitFor([&]() { return splitDone.load(); }, 500);
  cout << "  wait " << (exitedEarly ? "EXITED while insert X was still in flight" : "still waiting while insert X is in flight") << endl;
  xRelease = true;
  x.join();
  bool finished = waitFor([&]() { return splitDone.load(); }, 2000);
  list.offsetWaitHook = nullptr;
  list.beforeInsertCAS = nullptr;
  EXPECT(zDone.load(), "insert Z did not run in the pause");
  EXPECT(!exitedEarly, "the wait exited while the paused insert was in flight (TODO-R7)");
  if (!finished) { s.detach(); stuckThread = true; EXPECT(false, "the Split did not finish after insert X completed"); return; }
  s.join();
  long bad = reportOffsets(list, "R7");
  EXPECT(bad == 0, bad << " entries have stCt - endCt != offset (TODO-R7)");
}

/// @brief Deviations doc Section 8 test 2 (R8): an insert pauses between loading its start-counter
/// @brief pointer and its fetch_add at [122]; the whole Split runs in the pause
static void testR8()
{
  cout << "[R8] insert paused between its start-pointer load and fetch_add at [122]; the whole Split runs in the pause" << endl;
  DLL& list = *new DLL();
  for (Key k = 10; k <= 40; k += 10) list.Insert(k);
  for (Key i = 1; i <= 20; i++) list.Insert(HALF + 100 * i);
  Entry* L = list.GetRegistry()->getByKey(0);
  
  ItemRef leftR = proper(findRef(list, HALF + 1000));
  int fired = 0;
  Entry* R = nullptr;
  list.beforeStartIncrement = [&](ItemRef node) {
    if (fired++ != 0 || node != leftR) return;
    DLL* l = &list;
    std::thread s([l, L, &R ]() { R = l->Split(L); });
    s.join(); // the whole Split completes while the insert is paused
  };
  EXPECT(list.Insert(HALF + 1005) == OPN_RESPONSE_SUCCESS, "the insert failed");
  list.beforeStartIncrement = nullptr;
  EXPECT(fired >= 1 && R != nullptr, "the Split did not run in the pause");
  if (R == nullptr) return;
  int64_t dl = L->startCount.load()->load() - L->endCount.load()->load() - L->offset.load();
  int64_t dr = R->startCount.load()->load() - R->endCount.load()->load() - R->offset.load();
  cout << "  drift (stCt - endCt - offset): left entry " << dl << ", right entry " << dr << endl;
  EXPECT(dl == 0 && dr == 0, "counter drift after the Split: left " << dl << ", right " << dr << " (TODO-R8)");
}

/// @brief Deviations doc Section 10 test 1 (R4): insert B pauses between its Search and [109];
/// @brief during the pause a smaller key a is inserted into the same gap
static void testR4()
{
  cout << "[R4] insert B = 60 paused between its Search and [109]; insert A = 30 links into the same gap (10, 100) meanwhile" << endl;
  DLL list;
  list.Insert(10);
  list.Insert(100);
  ItemRef left = proper(findRef(list, 10));
  int fired = 0;
  list.afterInsertSearch = [&](ItemRef leftNode) {
    if (fired++ != 0 || leftNode != left) return;
    list.Insert(30); // a: a smaller key into the same gap, while B is paused
  };
  OPN_RESPONSE rb = list.Insert(60);
  list.afterInsertSearch = nullptr;
  std::ostringstream order;
  bool increasing = true, first = true;
  Key last = 0;
  ItemRef p = proper(loadNext(proper(list.GetRegistry()->getByKey(10)->subhead.load())));
  while (!isSTItem(p)) {
    order << (first ? "" : " -> ") << p->key;
    if (!first && p->key <= last) increasing = false;
    first = false;
    last = p->key;
    p = proper(loadNext(p));
  }
  bool findA = list.Lookup(30) == OPN_RESPONSE_SUCCESS, findB = list.Lookup(60) == OPN_RESPONSE_SUCCESS;
  cout << "  sublist: " << order.str() << "; Find(30) " << (findA ? "true" : "false") << ", Find(60) " << (findB ? "true" : "false") << endl;
  EXPECT(fired >= 1, "the hook did not pause insert B");
  EXPECT(rb == OPN_RESPONSE_SUCCESS, "Insert(60) returned " << rb);
  EXPECT(increasing, "the sublist is not strictly increasing: B was linked before a (TODO-R4)");
  EXPECT(findA, "Find(30) returned false although 30 is linked (TODO-R4)");
  EXPECT(findB, "Find(60) returned false");
}
// ---------------------------------------------------------------- R3
/// @brief FIX-R6 test helper: no item reachable from the sublist's subhead may still hold MOVE_CLAIM
static bool noClaimLeft(ItemRef sh)
{
  for (ItemRef p = proper(loadNext(proper(sh))); ; p = proper(loadNext(p))) {
    if ((uint64_t) p->newLocation.load() == MOVE_CLAIM) return false;
    if (isSTItem(p)) return true;
  }
}

/// @brief Stand-in for server 1: a sync gRPC service that accepts MoveItem / MoveST / RepDelete like
/// @brief the real peer (hands out a remote ref, echoes oldLocation and fromMove, as the fixed handlers do).
class FakePeer : public dll_am::DLL_AM_SERVER::Service
{
public:
  std::atomic<uint64_t> next{0x1000};
  std::mutex m;
  std::map<int64_t, int> received; ///< key -> times copied here (MoveItem) or replicated here (RepInsertAfter)
  grpc::Status RepInsertAfter(grpc::ServerContext*, const dll_am::RepInsertAfterRequest* q, dll_am::RepInsertAfterResponse* r) override
  { { std::lock_guard<std::mutex> g(m); received[q->key()]++; }
    r->set_oldlocation(q->itemoldlocation()); r->set_newlocation(((uint64_t) 1 << SERVEROFFSET) | next.fetch_add(0x100)); return grpc::Status::OK; }
  grpc::Status MoveItem(grpc::ServerContext*, const dll_am::MoveItemRequest* q, dll_am::MoveItemResponse* r) override
  { { std::lock_guard<std::mutex> g(m); received[q->key()]++; }
    r->set_newlocation(((uint64_t) 1 << SERVEROFFSET) | next.fetch_add(0x100)); return grpc::Status::OK; }
  grpc::Status MoveST(grpc::ServerContext*, const dll_am::MoveSTRequest*, dll_am::MoveSTResponse* r) override
  { r->set_newlocation(((uint64_t) 1 << SERVEROFFSET) | next.fetch_add(0x100)); return grpc::Status::OK; }
  grpc::Status RepDelete(grpc::ServerContext*, const dll_am::RepDeleteRequest* q, dll_am::RepDeleteResponse* r) override
  { r->set_oldlocation(q->itemoldlocation()); r->set_frommove(q->frommove()); return grpc::Status::OK; }
};

/// @brief Deviations doc Section 4 (TODO-R3): a Delete hits an item between MoveNext's copy of it and
/// @brief MoveNext's [215] check. The Delete's own replicate and MoveNext's RepDelete are both answered;
/// @brief Move's quiescence CAS [207]-[209] must still complete (start - end == offset).
static void testR3()
{
  cout << "[R3] a Delete lands on item 200 between MoveNext's copy and its [215] check; Move's quiescence CAS must complete" << endl;
  Setup<Key>(2, 0);
  FakePeer peer;
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&peer);
  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  std::vector<DLL_AM_SERVERClient> peers;
  peers.emplace_back("127.0.0.1:" + std::to_string(port)); // index 0: self, never used
  peers.emplace_back("127.0.0.1:" + std::to_string(port)); // index 1: the fake peer
  serverAsClients = &peers;
  {
    DLL list;
    for (Key k : {Key(100), Key(200), Key(300)}) list.Insert(k);
    Entry* entry = list.GetRegistry()->getByKey(100);
    ItemRef sh = entry->subhead.load();
    int fired = 0;
    ItemRef target = proper(findRef(list, 200));
    list.afterMoveCopy = [&](ItemRef copied) {
      if (copied == target && fired++ == 0) list.Remove(200); // the Delete races the copy
    };
    uint64_t before = replicationCount.load();
    int movedItems = 0; (void) movedItems;
    list.MoveItem((ItemRef) (((uint64_t) 1 << SERVEROFFSET) | 0x10), loadNext(proper(sh)), 1);
    list.afterMoveCopy = nullptr;
    EXPECT(fired == 1, "the hook did not fire on item 200");
    // two RepDelete replies are expected: the Delete's own and MoveNext's
    int64_t st = entry->startCount.load()->load(), en = entry->endCount.load()->load(), off = entry->offset.load();
    cout << "  start " << st << ", end " << en << ", offset " << off << ", start - end - offset = " << (st - en - off) << endl;
    bool quiesced = false;
    for (int i = 0; i < 1000 && !quiesced; i++) { // Move's loop [207]-[209], bounded here
      int64_t expect = entry->endCount.load()->load() + entry->offset.load();
      quiesced = entry->startCount.load()->compare_exchange_strong(expect, NEG_INF);
      if (!quiesced) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT(quiesced, "Move's quiescence CAS never succeeds: end was counted twice (TODO-R3)");
    EXPECT(noClaimLeft(sh), "an item still holds MOVE_CLAIM after the Move");
  }
  serverAsClients = &noPeers;
  server->Shutdown();
}

/// @brief Deviations doc Section 11 (TODO-R6): an insert pauses between [125] and [126] while MoveNext
/// @brief copies its left node and reads the successor. The new key must reach the destination exactly once.
static void testR6()
{
  cout << "[R6] insert of 200 paused before its link CAS (left = 100; keys are so-keys) while MoveNext copies 100, 300 and the ST" << endl;
  Setup<Key>(2, 0);
  FakePeer peer;
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&peer);
  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  std::vector<DLL_AM_SERVERClient> peers;
  peers.emplace_back("127.0.0.1:" + std::to_string(port));
  peers.emplace_back("127.0.0.1:" + std::to_string(port));
  serverAsClients = &peers;
  {
    DLL list;
    list.Insert(100);
    list.Insert(300);
    Entry* entry = list.GetRegistry()->getByKey(100);
    ItemRef sh = entry->subhead.load();
    ItemRef left = proper(findRef(list, 100));
    int fired = 0;
    uint64_t before = replicationCount.load();
    list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
      if (leftNode != left || fired++ != 0) return;
      list.MoveItem((ItemRef) (((uint64_t) 1 << SERVEROFFSET) | 0x10), loadNext(proper(sh)), 1); // MoveNext runs to the ST in the pause
    };
    OPN_RESPONSE r = list.Insert(200);
    list.beforeInsertCAS = nullptr;
    EXPECT(fired == 1, "the hook did not fire");
    EXPECT(r == OPN_RESPONSE_SUCCESS, "Insert(200) returned " << r);
    int64_t k = (int64_t) 200;
    waitFor([&]() { std::lock_guard<std::mutex> g(peer.m); return peer.received[k] >= 1; }, 2000);
    std::this_thread::sleep_for(std::chrono::milliseconds(200)); // a duplicate copy would show up by now
    int n; { std::lock_guard<std::mutex> g(peer.m); n = peer.received[k]; }
    cout << "  the destination received key 200 " << n << " time(s)" << endl;
    EXPECT(n == 1, "key 200 reached the destination " << n << " times, expected exactly once (TODO-R6)");
    EXPECT(noClaimLeft(sh), "an item still holds MOVE_CLAIM after the Move");
  }
  serverAsClients = &noPeers;
  server->Shutdown();
}

/// @brief walks from sh along next; true if target is linked
static bool reaches(ItemRef sh, ItemRef target)
{
  ItemRef p = sh;
  for (int i = 0; i < 100000; i++) {
    uint64_t nx = getUnmarkedRef((uint64_t) loadNext(proper(p)));
    if (nx == 0 || getServerId(nx) != (int) SERVERID) return false;
    p = (ItemRef) nx;
    if (proper(p) == proper(target)) return true;
  }
  return false;
}

/// @brief Deviations doc Section 12 (TODO-R1), test 1: an insert holding left = SH_R pauses just before
/// @brief its link CAS while Merge unlinks SH_R. Its key must be reachable and found afterwards.
static void testR1()
{
  cout << "[R1] insert holding left = SH_R paused before its CAS while Merge unlinks (stale subhead)" << endl;
  Entry* L; Entry* R; ItemRef shR;
  DLL& list = *new DLL(); // never freed
  for (Key k = 10; k <= 100; k += 10) list.Insert(k);
  for (Key i = 1; i <= 10; i++) list.InsertInSublist(HALF + 100 * i, list.GetRegistry()->getByKey(HALF + 100 * i)->subhead.load()); // D8: from the subhead, so Insert does not add bucket dummies
  L = list.GetRegistry()->getByKey(10);
  R = list.Split(L);
  EXPECT(R != nullptr, "split failed");
  if (R == nullptr) return;
  shR = proper(R->subhead.load());
  ItemRef sh = R->subhead.load();
  // DLL() eagerly runs fillIndex(first), which inserts the midpoint dummy (HALF)
  // before Split(L) creates SH_R. Neither child index retains that dummy; bypass it
  // in this isolated fixture so the insert sees a regular successor and pauses at SH_R.
  ItemRef boundary = proper(loadNext(shR));
  const bool hasBoundaryDummy = boundary->kind == Kind::DUMMY && boundary->key == HALF;
  EXPECT(hasBoundaryDummy, "expected the parent boundary dummy after SH_R");
  if (!hasBoundaryDummy) return;
  ItemRef first = loadNext(boundary);
  const bool hasRegularSuccessor = proper(first)->kind == Kind::REG && proper(first)->key == HALF + 100;
  EXPECT(hasRegularSuccessor, "expected the first regular item after the boundary dummy");
  if (!hasRegularSuccessor) return;
  shR->next.store(first);

  std::atomic<bool> paused{false}, unlinked{false};
  bool resumedAfterUnlink = false;
  OPN_RESPONSE r = OPN_RESPONSE_FAILED;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
    if (leftNode == shR && !paused.exchange(true))
      resumedAfterUnlink = waitFor([&]() { return unlinked.load(); }, 5000);
  };
  list.mergeAfterUnlink = [&]() { unlinked = true; };
  std::thread ins([&]() { r = list.Insert(HALF + 5, sh); });
  EXPECT(waitFor([&]() { return paused.load(); }, 3000), "the insert did not pause at SH_R");
  list.Merge(L, R); // the insert resumes once the unlink is done
  ins.join();
  EXPECT(resumedAfterUnlink, "the paused insert did not observe the unlink before resuming");
  list.beforeInsertCAS = nullptr; list.mergeAfterUnlink = nullptr;
  bool found = list.Lookup(HALF + 5) == OPN_RESPONSE_SUCCESS, linked = walk(list).live.count(HALF + 5) > 0;
  cout << "  Insert returned " << r << "; Find " << (found ? "true" : "false") << ", reachable by walk " << (linked ? "true" : "false") << endl;
  EXPECT(r == OPN_RESPONSE_SUCCESS, "Insert returned " << r);
  EXPECT(found && linked, "the acknowledged insert is unreachable after Merge (TODO-R1)");
}

/// @brief Deviations doc Section 12, test 3 (helping): Merge pauses between its freeze and its unlink. Inserts and
/// @brief finds across the boundary succeed, a helper completes the unlink, and Merge then exits through p == nullptr.
static void testR1Help()
{
  cout << "[R1 help] Merge paused between freeze and unlink; client operations across the boundary complete the unlink" << endl;
  DLL& list = *new DLL(); // never freed
  for (Key k = 10; k <= 100; k += 10) list.Insert(k);
    for (Key i = 1; i <= 10; i++) list.InsertInSublist(HALF + 100 * i, list.GetRegistry()->getByKey(HALF + 100 * i)->subhead.load()); // D8: from the subhead, so no bucket dummy lands at the start of R
  Entry* L = list.GetRegistry()->getByKey(10);
  Entry* R = list.Split(L);
  EXPECT(R != nullptr, "split failed");
  if (R == nullptr) return;
  ItemRef midST = proper(L->subtail.load()), shL = L->subhead.load();
  bool opsOk = false, helped = false;
  list.mergeBeforeUnlink = [&]() {
    opsOk = list.Insert(HALF + 5) == OPN_RESPONSE_SUCCESS && list.Lookup(HALF + 100) == OPN_RESPONSE_SUCCESS
      && list.Lookup(HALF + 5) == OPN_RESPONSE_SUCCESS;
    helped = !reaches(shL, midST); // a helper unlinked ST_mid; the Merge thread has not
  };
  list.Merge(L, R);
  list.mergeBeforeUnlink = nullptr;
  EXPECT(opsOk, "an insert or find across the boundary failed while Merge was paused");
  EXPECT(helped, "the middle subtail is still linked after client operations ran across the boundary: nothing helped the unlink");
  EXPECT(list.mergeUnlinkHelped, "Merge did not exit its unlink loop through p == nullptr");
  EXPECT(walk(list).live.count(HALF + 5) > 0 && walk(list).live.count(HALF + 100) > 0, "keys unreachable after Merge");
}

/// @brief Deviations doc Section 12, "Search, restart from a frozen head": a Find holding SH_R pauses after its entry
/// @brief check; Merge freezes SH_R; the first item after SH_R is a deleted, still linked item, so every delink CAS on the
/// @brief frozen head fails. Without the re-route the Find loops forever; with it, it finishes at once.
static void testR1Reroute()
{
  cout << "[R1 reroute] Find(HALF + 500) holding SH_R paused after its entry check while Merge freezes SH_R; first item of R is marked" << endl;
  DLL& list = *new DLL(); // never freed
  for (Key k = 10; k <= 100; k += 10) list.Insert(k);
  for (Key i = 1; i <= 10; i++) list.InsertInSublist(HALF + 100 * i, list.GetRegistry()->getByKey(HALF + 100 * i)->subhead.load()); // D8: from the subhead, so no bucket dummy lands at the start of R
  Entry* L = list.GetRegistry()->getByKey(10);
  Entry* R = list.Split(L);
  EXPECT(R != nullptr, "split failed");
  if (R == nullptr) return;
  ItemRef sh = R->subhead.load();
  markItem(proper(findRef(list, HALF + 100))); // deleted but still linked behind SH_R
  std::atomic<bool> paused{false}, merged{false}, done{false};
  OPN_RESPONSE r = OPN_RESPONSE_FAILED;
  list.afterEntryCheck = [&](ItemRef) { if (!paused.exchange(true)) waitFor([&]() { return merged.load(); }, 5000); };
  std::thread op([&]() { r = list.Lookup(HALF + 500, sh); done = true; });
  EXPECT(waitFor([&]() { return paused.load(); }, 3000), "the Find did not pause after its entry check");
  list.Merge(L, R); // freezes and unlinks SH_R
  merged = true;
  auto t0 = std::chrono::steady_clock::now();
  bool finished = waitFor([&]() { return done.load(); }, 2000);
  long ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
  list.afterEntryCheck = nullptr;
  if (!finished) {
    cout << "  TIMEOUT: the Find did not return within 2000 ms after Merge (looping on the frozen head)" << endl;
    EXPECT(false, "Find holding a frozen SH_R did not finish within 2 s (no re-route)");
    op.detach();
    return;
  }
  op.join();
  cout << "  Find returned " << r << " " << ms << " ms after Merge" << endl;
  EXPECT(ms <= 1000, "the Find took " << ms << " ms");
  EXPECT(r == OPN_RESPONSE_SUCCESS, "Find(HALF + 500) returned " << r);
}

/// @brief V1-d test 1 (deviations doc Section 15): 16 readers call getByKey on random so-keys while one writer does
/// @brief 50,000 random directory Splits (addEntry) and Merges (repoint, tryHalve). Run under ASan for
/// @brief use-after-free. A wrong route fails the check.
static void testHp()
{
  cout << "[V1-d] 16 readers, 1 writer, 50,000 random directory add/merge steps" << endl;
  Registry<Key>* reg = new Registry<Key>();
  std::vector<Entry*> model;
  Entry* first = new Entry(nullptr, nullptr, 0, nullptr, nullptr, 0, KMAX, 0);
  reg->addEntry(first);
  model.push_back(first);
  std::atomic<bool> stop{false};
  std::atomic<long> bad{0}, reads{0};
  std::vector<std::thread> readers;
  for (int t = 0; t < 16; t++)
    readers.emplace_back([&, t]() {
      std::mt19937_64 rng(1000 + t);
      while (!stop.load()) {
        Key k = rng();
        Entry* e = reg->getByKey(k);
        reads++;
        if (e == nullptr || k < e->key_min) bad++;
      }
    });
  std::mt19937_64 rng(7);
  for (int step = 0; step < 50000; step++) {
    size_t i = rng() % model.size();
    Entry* e = model[i];
    int l = e->depth.load();
    bool doSplit = model.size() < 2 || (rng() % 2 == 0);
    if (doSplit) {
      if (l >= 12) continue;
      Key cut = e->key_max.load() - (Key(1) << (63 - l));
      Entry* ne = new Entry(nullptr, nullptr, 0, nullptr, nullptr, cut + 1, e->key_max.load(), l + 1);
      reg->addEntry(ne);
      e->key_max.store(cut);
      e->depth.store(l + 1);
      model.insert(model.begin() + i + 1, ne);
    } else if (i + 1 < model.size() && l > 0 && model[i + 1]->depth.load() == l && (e->key_min & (Key(1) << (64 - l))) == 0) {
      Entry* r = model[i + 1];
      e->key_max.store(r->key_max.load());
      e->depth.store(l - 1);
      reg->repoint(r, e);
      model.erase(model.begin() + i + 1);
      reg->tryHalve();
    }
  }
  stop = true;
  for (auto& th : readers) th.join();
  cout << "  readers: " << reads.load() << " getByKey calls, " << bad.load() << " wrong routes; entries at the end: " << reg->getSize() << endl;
  EXPECT(bad.load() == 0, bad.load() << " getByKey calls returned a wrong entry");
  EXPECT(reg->getSize() == (int) model.size(), "registry size " << reg->getSize() << " differs from the model " << model.size());
}

/// @brief D6 test 1: 16 threads insert 1M random so-keys while a background thread splits. At every link attempt the new item's
/// @brief ts exceeds the ts of its left neighbour and of its successor, and all <sId, ts> pairs are unique.
static void testTs()
{
  cout << "[D6] 1M random inserts over 16 threads: ts(new) > ts(left), ts(new) > ts(successor), <sId, ts> unique" << endl;
  DLL& list = *new DLL();
  std::atomic<long> bad{0}, tried{0};
  list.beforeInsertCAS = [&](ItemRef left, ItemRef ni) {
    tried++;
    ItemRef succ = proper(loadNext(ni));
    if (!(ni->ts > left->ts) || !(ni->ts > succ->ts)) bad++;
  };
  std::atomic<bool> stop{false};
  std::thread background([&]() { while (!stop.load()) { splitPass(list, 125); std::this_thread::sleep_for(std::chrono::milliseconds(1)); } });
  std::vector<std::thread> th;
  for (int t = 0; t < 16; t++)
    th.emplace_back([&, t]() { std::mt19937_64 rng(77 + t); for (int i = 0; i < 62500; i++) list.Insert(rng() | 1); });
  for (auto& x : th) x.join();
  stop = true;
  background.join();
  list.beforeInsertCAS = nullptr;
  std::set<std::pair<int, uint64_t>> ids;
  long dup = 0, linked = 0;
  for (Entry* e : entries(list)) {
    ItemRef p = proper(e->subhead.load());
    while (true) {
      ItemRef nx = getUnmarkedRef(loadNext(p));
      p = proper(nx);
      if (isSTItem(p)) break;
      linked++;
      if (!ids.insert({p->sId, p->ts}).second) dup++;
    }
  }
  cout << "  link attempts " << tried.load() << ", ts violations " << bad.load() << "; linked items " << linked << ", duplicate identities " << dup
       << "; VerifyOrder violations " << list.VerifyOrder() << endl;
  EXPECT(bad.load() == 0, bad.load() << " link attempts with ts not above the left neighbour's and the successor's");
  EXPECT(dup == 0, dup << " duplicate <sId, ts> identities");
  EXPECT(list.VerifyOrder() == 0, "VerifyOrder found violations");
}

// ---------------------------------------------------------------- D8 tests (addendum D)
/// @brief D8 test 1: bucketOf, dkey and parentOf against a brute-force model, depths 0-20, every bucket
static void testD8Arithmetic()
{
  cout << "[D8 1] bucketOf / dkey / parentOf against a brute-force model, depths 0-20, b = 10 and 4" << endl;
  std::mt19937_64 rng(81);
  long checks = 0, bad = 0;
  const int savedBits = BUCKET_BITS;
  for (int b : {10, 4}) {
    BUCKET_BITS = b;
    const int B = 1 << b;
    for (int l = 0; l <= 20; l++) {
      Key size = classSize(l); // 2^(64 - l), 0 for l = 0 (2^64 wraps)
      Key lo = l == 0 ? 0 : (rng() >> (64 - l)) << (64 - l);
      BucketIndex<Key> x(l, lo, nullptr);
      unsigned __int128 width = (unsigned __int128)1 << (64 - l - b);
      for (int j = 0; j < B; j++) {
        checks++;
        if (dkey(&x, j) != (Key)((unsigned __int128)lo + (unsigned __int128)j * width)) bad++;
        Key so = (Key)((unsigned __int128)lo + (unsigned __int128)j * width + (rng() % (Key)width));
        if (bucketOf(&x, so) != j) bad++;
        if (bucketOf(&x, dkey(&x, j)) != j) bad++;
        if (j > 0) {
          if (parentOf(j) != (j & (j - 1))) bad++; // D8 (A.9): the lowest set bit is cleared
          if (parentOf(j) >= j) bad++;
        }
      }
      (void) size;
    }
  }
  BUCKET_BITS = savedBits; // restore the default (B = 256 since the final round)
  cout << "  " << checks << " buckets checked, " << bad << " wrong" << endl;
  EXPECT(bad == 0, bad << " arithmetic mismatches");
}

/// @brief D8 test 2: order (so, SH) < (so, DUMMY) < (so, REG). A user key whose so-key equals a dummy's is inserted, found and removed.
/// @brief the bucket D8 tests 2 and 3 use: 700 at B = 1024, the same relative position (175) at the default B = 256
static int testBucket() { return (700 << BUCKET_BITS) >> 10; }

static void testD8Order()
{
  cout << "[D8 2] a user key whose so-key equals a bucket dummy's: insert, find, remove; (so, rank) order" << endl;
  DLL list;
  Entry* e = list.GetRegistry()->getByKey(0);
  BucketIndex<Key>* x = e->bix.load();
  Key dk = dkey(x, testBucket());
  ItemRef d = list.startNode(e, dk + 5); // creates the dummy of bucket 700 (and its parents)
  EXPECT(d != nullptr && proper(d)->kind == Kind::DUMMY && proper(d)->key == dk, "bucket " << testBucket() << "'s dummy was not created");
  EXPECT(list.Lookup(dk) == OPN_RESPONSE_FAILED, "Find(dummy's so-key) matched the dummy");
  EXPECT(list.Insert(dk) == OPN_RESPONSE_SUCCESS, "Insert(dummy's so-key) failed");
  EXPECT(list.Insert(dk) == OPN_RESPONSE_FAILED, "a second Insert of the same user key succeeded");
  EXPECT(list.Lookup(dk) == OPN_RESPONSE_SUCCESS, "Find(dummy's so-key) after the insert");
  // the dummy precedes the REG item of the same so-key
  ItemRef p = proper(loadNext(proper(e->subhead.load())));
  bool dummyThenReg = false;
  while (!isSTItem(p)) {
    if (p->key == dk && p->kind == Kind::DUMMY) { ItemRef n = proper(loadNext(p)); dummyThenReg = !isSTItem(n) && n->key == dk && n->kind == Kind::REG; }
    p = proper(loadNext(p));
  }
  EXPECT(dummyThenReg, "(so, DUMMY) is not directly before (so, REG)");
  EXPECT(list.Remove(dk) == OPN_RESPONSE_SUCCESS, "Remove(dummy's so-key) failed");
  EXPECT(list.Lookup(dk) == OPN_RESPONSE_FAILED, "Find after Remove");
  EXPECT(list.Remove(dk) == OPN_RESPONSE_FAILED, "a second Remove succeeded (it must not match the dummy)");
  ItemRef dd = list.startNode(e, dk + 9);
  EXPECT(dd == d, "the dummy changed or was deleted");
  EXPECT(list.VerifyOrder() == 0, "VerifyOrder found violations");
  reportWalk(walk(list), "D8 2", "");
}


/// @brief A.10 test aid: counts allocations of an Item-sized block while itemAllocOn is set (global operator new of the test build)
static std::atomic<bool> itemAllocOn{false};
static std::atomic<long> itemAllocs{0};
void* operator new(std::size_t n) {
  if (itemAllocOn.load(std::memory_order_relaxed) && n == sizeof(Item<Key>)) itemAllocs++;
  void* p = std::malloc(n ? n : 1); if (!p) throw std::bad_alloc(); return p; }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

/// @brief D8 F1 (addendum A.10 test 1, revised for F1+): fill every bucket of a sublist, then Split it. Each half: the even slots 2..B-2
/// @brief hold the same nodes as the old index's slots, the odd slots hold dummies with their keys, B/2 dummies were created. Fail-first:
/// @brief the insertDummy calls of the Split's two fillIndex calls, B/2 per half with F1 (only the odd slots), B - 1 without. Both fills
/// @brief run inside Split, so the counter gives their sum; each half has B/2 empty odd slots that need one call each, so a sum of
/// @brief exactly B means B/2 per half
static void testF1()
{
  const int B = 1 << BUCKET_BITS;
  cout << "[D8 F1] fill all " << B << " buckets, Split, check the carried-over slots and the fill's insertDummy calls" << endl;
  DLL list;
  std::mt19937_64 rng(1010);
  for (int i = 0; i < 4000; i++) list.Insert(rng() | 1);
  Entry* e = list.GetRegistry()->getByKey(0);
  BucketIndex<Key>* x = e->bix.load();
  std::vector<ItemRef> old(B);
  for (int j = 0; j < B; j++) old[j] = list.startNode(e, dkey(x, j));
  long oldNull = 0;
  for (int j = 1; j < B; j++) oldNull += x->slot[j].load() == nullptr;
  EXPECT(oldNull == 0, "the old index is not full before the Split");
  Entry* ne = nullptr;
  long calls = 0, created = 0;
  while (ne == nullptr) {
    DLL::dummyInsertCalls = 0;
    itemAllocs = 0; itemAllocOn = true;
    ne = list.Split(e);
    itemAllocOn = false;
    calls = DLL::dummyInsertCalls.load();
    created = itemAllocs.load();
  }
  BucketIndex<Key>* xh[2] = {e->bix.load(), ne->bix.load()};
  long notSame[2] = {0, 0}, wrongOdd[2] = {0, 0}, dummiesPerHalf[2] = {0, 0};
  for (int h = 0; h < 2; h++) {
    Entry* eh = h == 0 ? e : ne;
    EXPECT(xh[h]->slot[0].load() == eh->subhead.load(), "slot 0 is not the half's subhead");
    for (int p = 1; p < B; p++) {
      ItemRef s = xh[h]->slot[p].load();
      if (p % 2 == 0) { if (s != old[h * B / 2 + p / 2]) notSame[h]++; continue; }
      if (s == nullptr || proper(s)->kind != Kind::DUMMY || proper(s)->key != dkey(xh[h], p)) wrongOdd[h]++;
    }
    ItemRef q = proper(loadNext(proper(eh->subhead.load())));
    while (!isSTItem(q)) { if (q->kind == Kind::DUMMY) dummiesPerHalf[h]++; q = proper(loadNext(q)); }
  }
  // the old sublist held B - 1 dummies (j = 1..B-1): B/2 - 1 left of the cut (j < B/2), B/2 right of it (j >= B/2, incl. lo_R's)
  long createdPerHalf[2] = {dummiesPerHalf[0] - (B / 2 - 1), dummiesPerHalf[1] - B / 2};
  cout << "  even slots not the old nodes left / right " << notSame[0] << " / " << notSame[1] << "; odd slots wrong " << wrongOdd[0] << " / " << wrongOdd[1]
       << "; dummies created left / right " << createdPerHalf[0] << " / " << createdPerHalf[1] << " (Item allocations during the Split " << created << ")"
       << "; insertDummy calls during the Split " << calls << " (with F1 " << B << " = 2 x " << B / 2 << ", without F1 " << 2 * (B - 1) << " = 2 x " << B - 1 << ")" << endl;
  for (int h = 0; h < 2; h++) {
    EXPECT(notSame[h] == 0, "even slots do not hold the old index's nodes");
    EXPECT(wrongOdd[h] == 0, "odd slots do not hold dummies with their keys");
    EXPECT(createdPerHalf[h] == B / 2, "a half did not get exactly B/2 new dummies");
  }
  EXPECT(calls == B, "the Split's fills made " << calls << " insertDummy calls, not B/2 per half (B - 1 per half without F1)");
  EXPECT(list.VerifyOrder() == 0, "VerifyOrder found violations");
}

/// @brief D8 F1+ (addendum A.10 test 2): after a 1M-key load (16 threads, background splits) and one Phase-0 pass, every local index
/// @brief is filled: all B slots non-null, slot 0 the subhead, slot j the dummy with so-key dkey(x, j), and filled == true.
/// @brief Phase 0 is called only where it exists, so the test also runs (and fails) on the code before F1+
template <class L> static int runPhase0(L& list) { if constexpr (requires { list.Phase0(); }) return list.Phase0(); else return -1; }
template <class X> static int filledFlag(X* x) { if constexpr (requires { x->filled.load(); }) return x->filled.load() ? 1 : 0; else return -1; }
static void testF1Plus()
{
  const int B = 1 << BUCKET_BITS;
  cout << "[D8 F1+] load 1M random so-keys over 16 threads with background splits, one Phase-0 pass, then check every index" << endl;
  DLL& list = *new DLL();
  std::atomic<bool> stop{false};
  std::thread background([&]() { while (!stop.load()) { splitPass(list, (uint64_t) BUCKET_LOAD << BUCKET_BITS); std::this_thread::sleep_for(std::chrono::milliseconds(1)); } });
  std::vector<std::thread> th;
  for (int t = 0; t < 16; t++)
    th.emplace_back([&, t]() { std::mt19937_64 rng(7000 + t); for (int i = 0; i < 62500; i++) list.Insert(rng() | 1); });
  for (auto& x : th) x.join();
  stop = true;
  background.join();
  while (splitPass(list, (uint64_t) BUCKET_LOAD << BUCKET_BITS) > 0) {}
  int calls = runPhase0(list);
  long ents = 0, nullSlots = 0, wrong = 0, notFilled = 0, flagMissing = 0;
  for (Entry* e : entries(list)) {
    BucketIndex<Key>* x = e->bix.load();
    ents++;
    if (x == nullptr) { nullSlots += B; continue; }
    if (x->slot[0].load() != e->subhead.load()) wrong++;
    for (int j = 1; j < B; j++) {
      ItemRef d = x->slot[j].load();
      if (d == nullptr) { nullSlots++; continue; }
      if (proper(d)->kind != Kind::DUMMY || proper(d)->key != dkey(x, j)) wrong++;
    }
    int f = filledFlag(x);
    if (f == 0) notFilled++;
    if (f < 0) flagMissing++;
  }
  cout << "  sublists " << ents << ", Phase-0 fillIndex calls " << calls << " (-1: no Phase 0); null slots " << nullSlots << " of " << ents * (B - 1)
       << " (" << (100.0 * nullSlots / (ents * (B - 1))) << " %); wrong slots " << wrong << "; filled == false: " << notFilled
       << (flagMissing ? "; no filled flag" : "") << endl;
  EXPECT(calls >= 0, "no Phase 0");
  EXPECT(flagMissing == 0, "BucketIndex has no filled flag");
  EXPECT(nullSlots == 0, "some slots are still null after Phase 0");
  EXPECT(wrong == 0, "a slot does not hold the dummy with its key");
  EXPECT(notFilled == 0, "an index is not marked filled");
  EXPECT(list.VerifyOrder() == 0, "VerifyOrder found violations");
}


/// @brief D9 test aids: Phase 1 for one local entry with D9's decision where it exists (DLL::Phase1Count); before D9, Phase 1 walks every
/// @brief local entry (the fallback). Walks are counted with the test-build counter DLL::phase1Walks where it exists
template <class L> static bool phase1One(L& list, Entry* e, int64_t thr, int64_t mthr)
{
  if constexpr (requires { list.Phase1Count(e, thr, mthr); }) return list.Phase1Count(e, thr, mthr);
  else { e->itemCount = countLive(e); return true; }
}
template <class L> static long walkCounter(L& list)
{
  if constexpr (requires { L::phase1Walks.load(); }) return (long) L::phase1Walks.load(); else return -1;
}
template <class E> static int64_t d9Delta(E* e)
{
  if constexpr (requires { e->lastCountSc; }) return e->startCount.load()->load() - e->lastCountSc; else return 0;
}
/// @return walks in this pass (the counter's difference where it exists, else the walks reported by phase1One)
static long phase1Pass(DLL& list, int64_t thr, int64_t mthr)
{
  long c0 = walkCounter(list), n = 0;
  list.GetRegistry()->forEachLocalEntry([&](Entry* e) { n += phase1One(list, e, thr, mthr) ? 1 : 0; });
  long c1 = walkCounter(list);
  return c0 >= 0 ? c1 - c0 : n;
}
static int phase2Pass(DLL& list, uint64_t thr)
{
  int splits = 0;
  list.GetRegistry()->forEachLocalEntry([&](Entry* reg) {
    while (reg->itemCount > thr && reg->depth.load() < 64 - BUCKET_BITS) {
      Entry* ne = list.Split(reg);
      if (ne == nullptr) continue;
      ne->itemCount = countLive(ne);
      reg->itemCount = countLive(reg);
      splits++;
    }
  });
  return splits;
}

/// @brief D9 (addendum A.11) test 1, fail-first: load 1M keys, two Phase-1 passes, 1M Finds, two more passes: 0 walks in the last two
static void testD9NoWrites()
{
  const int64_t thr = (int64_t) BUCKET_LOAD << BUCKET_BITS;
  cout << "[D9 1] 1M keys, 2 Phase-1 passes, 1M Finds, 2 more passes: walks per pass (threshold " << thr << ")" << endl;
  DLL& list = *new DLL();
  std::atomic<bool> stop{false};
  std::thread background([&]() { while (!stop.load()) { splitPass(list, thr); std::this_thread::sleep_for(std::chrono::milliseconds(1)); } });
  std::vector<std::thread> th;
  std::vector<std::vector<Key>> keys(16);
  for (int t = 0; t < 16; t++)
    th.emplace_back([&, t]() { std::mt19937_64 rng(9000 + t); for (int i = 0; i < 62500; i++) { Key k = rng() | 1; keys[t].push_back(k); list.Insert(k); } });
  for (auto& x : th) x.join();
  stop = true;
  background.join();
  while (splitPass(list, thr) > 0) {}
  long w1 = phase1Pass(list, thr, 0), w2 = phase1Pass(list, thr, 0);
  long found = 0;
  for (auto& v : keys) for (Key k : v) found += list.Lookup(k) == OPN_RESPONSE_SUCCESS;
  long w3 = phase1Pass(list, thr, 0), w4 = phase1Pass(list, thr, 0);
  cout << "  sublists " << entries(list).size() << "; walks per pass " << w1 << ", " << w2 << " | " << found << " Finds found | " << w3 << ", " << w4
       << (walkCounter(list) < 0 ? " (no test-build walk counter: counted by the pass)" : "") << endl;
  EXPECT(found == 1000000, "some loaded keys were not found");
  EXPECT(w3 == 0 && w4 == 0, "Phase 1 walked sublists in a pass without writes (" << w3 << ", " << w4 << ")");
}

/// @brief D9 test 2 (safety; passes before and after) and test 3 (fresh entries after a Split). One sublist at theta - 10 REG items, a pass
/// @brief records it; 11 more inserts; the next pass must walk it and Phase 2 must split it. Then: the new right entry is walked on the
/// @brief next pass, and the left entry's itemCount + delta bounds its true count
static void testD9Split()
{
  const int64_t thr = (int64_t) BUCKET_LOAD << BUCKET_BITS;
  cout << "[D9 2/3] a sublist at theta - 10 = " << thr - 10 << " items, a pass, 11 inserts, a pass: walked and split; then fresh right half" << endl;
  DLL list;
  std::mt19937_64 rng(2222);
  for (int i = 0; i < thr - 10; i++) while (list.Insert(rng() | 1) != OPN_RESPONSE_SUCCESS) {}
  Entry* e = list.GetRegistry()->getByKey(0);
  long p1 = phase1Pass(list, thr, 0), p2 = phase1Pass(list, thr, 0);
  EXPECT((int64_t) e->itemCount == thr - 10, "the pass did not record theta - 10 items (" << e->itemCount << ")");
  for (int i = 0; i < 11; i++) while (list.Insert(rng() | 1) != OPN_RESPONSE_SUCCESS) {}
  long p3 = phase1Pass(list, thr, 0);
  int splits = phase2Pass(list, thr);
  cout << "  walks per pass " << p1 << ", " << p2 << " (theta - 10 recorded), after 11 inserts " << p3 << "; itemCount then " << thr + 1 << " expected; Splits " << splits << endl;
  EXPECT(p3 >= 1, "the pass after 11 inserts did not walk the sublist");
  EXPECT(splits >= 1, "Phase 2 did not split the sublist at theta + 1 items");
  // test 3: after the Split, the right half (new counters) is walked on the next pass; the left half is bounded
  std::vector<Entry*> es = entries(list);
  EXPECT(es.size() >= 2, "no second entry after the Split");
  Entry* left = es[0];
  Entry* right = es.size() >= 2 ? es[1] : nullptr;
  bool rightWalked = false, leftWalked = false;
  long c0 = walkCounter(list);
  for (Entry* x : es) {
    bool w = phase1One(list, x, thr, 0);
    if (x == right) rightWalked = w;
    if (x == left) leftWalked = w;
  }
  (void) c0;
  int64_t leftDelta = d9Delta(left);
  uint64_t leftTrue = countLive(left);
  cout << "  next pass: right half walked " << rightWalked << ", left half walked " << leftWalked << "; left itemCount " << left->itemCount
       << " + delta " << leftDelta << " >= true count " << leftTrue << endl;
  EXPECT(rightWalked, "the new right entry was not walked on the next pass");
  EXPECT((uint64_t) ((int64_t) left->itemCount + leftDelta) >= leftTrue, "the left half's itemCount + delta does not bound its true count");
  EXPECT(list.VerifyOrder() == 0, "VerifyOrder found violations");
}

/// @brief D8 test 3: 16 threads initialize the same bucket at once; exactly one dummy with that key ends up in the list
static void testD8InitRace()
{
  cout << "[D8 3] 16 threads call initBucket on bucket " << testBucket() << " together" << endl;
  for (int round = 0; round < 50; round++) {
    DLL list;
    Entry* e = list.GetRegistry()->getByKey(0);
    BucketIndex<Key>* x = e->bix.load();
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<ItemRef> got(16);
    std::vector<std::thread> th;
    for (int t = 0; t < 16; t++)
      th.emplace_back([&, t]() { ready++; while (!go.load()) std::this_thread::yield(); got[t] = list.initBucket(x, testBucket()); });
    while (ready.load() < 16) std::this_thread::yield();
    go = true;
    for (auto& w : th) w.join();
    int count = 0;
    ItemRef p = proper(loadNext(proper(e->subhead.load())));
    while (!isSTItem(p)) { if (p->kind == Kind::DUMMY && p->key == dkey(x, testBucket())) count++; p = proper(loadNext(p)); }
    bool same = true;
    for (int t = 1; t < 16; t++) if (got[t] != got[0]) same = false;
    int j = testBucket(); bool slotsOk = x->slot[j].load() == got[0];
    for (int q = parentOf(j); ; q = parentOf(q)) { if (x->slot[q].load() == nullptr) slotsOk = false; if (q == 0) break; }
    if (count != 1 || !same || !slotsOk) {
      EXPECT(false, "round " << round << ": " << count << " dummies with the key, all threads got the same node: " << same << ", slots set: " << slotsOk);
      return;
    }
  }
}

/// @brief D8 range guard (addendum A.4) and test 4: a Find gets the left entry from the old snapshot, a Split runs before it reads
/// @brief the bucket index, the key now belongs to the right half. With the guard: correct, no counter drift. Without: out of bounds.
static void testD8Guard(bool guardOn)
{
  cout << "[D8 guard] Find(HALF + 500) paused after getByKey and before reading bix while Split runs; guard " << (guardOn ? "on" : "OFF (negative variant)") << endl;
  DLL& list = *new DLL(); // never freed
  list.Insert(5);
  list.Insert(HALF + 500);
  Entry* L = list.GetRegistry()->getByKey(0);
  Entry* R = nullptr;
  int fired = 0;
  list.disableRangeGuard = !guardOn;
  list.beforeBixLoad = [&](Entry* e) { if (e == L && fired++ == 0) R = list.Split(L); };
  OPN_RESPONSE r = list.Lookup(HALF + 500);
  list.beforeBixLoad = nullptr;
  EXPECT(fired >= 1 && R != nullptr, "the Split did not run in the pause");
  EXPECT(r == OPN_RESPONSE_SUCCESS, "Find(HALF + 500) returned " << r);
  EXPECT(list.Lookup(5) == OPN_RESPONSE_SUCCESS, "Find(5)");
  list.Insert(HALF + 600);
  list.Insert(7);
  if (R != nullptr) {
    for (Entry* e : {L, R}) {
      int64_t d = e->startCount.load()->load() - e->endCount.load()->load() - e->offset.load();
      cout << "  entry " << (e == L ? "L" : "R") << ": start - end - offset = " << d << endl;
      EXPECT(d == 0, "counter drift " << d);
    }
  }
}

/// @brief D8 test 7 (test build only): mean nodes visited by a Find after loading 1M keys. Reported, no threshold
static void testD8Hops()
{
  if (getenv("D8_BITS") != nullptr) BUCKET_BITS = atoi(getenv("D8_BITS")); // pilot: B sweep
  cout << "[D8 7] hop count: load 1M random so-keys over 16 threads (split threshold L * B), then mean nodes visited per Find" << endl;
  DLL& list = *new DLL();
  std::atomic<bool> stop{false};
  std::thread background([&]() { while (!stop.load()) { splitPass(list, (uint64_t) BUCKET_LOAD << BUCKET_BITS); std::this_thread::sleep_for(std::chrono::milliseconds(1)); } });
  std::vector<std::thread> th;
  for (int t = 0; t < 16; t++)
    th.emplace_back([&, t]() { std::mt19937_64 rng(5000 + t); for (int i = 0; i < 62500; i++) list.Insert(rng() | 1); });
  for (auto& x : th) x.join();
  stop = true;
  background.join();
  while (splitPass(list, (uint64_t) BUCKET_LOAD << BUCKET_BITS) > 0) {}
  std::vector<Key> keys;
  for (Entry* e : entries(list)) {
    ItemRef p = proper(loadNext(proper(e->subhead.load())));
    while (!isSTItem(p)) { if (p->kind == Kind::REG && keys.size() < 200000) keys.push_back(p->key); p = proper(loadNext(p)); }
  }
  for (Key k : keys) list.Lookup(k); // warm the bucket indexes
  DLL::hops = 0;
  long found = 0;
  for (Key k : keys) if (list.Lookup(k) == OPN_RESPONSE_SUCCESS) found++;
  long dummies = 0, regs = 0;
  for (Entry* e : entries(list)) {
    ItemRef p = proper(loadNext(proper(e->subhead.load())));
    while (!isSTItem(p)) { if (p->kind == Kind::DUMMY) dummies++; else regs++; p = proper(loadNext(p)); }
  }
  cout << "  Finds " << keys.size() << ", found " << found << "; mean nodes visited per Find " << (double) DLL::hops / keys.size()
       << "; sublists " << entries(list).size() << ", d = " << list.GetRegistry()->getDirectoryDepth() << ", REG items " << regs << ", dummies " << dummies << endl;
  EXPECT(found == (long) keys.size(), "some present keys were not found");
}

/// @brief D8 A.9 test: parentOf in split order. For depths 0-20 and every j in [1, B): dkey(parent) < dkey(j) and the parent has more
/// @brief trailing zeros; in a filled sublist (L items per bucket) the walk from the parent's dummy to j's dummy visits at most
/// @brief lowbit(j) * (L + 1) + 1 nodes (the walk-length check, which the old "clear the highest set bit" rule fails)
static void testD8Parent()
{
  cout << "[D8 A.9] parentOf: dkey(parent) < dkey(j), more trailing zeros, and the walk from the parent covers lowbit(j) buckets" << endl;
  std::mt19937_64 rng(89);
  const int savedBits = BUCKET_BITS;
  for (int b : {10, 4}) {
    BUCKET_BITS = b;
    const int B = 1 << b;
    long arith = 0;
    for (int l = 0; l <= 20; l++) {
      Key lo = l == 0 ? 0 : (rng() >> (64 - l)) << (64 - l);
      BucketIndex<Key> x(l, lo, nullptr);
      for (int j = 1; j < B; j++) {
        int p = parentOf(j);
        if (!(dkey(&x, p) < dkey(&x, j))) arith++;
        int tzj = __builtin_ctz(j), tzp = p == 0 ? 32 : __builtin_ctz(p);
        if (!(tzp > tzj)) arith++;
        int steps = 0;
        for (int q = j; q != 0; q = parentOf(q)) steps++;
        if (steps > __builtin_popcount(j)) arith++;
      }
    }
    EXPECT(arith == 0, "b = " << b << ": " << arith << " violations of the parent's order / trailing zeros / chain length");
    // walk length in a filled sublist: exactly L = 3 user items in every bucket, all dummies present
    DLL list;
    Entry* e = list.GetRegistry()->getByKey(0);
    BucketIndex<Key>* x = e->bix.load();
    for (int j = 0; j < B; j++) for (Key r = 1; r <= 3; r++) list.Insert(dkey(x, j) + r * 16);
    for (int j = 1; j < B; j++) list.initBucket(x, j);
    long over = 0, worst = 0;
    int worstJ = 0;
    for (int j = 1; j < B; j++) {
      DLL::hops = 0;
      list.insertDummy(x->slot[parentOf(j)].load(), dkey(x, j)); // the dummy exists: the walk from the parent to it
      long walk = (long) DLL::hops, bound = (long)(j & -j) * (3 + 1) + 1;
      if (walk > bound) { over++; if (walk - bound > worst) { worst = walk - bound; worstJ = j; } }
    }
    cout << "  b = " << b << ": buckets whose walk exceeds lowbit(j)*(L+1)+1: " << over << " of " << (B - 1)
         << (over ? ", worst excess " + std::to_string(worst) + " at j = " + std::to_string(worstJ) : "") << endl;
    EXPECT(over == 0, "b = " << b << ": " << over << " buckets walk further than lowbit(j) * (L + 1) + 1 nodes");
  }
  BUCKET_BITS = savedBits; // restore the default (B = 256 since the final round)
}

int main(int argc, char** argv)
{
  std::string which = argc > 1 ? argv[1] : "all";
  if (which == "r1") { Setup<Key>(1, 0); serverAsClients = &noPeers; testR1(); testR1Help(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "r1reroute") { Setup<Key>(1, 0); serverAsClients = &noPeers; testR1Reroute(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "hp") { Setup<Key>(1, 0); serverAsClients = &noPeers; testHp(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d6") { Setup<Key>(1, 0); serverAsClients = &noPeers; testTs(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d8") { Setup<Key>(1, 0); serverAsClients = &noPeers; testD8Arithmetic(); testD8Order(); testD8InitRace(); testD8Guard(true); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "f1") { Setup<Key>(1, 0); serverAsClients = &noPeers; testF1(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "f1plus") { Setup<Key>(1, 0); serverAsClients = &noPeers; testF1Plus(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d9") { Setup<Key>(1, 0); serverAsClients = &noPeers; testD9NoWrites(); testD9Split(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d8parent") { Setup<Key>(1, 0); serverAsClients = &noPeers; testD8Parent(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d1off") { Setup<Key>(1, 0); serverAsClients = &noPeers; testD1(true, true); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d8noguard") { Setup<Key>(1, 0); serverAsClients = &noPeers; testD8Guard(false); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "d8hops") { Setup<Key>(1, 0); serverAsClients = &noPeers; testD8Hops(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "r6") { testR6(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "r3") { testR3(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  Setup<Key>(1, 0);
  serverAsClients = &noPeers;
  auto run = [&](const char* name) { return which == "all" || which == name; };
  if (run("c1")) testC1();
  if (run("c6")) testC6();
  if (run("split")) {
    cout << "[test 4] concurrent split: 8 threads x 40000 ops, interleaved client keys (so()), splitting at threshold 50" << endl;
    concurrentLoad("4", false, 0, 60, 60);
    cout << "[test 4b] concurrent split: 8 threads x 40000 ops, disjoint fenced so-key ranges" << endl;
    concurrentLoad("4b", true, 0, 60, 60);
  }
  if (run("merge")) testMerge();
  if (run("so")) testSo();
  if (run("directory")) testDirectory();
  if (run("d1")) { testD1(true); testD1(false); }
  if (which == "class-splitonly") {
    cout << "[test 11 variant] Splits only (no Merge)" << endl;
    concurrentLoad("11-splitonly", true, 20, 70, 15, 1);
  }
  if (which == "class-mergeonly") {
    cout << "[test 11 variant] Merges only after setup (Splits during the insert-heavy half only)" << endl;
    concurrentLoad("11-mergeonly", true, 20, 70, 15, 2);
  }
  if (run("class")) {
    cout << "[test 11] class invariant after load: fenced ranges, splits (50) and buddy merges (20); 70% then 15% inserts" << endl;
    concurrentLoad("11", true, 20, 70, 15);
  }
  if (run("halve")) testHalve();
  if (run("r4")) testR4();
  if (run("r8")) testR8();
  if (run("r7")) testR7();
  if (run("r2")) testR2(); // last: unfixed, it leaves a Split spinning
  cout << "SUMMARY: " << failures << " unexplained failure(s)";
  for (auto& [todo, n] : known) cout << ", " << n << " check(s) KNOWN as " << todo;
  cout << endl;
  if (stuckThread) std::_Exit(failures == 0 ? 0 : 1); // do not join the spinning Split
  return failures == 0 ? 0 : 1;
}
