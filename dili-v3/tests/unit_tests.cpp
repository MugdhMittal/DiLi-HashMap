// Section 11 tests 2, 3, 4 and 6 (DiLi v3), in-process on one server (SERVERID 0, S = 1),
// so Split and Merge send no RPCs. Built with DLL_FAULT_INJECTION for the test hooks.
// Run from tests/build (Setup reads constants.txt from the working directory):
//   ./unit_tests [all|c1|c6|split|merge|registry|r5|r4|r8|r7|r2|r3|r6|r1|r1reroute|hp|t]
//   r3: regression test of the deviations doc, Section 4 (fails before FIX-R3, passes after); run alone, it uses two servers
//   r4: regression test of the deviations doc, Section 10 (fails before FIX-R4, passes after)
//   registry: V1-c oracle test (deviations doc Section 9)
//   r5, r2: regression tests of the deviations doc, Section 7 (fail before FIX-R5 / FIX-R2, pass after)
//   r7, r8: regression tests of the deviations doc, Section 8 (fail before FIX-R7 / FIX-R8, pass after)
//
// Check results are either FAIL (unexplained) or KNOWN (TODO-Rn): a violation of the kind an
// open issue predicts, reported as evidence and not fixed. Variants 4b and 6c remove the
// interleaving behind TODO-R4 (two inserts into the same gap), so they must be clean of it.
#include "../DistributedLinkedList.hpp"

#include <thread>
#include <random>
#include <set>
#include <map>
#include <vector>
#include <functional>
#include <chrono>
#include <cstring>
#include <mutex>
#include <grpcpp/grpcpp.h>

using std::cout;
using std::endl;
using Key = int64_t;
using DLL = DistributedLinkedList<Key>;
using ItemRef = Item<Key>*;
using Entry = RegistryValues<Key>;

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
static bool isSTItem(ItemRef p) { return p->key == ST_KEY; }

/// @brief Local entries of the registry, in key order
static std::vector<Entry*> entries(DLL& list)
{
  static Entry* ss[MAX_SUBLISTS];
  list.GetRegistry()->getSS(ss);
  std::vector<Entry*> out;
  for (int i = 0; ss[i] != nullptr; i++) out.push_back(ss[i]);
  return out;
}

struct WalkStats {
  long order = 0, range = 0, shInside = 0, subtail = 0, stBound = 0, stLink = 0, adjacent = 0;
  long foreignCounters = 0, offset = 0, sublists = 0, items = 0;
  std::set<Key> live;
  std::vector<std::string> examples;
  void note(long& c, const std::string& e) { if (c++ < 3) examples.push_back(e); }
};

/// @brief Walks every sublist and collects the structural invariants of test 4
static WalkStats walk(DLL& list)
{
  WalkStats w;
  std::vector<Entry*> es = entries(list);
  w.sublists = es.size();
  for (size_t i = 0; i < es.size(); i++) {
    Entry* e = es[i];
    std::string where = "sublist " + std::to_string(i) + " (" + std::to_string(e->key_min) + ", "
      + std::to_string(e->key_max.load()) + "]";
    if (i > 0 && e->key_min != es[i - 1]->key_max.load()) w.note(w.adjacent, where + ": not adjacent to the previous entry");
    ItemRef sh = proper(e->subhead.load());
    ItemRef p = proper(loadNext(sh));
    bool first = true;
    Key last = 0;
    while (!isSTItem(p)) {
      w.items++;
      if (p->key == SH_KEY) { w.note(w.shInside, where + ": a subhead inside the sublist"); }
      else {
        if (!first && p->key <= last)
          w.note(w.order, where + ": " + std::to_string(last) + " then " + std::to_string(p->key));
        if (!(p->key > e->key_min && p->key <= e->key_max.load()))
          w.note(w.range, where + ": key " + std::to_string(p->key));
        if (p->startCount.load() != sh->startCount.load() || p->endCount.load() != sh->endCount.load())
          w.note(w.foreignCounters, where + ": item " + std::to_string(p->key) + " points at another sublist's counters");
        if (!isMarkedRef(loadNext(p))) w.live.insert(p->key);
        first = false;
        last = p->key;
      }
      p = proper(loadNext(p));
    }
    if (getItemRef(p) != getUnmarkedRef(e->subtail.load())) w.note(w.subtail, where + ": first ST is not the entry's subtail");
    if (p->keyMax.load() != e->key_max.load())
      w.note(w.stBound, where + ": ST bound " + std::to_string(p->keyMax.load()));
    if (i + 1 < es.size() && getUnmarkedRef(loadNext(p)) != es[i + 1]->subhead.load())
      w.note(w.stLink, where + ": ST does not link to the next subhead");
    int64_t st = e->startCount.load()->load(), en = e->endCount.load()->load();
    if (st - en != e->offset.load())
      w.note(w.offset, where + ": stCt - endCt = " + std::to_string(st - en) + ", offset " + std::to_string(e->offset.load()));
  }
  return w;
}

/// @brief Reports a walk. orderTodo names the open issue that explains order/range
/// @brief violations in this test ("" = none may occur)
static void reportWalk(const WalkStats& w, const std::string& label, const std::string& orderTodo)
{
  cout << "  " << label << ": " << w.sublists << " sublists, " << w.items << " items, " << w.live.size() << " live" << endl;
  for (auto& e : w.examples) cout << "    e.g. " << e << endl;
  check(w.order == 0, orderTodo, label + ": " + std::to_string(w.order) + " keys out of order within a sublist");
  check(w.range == 0, orderTodo, label + ": " + std::to_string(w.range) + " keys outside their entry's (key_min, key_max]");
  check(w.shInside + w.subtail + w.stBound + w.stLink + w.adjacent == 0, "",
    label + ": sublist structure broken (" + std::to_string(w.shInside + w.subtail + w.stBound + w.stLink + w.adjacent) + ")");
  check(w.foreignCounters == 0, "TODO-R2", label + ": " + std::to_string(w.foreignCounters) + " items keep another half's counter pointers");
  check(w.offset == 0, w.foreignCounters ? "TODO-R2" : "", label + ": " + std::to_string(w.offset) + " entries with stCt - endCt != offset");
}

/// @brief Phase 1 + Phase 2 of server_exp2.cpp (the background thread), on one list
static int splitPass(DLL& list, uint64_t threshold)
{
  int splits = 0;
  for (Entry* reg : entries(list)) {
    uint64_t slSize = 0; // Phase 1
    ItemRef p = proper(loadNext(proper(reg->subhead.load())));
    while (!isSTItem(p)) {
      if (!isMarkedRef(loadNext(p))) slSize++;
      p = proper(loadNext(p));
    }
    reg->itemCount = slSize;
    while (reg->itemCount > threshold) { // Phase 2
      uint64_t splitIndex = reg->itemCount / 2, liveCount = 0;
      ItemRef splitNode = reg->subhead.load();
      ItemRef properSplitNode = proper(splitNode);
      while (liveCount < splitIndex) {
        splitNode = getUnmarkedRef(loadNext(properSplitNode));
        properSplitNode = proper(splitNode);
        if (isSTItem(properSplitNode)) break;
        if (!isMarkedRef(loadNext(properSplitNode))) liveCount++;
      }
      if (isSTItem(properSplitNode) || liveCount < splitIndex) break;
      Entry* ne = list.Split(reg, splitNode);
      if (ne == nullptr) continue;
      ne->itemCount = reg->itemCount - reg->itemCount / 2;
      reg->itemCount = reg->itemCount / 2;
      splits++;
    }
  }
  return splits;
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

// ---------------------------------------------------------------- test 4
/// @param sentinels false: the spec's test (random keys of all threads interleave).
/// @param sentinels true (4b): each thread owns a contiguous key range fenced by a permanent
/// @param sentinels key, so no two threads ever insert into the same gap (no TODO-R4).
static void testConcurrentSplit(bool sentinels)
{
  const int THREADS = 8, OPS = 40000;
  const Key PER_THREAD = 25000;
  std::string label = sentinels ? "4b" : "4";
  cout << "[test " << label << "] concurrent split: " << THREADS << " threads x " << OPS << " ops"
       << (sentinels ? ", disjoint fenced key ranges" : ", interleaved keys")
       << ", background thread splitting at threshold 50" << endl;
  DLL list;
  if (sentinels)
    for (int t = 0; t <= THREADS; t++) list.Insert(t * PER_THREAD); // fences, never removed
  std::atomic<bool> stop{false};
  std::vector<std::set<Key>> oracle(THREADS);
  std::atomic<long> mismatches{0};
  std::vector<std::thread> workers;
  for (int t = 0; t < THREADS; t++) {
    workers.emplace_back([&, t]() {
      std::mt19937_64 rng(1234 + t);
      auto pick = [&]() -> Key {
        if (sentinels) return t * PER_THREAD + 1 + (Key)(rng() % (PER_THREAD - 1));
        return (Key)(rng() % PER_THREAD) * THREADS + t + 1; // k - 1 = t mod 8
      };
      for (int i = 0; i < OPS; i++) {
        Key k = pick();
        bool ins = (rng() % 10) < 6;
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
  std::thread background([&]() {
    while (!stop.load()) {
      splits += splitPass(list, 50);
      passes++;
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  });
  for (auto& w : workers) w.join();
  stop = true;
  background.join();

  std::set<Key> expected;
  for (auto& s : oracle) expected.insert(s.begin(), s.end());
  if (sentinels) for (int t = 0; t <= THREADS; t++) expected.insert(t * PER_THREAD);
  WalkStats w = walk(list);
  long notFound = 0;
  for (Key k : expected) if (list.Lookup(k) != OPN_RESPONSE_SUCCESS) notFound++;
  cout << "  splits: " << splits << " in " << passes << " background passes" << endl;
  std::string orderTodo = sentinels ? "" : "TODO-R4";
  EXPECT(splits > 0, "no split happened");
  reportWalk(w, "test " + label, orderTodo);
  check(mismatches.load() == 0, orderTodo, std::to_string(mismatches.load()) + " operation results disagree with the per-thread oracle");
  check(notFound == 0, orderTodo, std::to_string(notFound) + " live oracle keys not found by Find");
  check(w.live == expected, orderTodo, "walked live keys (" + std::to_string(w.live.size())
    + ") differ from the oracle (" + std::to_string(expected.size()) + ")");
}

// ---------------------------------------------------------------- test 6
/// @brief rounds of Split(L, 100) + Merge(L, R) while threads insert keys just above 100,
/// @brief i.e. at SH_R. Half of the threads route through the registry, half hold SH_R as
/// @brief a server that has not yet received RegisterMergedSublist would.
static void mergeUnderInserts(const std::string& label, int rounds, int threads)
{
  DLL list;
  for (Key k = 10; k <= 100; k += 10) list.Insert(k);
  list.Insert(1000000000);
  std::atomic<Key> nextKey{900000000}; // decreasing: every new key lands right after SH_R
  long ackRegistry = 0, ackStale = 0, lostRegistry = 0, lostStale = 0, duringMerge = 0;
  std::vector<std::pair<Key, bool>> ackedAll; // key, routed through the registry
  for (int round = 0; round < rounds; round++) {
    Entry* L = list.GetRegistry()->getByKey(10);
    Entry* R = list.Split(L, findRef(list, 100));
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
        int cap = (threads == 1) ? 5000 : 300; // one thread must still be inserting when Merge runs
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
    if (i % 97 == 0) { // Find agrees with the walk on a sample
      sampled++;
      if ((list.Lookup(ackedAll[i].first) == OPN_RESPONSE_SUCCESS) != found) disagree++;
    }
  }
  EXPECT(w.sublists == 1, "expected 1 sublist at the end, got " << w.sublists);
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
  cout << "[test 6a] merge two adjacent local sublists, no concurrent load" << endl;
  {
    DLL list;
    for (Key k = 10; k <= 2000; k += 10) list.Insert(k);
    Entry* L = list.GetRegistry()->getByKey(10);
    Entry* R = list.Split(L, findRef(list, 1000));
    EXPECT(R != nullptr, "split failed");
    EXPECT(entries(list).size() == 2, "expected 2 sublists after the split");
    reportWalk(walk(list), "6a before merge", "");
    list.Merge(L, R);
    EXPECT(entries(list).size() == 1, "expected 1 sublist after the merge, got " << entries(list).size());
    EXPECT(list.GetRegistry()->getByKey(1500) == L, "getByKey(1500) is not the merged entry");
    WalkStats w = walk(list);
    reportWalk(w, "6a after merge", "");
    EXPECT(w.live.size() == 200, "live keys after merge: " << w.live.size());
    int notFound = 0;
    for (Key k = 10; k <= 2000; k += 10) if (list.Lookup(k) != OPN_RESPONSE_SUCCESS) notFound++;
    EXPECT(notFound == 0, notFound << " keys not found after merge");
    EXPECT(list.Insert(1005) == OPN_RESPONSE_SUCCESS && list.Lookup(1005) == OPN_RESPONSE_SUCCESS, "insert after merge");
    EXPECT(list.Remove(1000) == OPN_RESPONSE_SUCCESS && list.Lookup(1000) == OPN_RESPONSE_FAILED, "remove after merge");
  }
  cout << "[test 6b] 300 rounds of split + merge, 4 threads inserting at the right subhead" << endl;
  mergeUnderInserts("6b", 300, 4);
  cout << "[test 6c] 300 rounds of split + merge, 1 thread inserting at the right subhead" << endl;
  mergeUnderInserts("6c", 300, 1);
}

// ---------------------------------------------------------------- deviations doc Section 7
static bool stuckThread = false; // a test left a thread spinning (unfixed TODO-R2): exit without joining

static bool waitFor(std::function<bool()> done, int ms)
{
  for (int i = 0; i < ms; i++) {
    if (done()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return done();
}

/// @brief Section 7 test 1 (R5): a reader pauses between loading the registry snapshot and
/// @brief reading key_max; a Split of its entry runs in the pause
static void testR5()
{
  cout << "[R5] getByKey paused between loading the snapshot and reading key_max; Split(L at 100) runs in the pause" << endl;
  DLL list;
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  Registry<Key>* registry = list.GetRegistry();
  Entry* L = registry->getByKey(10);
  ItemRef cut = findRef(list, 100);
  int fired = 0;
  Entry* R = nullptr;
  registry->afterSnapshot = [&]() { if (fired++ == 0) R = list.Split(L, cut); };
  Entry* got = registry->getByKey(150);
  registry->afterSnapshot = nullptr;
  cout << "  getByKey(150) returned " << (got == nullptr ? "nullptr" : got == R ? "the right entry (100, max]" : "another entry") << endl;
  EXPECT(fired >= 1 && R != nullptr, "the Split did not run in the pause");
  EXPECT(got != nullptr, "getByKey(150) returned nullptr (TODO-R5)");
  EXPECT(got == R, "getByKey(150) is not the new right entry");
}

/// @brief Section 7 test 2 (R2): an insert pauses between [125] and [126] while the background
/// @brief thread's Split walk passes left_node. Afterwards every right-half item must hold the right
/// @brief entry's counters. Then a second Split of the right sublist, with an insert after the new
/// @brief item paused across that Split's walk (the drift step of the deviations doc), must finish within 1 s.
static void testR2()
{
  cout << "[R2] insert of 105 (left_node 100) paused between [125] and [126] while Split(L at 50) walks past 100" << endl;
  DLL& list = *new DLL(); // never freed: an unfixed run leaves a Split spinning on it
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  Entry* L = list.GetRegistry()->getByKey(10);
  ItemRef left100 = proper(findRef(list, 100));
  ItemRef cut50 = findRef(list, 50);
  std::thread splitter;
  Entry* R = nullptr;
  int fired = 0;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
    if (fired++ != 0 || leftNode != left100) return;
    std::atomic<int64_t>* before = leftNode->startCount.load();
    splitter = std::thread([&]() { R = list.Split(L, cut50); });
    waitFor([&]() { return leftNode->startCount.load() != before; }, 2000); // the walk re-pointed left_node
  };
  EXPECT(list.Insert(105) == OPN_RESPONSE_SUCCESS, "Insert(105) failed");
  list.beforeInsertCAS = nullptr;
  splitter.join();
  EXPECT(fired >= 1 && R != nullptr, "the first Split did not run");
  long stale = 0;
  ItemRef p = proper(loadNext(proper(R->subhead.load())));
  while (!isSTItem(p)) {
    if (p->startCount.load() != R->startCount.load() || p->endCount.load() != R->endCount.load()) {
      stale++;
      cout << "  item " << p->key << " holds another sublist's counter pointers" << endl;
    }
    p = proper(loadNext(p));
  }
  EXPECT(stale == 0, stale << " right-half items do not hold the right entry's counters (TODO-R2)");

  cout << "[R2] second Split(R at 80) while an insert of 106 (left_node 105) is paused across its walk" << endl;
  ItemRef item105 = proper(findRef(list, 105));
  ItemRef cut80 = findRef(list, 80);
  static std::atomic<bool> split2Done;
  split2Done = false;
  std::thread splitter2;
  fired = 0;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
    if (fired++ != 0 || leftNode != item105) return;
    std::atomic<int64_t>* before = leftNode->startCount.load();
    DLL* l = &list;
    Entry* r = R;
    splitter2 = std::thread([l, r, cut80]() { l->Split(r, cut80); split2Done = true; });
    waitFor([&]() { return leftNode->startCount.load() != before; }, 2000);
  };
  EXPECT(list.Insert(106) == OPN_RESPONSE_SUCCESS, "Insert(106) failed");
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
  ItemRef cut30 = findRef(list, 30);
  static std::atomic<bool> split3Done;
  split3Done = false;
  DLL* l = &list;
  Entry* lEntry = L;
  std::thread splitter3([l, lEntry, cut30]() { l->Split(lEntry, cut30); split3Done = true; });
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
    cout << "  " << label << " entry " << "(" + std::to_string(e->key_min) + ", " + std::to_string(e->key_max.load()) + "]" << ": stCt " << st << ", endCt " << en << ", offset " << off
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
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  Entry* L = list.GetRegistry()->getByKey(10);
  ItemRef cut = findRef(list, 50);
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
    list.Insert(105); // Z: a complete insert on the right half
    zDone = true;
  };
  DLL* l = &list;
  std::thread s([l, L , cut]() { l->Split(L, cut); splitDone = true; });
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
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  Entry* L = list.GetRegistry()->getByKey(10);
  ItemRef cut = findRef(list, 50);
  ItemRef leftR = proper(findRef(list, 100));
  int fired = 0;
  Entry* R = nullptr;
  list.beforeStartIncrement = [&](ItemRef node) {
    if (fired++ != 0 || node != leftR) return;
    DLL* l = &list;
    std::thread s([l, L, &R , cut]() { R = l->Split(L, cut); });
    s.join(); // the whole Split completes while the insert is paused
  };
  EXPECT(list.Insert(105) == OPN_RESPONSE_SUCCESS, "the insert failed");
  list.beforeStartIncrement = nullptr;
  EXPECT(fired >= 1 && R != nullptr, "the Split did not run in the pause");
  if (R == nullptr) return;
  int64_t dl = L->startCount.load()->load() - L->endCount.load()->load() - L->offset.load();
  int64_t dr = R->startCount.load()->load() - R->endCount.load()->load() - R->offset.load();
  cout << "  drift (stCt - endCt - offset): left entry " << dl << ", right entry " << dr << endl;
  EXPECT(dl == 0 && dr == 0, "counter drift after the Split: left " << dl << ", right " << dr << " (TODO-R8)");
}

/// @brief Deviations doc Section 9 test 2 (V1-c): 10,000 random addEntry / removeEntry calls
/// @brief against a sorted-set oracle. Split-like steps shrink the left entry and then addEntry the
/// @brief right one; Merge-like steps grow the left entry and then removeEntry the right one (as Split
/// @brief and Merge do). After each call: registrySize == oracle size, capacity == max(1, size), and
/// @brief every sampled key routes to the oracle's entry.
static void testRegistryOracle()
{
  const int CALLS = 10000;
  cout << "[V1-c] " << CALLS << " random addEntry / removeEntry calls against a sorted-set oracle" << endl;
  Registry<Key> registry;
  std::map<Key, Entry*> oracle; // key_min -> entry; an entry covers (key_min, key_max], the leftmost also INT64_MIN
  Entry* e0 = new Entry(nullptr, nullptr, 0, nullptr, nullptr, KEY_NEG_INF, std::numeric_limits<int64_t>::max());
  registry.addEntry(e0);
  oracle[KEY_NEG_INF] = e0;
  std::mt19937_64 rng(91);
  auto route = [&](Key k) -> Entry* {           // oracle lookup
    auto it = oracle.lower_bound(k);            // first key_min >= k; the owner has key_min < k
    if (it == oracle.begin()) return it->second; // k == INT64_MIN: the leftmost entry (K1)
    return std::prev(it)->second;
  };
  long adds = 0, removes = 0, probes = 0, bad = 0, maxSize = 0;
  for (int call = 0; call < CALLS && bad < 10; call++) {
    bool doAdd = oracle.size() == 1 || rng() % 2 == 0;
    if (doAdd) {
      auto it = oracle.begin();
      std::advance(it, rng() % oracle.size());
      Entry* e = it->second;
      Key lo = e->key_min, hi = e->key_max.load();
      if ((uint64_t)hi - (uint64_t)lo < 3) { call--; continue; }
      Key cut = (Key)((uint64_t)lo + 1 + rng() % ((uint64_t)hi - (uint64_t)lo - 2));
      Entry* ne = new Entry(nullptr, nullptr, 0, nullptr, nullptr, cut, hi);
      e->key_max.store(cut);
      if (!registry.addEntry(ne)) { bad++; cout << "  FAIL: addEntry returned false" << endl; }
      oracle[cut] = ne;
      adds++;
    } else {
      auto it = oracle.begin();
      std::advance(it, 1 + rng() % (oracle.size() - 1)); // a right entry R with a left neighbour
      Entry* R = it->second;
      Entry* L = std::prev(it)->second;
      L->key_max.store(R->key_max.load());
      if (!registry.removeEntry(R)) { bad++; cout << "  FAIL: removeEntry returned false" << endl; }
      oracle.erase(it);
      removes++;
    }
    maxSize = std::max(maxSize, (long)oracle.size());
    RegistryDescriptor<Key>* d = registry.sortedRegistry.load(); // V1-d: the descriptor itself
    if (registry.getSize() != (int)oracle.size() || d->capacity != std::max(1, (int)oracle.size())) {
      bad++;
      cout << "  FAIL: after call " << call << ": registrySize " << registry.getSize() << ", capacity " << d->capacity
           << ", oracle size " << oracle.size() << endl;
    }
    std::vector<Key> keys;
    for (auto& [lo, e] : oracle) { keys.push_back(e->key_max.load()); if (lo != KEY_NEG_INF) keys.push_back(lo + 1); }
    keys.push_back(KEY_NEG_INF);
    for (int i = 0; i < 64; i++) keys.push_back((Key)rng());
    for (Key k : keys) {
      probes++;
      if (registry.getByKey(k) != route(k)) {
        if (bad++ < 10) cout << "  FAIL: after call " << call << ": key " << k << " routes to another entry than the oracle's" << endl;
      }
    }
  }
  cout << "  " << adds << " addEntry, " << removes << " removeEntry, " << probes << " routed keys checked, largest registry "
       << maxSize << " entries" << endl;
  EXPECT(bad == 0, bad << " mismatches against the oracle");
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
    for (Key k : {100, 200, 300}) list.Insert(k);
    Entry* entry = list.GetRegistry()->getByKey(100);
    ItemRef sh = entry->subhead.load();
    int fired = 0;
    list.afterMoveCopy = [&](ItemRef copied) {
      if (!isSTItem(copied) && copied->key == 200 && fired++ == 0) list.Remove(200); // the Delete races the copy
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
  cout << "[R6] insert of 200 paused before its link CAS (left = 100) while MoveNext copies 100, 300 and the ST" << endl;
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
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  L = list.GetRegistry()->getByKey(10);
  R = list.Split(L, findRef(list, 100));
  EXPECT(R != nullptr, "split failed");
  if (R == nullptr) return;
  shR = proper(R->subhead.load());
  ItemRef sh = R->subhead.load();
  std::atomic<bool> paused{false}, unlinked{false};
  OPN_RESPONSE r = OPN_RESPONSE_FAILED;
  list.beforeInsertCAS = [&](ItemRef leftNode, ItemRef) {
    if (leftNode == shR && !paused.exchange(true)) waitFor([&]() { return unlinked.load(); }, 5000);
  };
  list.mergeAfterUnlink = [&]() { unlinked = true; };
  std::thread ins([&]() { r = list.Insert(105, sh); });
  EXPECT(waitFor([&]() { return paused.load(); }, 3000), "the insert did not pause at SH_R");
  list.Merge(L, R); // the insert resumes once the unlink is done
  ins.join();
  list.beforeInsertCAS = nullptr; list.mergeAfterUnlink = nullptr;
  bool found = list.Lookup(105) == OPN_RESPONSE_SUCCESS, linked = walk(list).live.count(105) > 0;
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
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  Entry* L = list.GetRegistry()->getByKey(10);
  Entry* R = list.Split(L, findRef(list, 100));
  EXPECT(R != nullptr, "split failed");
  if (R == nullptr) return;
  ItemRef midST = proper(L->subtail.load()), shL = L->subhead.load();
  bool opsOk = false, helped = false;
  list.mergeBeforeUnlink = [&]() {
    opsOk = list.Insert(105) == OPN_RESPONSE_SUCCESS && list.Lookup(110) == OPN_RESPONSE_SUCCESS
      && list.Lookup(105) == OPN_RESPONSE_SUCCESS;
    helped = !reaches(shL, midST); // a helper unlinked ST_mid; the Merge thread has not
  };
  list.Merge(L, R);
  list.mergeBeforeUnlink = nullptr;
  EXPECT(opsOk, "an insert or find across the boundary failed while Merge was paused");
  EXPECT(helped, "the middle subtail is still linked after client operations ran across the boundary: nothing helped the unlink");
  EXPECT(list.mergeUnlinkHelped, "Merge did not exit its unlink loop through p == nullptr");
  EXPECT(walk(list).live.count(105) > 0 && walk(list).live.count(110) > 0, "keys unreachable after Merge");
}

/// @brief Deviations doc Section 13 : L is the leftmost sublist and holds INT64_MIN. Find(INT64_MIN) must stay
/// @brief true throughout Merge (the middle subtail's keyMax becomes L.keyMin = INT64_MIN, which equals the key).
static void testT()
{
  const Key MINK = std::numeric_limits<Key>::min();
  cout << "[T] non-regression: Find(INT64_MIN) while Merge runs with L the leftmost sublist (200 rounds of Split + Merge, finder thread)" << endl;
  DLL list;
  list.Insert(MINK);
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  std::atomic<bool> stop{false};
  std::atomic<long> misses{0}, probes{0};
  std::thread finder([&]() {
    while (!stop.load()) { probes++; if (list.Lookup(MINK) != OPN_RESPONSE_SUCCESS) misses++; }
  });
  bool inPause = false;
  for (int round = 0; round < 200; round++) {
    Entry* L = list.GetRegistry()->getByKey(MINK);
    Entry* R = list.Split(L, findRef(list, 100));
    if (R == nullptr) { EXPECT(false, "split failed in round " << round); break; }
    list.mergeBeforeUnlink = [&]() { // the middle subtail is transparent and still linked
      if (list.Lookup(MINK) != OPN_RESPONSE_SUCCESS) misses++;
      inPause = true;
    };
    list.Merge(L, R);
    list.mergeBeforeUnlink = nullptr;
  }
  stop = true;
  finder.join();
  EXPECT(inPause, "the pause hook did not run");
  EXPECT(misses.load() == 0, "Find(INT64_MIN) returned false " << misses.load() << " times out of " << probes.load() << " ");
}

/// @brief Deviations doc Section 12, "Search, restart from a frozen head": a Find holding SH_R pauses after its entry
/// @brief check; Merge freezes SH_R; the first item after SH_R is a deleted, still linked item, so every delink CAS on the
/// @brief frozen head fails. Without the re-route the Find loops forever; with it, it finishes at once.
static void testR1Reroute()
{
  cout << "[R1 reroute] Find(150) holding SH_R paused after its entry check while Merge freezes SH_R; first item of R is marked" << endl;
  DLL& list = *new DLL(); // never freed
  for (Key k = 10; k <= 200; k += 10) list.Insert(k);
  Entry* L = list.GetRegistry()->getByKey(10);
  Entry* R = list.Split(L, findRef(list, 100));
  EXPECT(R != nullptr, "split failed");
  if (R == nullptr) return;
  ItemRef sh = R->subhead.load();
  markItem(proper(findRef(list, 110))); // deleted but still linked behind SH_R
  std::atomic<bool> paused{false}, merged{false}, done{false};
  OPN_RESPONSE r = OPN_RESPONSE_FAILED;
  list.afterEntryCheck = [&](ItemRef) { if (!paused.exchange(true)) waitFor([&]() { return merged.load(); }, 5000); };
  std::thread op([&]() { r = list.Lookup(150, sh); done = true; });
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
  EXPECT(r == OPN_RESPONSE_SUCCESS, "Find(150) returned " << r);
}

/// @brief V1-d test 1 (deviations doc Section 15): 16 readers call getByKey on random keys while one writer does
/// @brief 50,000 random Split-like (addEntry, then shrink) and Merge-like (grow, then removeEntry) steps.
/// @brief Run under ASan for use-after-free. A wrong route fails the check.
static void testHp()
{
  cout << "[V1-d] 16 readers, 1 writer, 50,000 random add/remove steps on the registry" << endl;
  Registry<Key>* reg = new Registry<Key>();
  std::vector<Entry*> model;
  const Key TOP = 1000000000;
  Entry* first = new Entry(nullptr, nullptr, 0, nullptr, nullptr, KEY_NEG_INF, TOP);
  reg->addEntry(first);
  model.push_back(first);
  std::atomic<bool> stop{false};
  std::atomic<long> bad{0}, reads{0};
  std::vector<std::thread> readers;
  for (int t = 0; t < 16; t++)
    readers.emplace_back([&, t]() {
      std::mt19937_64 rng(1000 + t);
      while (!stop.load()) {
        Key k = 1 + (Key)(rng() % TOP);
        Entry* e = reg->getByKey(k);
        reads++;
        if (e == nullptr || (e->key_min != KEY_NEG_INF && k <= e->key_min)) bad++;
      }
    });
  std::mt19937_64 rng(7);
  for (int step = 0; step < 50000; step++) {
    size_t i = rng() % model.size();
    bool doSplit = model.size() < 2 || (model.size() < 2000 && rng() % 2 == 0);
    if (doSplit) {
      Entry* e = model[i];
      Key lo = e->key_min == KEY_NEG_INF ? 0 : e->key_min, hi = e->key_max.load();
      if (hi - lo < 4) continue;
      Key mid = lo + (hi - lo) / 2;
      Entry* ne = new Entry(nullptr, nullptr, 0, nullptr, nullptr, mid, hi);
      reg->addEntry(ne);        // ordering rule: before the left entry shrinks
      e->key_max.store(mid);
      model.insert(model.begin() + i + 1, ne);
    } else if (i + 1 < model.size()) {
      Entry* l = model[i]; Entry* r = model[i + 1];
      l->key_max.store(r->key_max.load()); // ordering rule: grow before the right entry is removed
      reg->removeEntry(r);
      model.erase(model.begin() + i + 1);
    }
  }
  stop = true;
  for (auto& th : readers) th.join();
  cout << "  readers: " << reads.load() << " getByKey calls, " << bad.load() << " wrong routes; entries at the end: " << reg->getSize() << endl;
  EXPECT(bad.load() == 0, bad.load() << " getByKey calls returned a wrong entry");
  EXPECT(reg->getSize() == (int) model.size(), "registry size " << reg->getSize() << " differs from the model " << model.size());
}

int main(int argc, char** argv)
{
  std::string which = argc > 1 ? argv[1] : "all";
  if (which == "r1") { Setup<Key>(1, 0); serverAsClients = &noPeers; testR1(); testR1Help(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "t") { Setup<Key>(1, 0); serverAsClients = &noPeers; testT(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "r1reroute") { Setup<Key>(1, 0); serverAsClients = &noPeers; testR1Reroute(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "hp") { Setup<Key>(1, 0); serverAsClients = &noPeers; testHp(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "r6") { testR6(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  if (which == "r3") { testR3(); cout << "SUMMARY: " << failures << " unexplained failure(s)" << endl; std::_Exit(failures == 0 ? 0 : 1); }
  Setup<Key>(1, 0);
  serverAsClients = &noPeers;
  if (which == "all" || which == "c1") testC1();
  if (which == "all" || which == "c6") testC6();
  if (which == "all" || which == "split") { testConcurrentSplit(false); testConcurrentSplit(true); }
  if (which == "all" || which == "merge") testMerge();
  if (which == "all" || which == "registry") testRegistryOracle();
  if (which == "all" || which == "r5") testR5();
  if (which == "all" || which == "r4") testR4();
  if (which == "all" || which == "r8") testR8();
  if (which == "all" || which == "r7") testR7();
  if (which == "all" || which == "r2") testR2(); // last: unfixed, it leaves a Split spinning
  cout << "SUMMARY: " << failures << " unexplained failure(s)";
  for (auto& [todo, n] : known) cout << ", " << n << " check(s) KNOWN as " << todo;
  cout << endl;
  if (stuckThread) std::_Exit(failures == 0 ? 0 : 1); // do not join the spinning Split
  return failures == 0 ? 0 : 1;
}
