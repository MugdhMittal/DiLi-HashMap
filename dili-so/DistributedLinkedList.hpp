#ifndef DISTRIBUTED_LINKED_LIST_HPP
#define DISTRIBUTED_LINKED_LIST_HPP

#include <tuple>
#include <chrono>
#include <algorithm>
#include <set>
#include <math.h>
#ifdef DLL_FAULT_INJECTION
#include <functional>
#endif

#include "Registry.hpp"
#include "services/ServerAsClient.hpp"

namespace GRPC = google::protobuf;
static std::vector<DLL_AM_SERVERClient>* serverAsClients;

template <class Key>
class DistributedLinkedList
{
private:
  // std::atomic<size_t> size = 0;
  Registry<Key> registry;
  /// @brief D6: a Lamport timestamp instead of one global fetch_add counter. ts(new) > ts(left) and ts(new) > ts(successor),
  /// @brief which is all Replay's skip rule needs; <sId, ts> stays unique because the low 16 bits are the thread's id
  inline uint64_t newTs(Item<Key>* l, Item<Key>* s)
  {
    thread_local uint64_t clk = 0; // D6
    clk = std::max({clk, l->ts >> 16, s->ts >> 16}) + 1;
    return (clk << 16) | (uint64_t) myTid();
  }
  /// @brief D6: for an item with no neighbours yet (a new SH or ST): just advances the thread's clock
  inline uint64_t newTs()
  {
    thread_local uint64_t clk = 0; // D6
    clk++;
    return (clk << 16) | (uint64_t) myTid();
  }

  /////////////////////////////////////////////////////////
  //                                                     //
  //        Key type and helpers (spec 1.3, DiLi-SO)     //
  //        Key is the 64-bit so-key (D4)                //
  //                                                     //
  /////////////////////////////////////////////////////////

  // D2: the kind replaces the reserved keys
  inline bool isST(Item<Key>* node) { return node->kind == Kind::ST; }
  inline bool isSH(Item<Key>* node) { return node->kind == Kind::SH; }
  inline bool isReg(Item<Key>* node) { return node->kind == Kind::REG; }
  inline bool isDummy(Item<Key>* node) { return node->kind == Kind::DUMMY; } // D8
  /// @brief D8: node sorts before (key, rank) in the order (so-key, rank). node is a REG or DUMMY item
  inline bool before(Item<Key>* node, const Key& key, int rank)
  {
    return node->key < key || (node->key == key && rankOf(node->kind) < rank);
  }
  /// @brief FIX-R1: Merge froze this subhead (its next is marked). It is never a place to insert
  inline bool isFrozenSH(Item<Key>* properNode) { return isSH(properNode) && isMarkedRef(loadNext(properNode)); }
  /// @brief FIX-R1: unlink a frozen right subhead for Merge: prev -> subtail -> frozen SH becomes prev -> first item after the SH.
  /// @brief Idempotent: any thread may run it, the new value is fixed once the subhead is frozen
  /// @param stRef the ref prev->next held (unmarked) and holds the subtail
  inline bool helpUnlink(Item<Key>* properPrev, Item<Key>* stRef, Item<Key>* frozenSH)
  {
    Item<Key>* expect = stRef;
    return properPrev->next.compare_exchange_strong(expect, getUnmarkedRef(loadNext(getProperItemAddress(frozenSH))));
  }
  /// @brief Counter pointers are re-loaded at every use, never cached across a CAS (spec 1.2.5)
  inline int64_t stCt(Item<Key>* node) { return node->startCount.load()->load(); }
  inline std::atomic<int64_t>* stCtPtr(Item<Key>* node) { return node->startCount.load(); }
  inline std::atomic<int64_t>* endCtPtr(Item<Key>* node) { return node->endCount.load(); }
  /// @brief Search [40], Insert [119]
  inline bool stCovers(Item<Key>* subtail, Key key)
  {
    return !subtail->transparent.load() && key <= subtail->keyMax.load();
  }
  inline void setSTBound(Item<Key>* subtail, Key key)
  {
    subtail->keyMax.store(key);
    subtail->transparent.store(false);
  }
  /// @brief D3: replaces v3's keyMax = keyMin trick, which needs a value below 0 for the
  /// @brief leftmost class
  inline void makeTransparent(Item<Key>* subtail, RegistryValues<Key>*) { subtail->transparent.store(true); }
  inline Key entryMax(RegistryValues<Key>* entry) { return entry->key_max.load(); }
  inline bool hasLeft(RegistryValues<Key>* entry) { return entry->key_min > 0; }
  /// @brief a key in the left neighbour's class
  inline Key leftProbe(RegistryValues<Key>* entry) { return entry->key_min - 1; }

public:
  // For measuring split redos
  int splitCheckCount = 0;

  #ifdef DLL_FAULT_INJECTION
  // Test hooks (spec Section 11, tests 2 and 3)
  int failDelinks = 0; ///< delinkNode fails this many times before it runs
  std::function<void(Item<Key>*)> afterInsertSearch; ///< Runs between Search and the insert CAS
  std::function<void(Item<Key>*, Item<Key>*)> beforeInsertCAS; ///< Runs between [125] and [126] (left_node, newItem)
  std::function<void()> offsetWaitHook; ///< Runs in Split's offset wait [184]-[187] (deviations doc Section 8, test R7)
  std::function<void(Item<Key>*)> beforeStartIncrement; ///< Runs at [122] between the pointer load and fetch_add (test R8)
  std::function<void(Item<Key>*, Key)> afterFindCut; ///< Runs between FindCut and the CAS in Split (test 10)
  std::function<void(Item<Key>*)> afterEntryCheck; ///< Runs in Lookup after the entry check, holding the subhead the search will start from (test R1 re-route)
  std::function<void()> mergeBeforeUnlink; ///< Runs in Merge between the counter walk and the unlink (test R1; after the freeze once FIX-R1 is in)
  std::function<void()> mergeAfterUnlink; ///< Runs in Merge after the unlink, before the offset wait (test R1)
  bool mergeUnlinkHelped = false; ///< Set when Merge's unlink found the middle subtail already unlinked by a helper (test R1)
  std::function<void(Item<Key>*)> afterMoveCopy; ///< Runs in MoveNext after the copy of an item, before the [215] deleted-while-copying check (test R3)
  bool disableD1 = false; ///< Negative variant of test 10
  std::function<void(RegistryValues<Key>*)> beforeBixLoad; ///< Runs in startNode before the bucket index is read (D8 range-guard test)
  bool disableRangeGuard = false; ///< Negative variant of the D8 range-guard test
  static inline thread_local uint64_t hops = 0; ///< D8 hop-count test: nodes visited by LookupSublist on this thread
  static inline std::atomic<uint64_t> phase1Walks{0}; ///< D9 test (A.11 test 1): Phase-1 walks, any thread
  static inline std::atomic<uint64_t> dummyInsertCalls{0}; ///< D8 F1 test (A.10 test 1): insertDummy calls, any thread (fillIndex runs on the background thread)
  #endif

public:
  /// @brief Constructs an empty list and starts the registry
  /// @brief ensure Setup<Key> has been called before calling this
  DistributedLinkedList()
  {
    if (SERVERID == 0)  // Only one server needs to initialize a sublist with head and tail
    {
      // Setup subhead and subtail
      Item<Key>* subHead = NewSubHead();
      Item<Key>* subTail = NewSubTail();

      std::atomic<int64_t>* startCount = new std::atomic<int64_t>(0);
      std::atomic<int64_t>* endCount = new std::atomic<int64_t>(0);

      // The depth-0 class [0, UINT64_MAX]
      RegistryValues<Key>* first = new RegistryValues<Key>(startCount, endCount,
        0, subHead, subTail, 0,
          std::numeric_limits<uint64_t>::max(), 0);
      first->bix.store(new BucketIndex<Key>(0, 0, subHead)); // D8: before the entry is published
      registry.addEntry(first);

      // Get the proper addresses
      Item<Key>* properSH = getProperItemAddress(subHead);
      Item<Key>* properST = getProperItemAddress(subTail);

      properSH->endCount.store(endCount);
      properSH->startCount.store(startCount);
      properST->endCount.store(endCount);
      properST->startCount.store(startCount);

      properSH->next.store(subTail);
      setSTBound(properST, std::numeric_limits<uint64_t>::max());
      fillIndex(first); // D8 F1+: start-up fills the initial entry's index once
    }
  }

  /// Deleted for now until I deal with that stuff
  DistributedLinkedList(const DistributedLinkedList& original) = delete;

  DistributedLinkedList& operator=(const DistributedLinkedList& original) = delete;

  /// @brief Alg. 1 lines 65-73, with v1's semantics
  /// @brief C2: skip the WHOLE run of consecutive marked nodes and swing prev
  /// @brief to the first unmarked successor
  /// @param curr on success, the first live successor
  bool delinkNode(Item<Key>* properPrev, Item<Key>** curr)
  {
    #ifdef DLL_FAULT_INJECTION
    if (failDelinks > 0) {
      failDelinks--;
      return false;
    }
    #endif
    Item<Key>* succ = getUnmarkedRef(loadNext(getProperItemAddress(*curr)));
    // last marked node in succession
    while (isMarkedRef(loadNext(getProperItemAddress(succ))))
      succ = getUnmarkedRef(loadNext(getProperItemAddress(succ)));
    Item<Key>* expect = getUnmarkedRef(*curr);
    if (properPrev->next.compare_exchange_strong(expect, getUnmarkedRef(succ))) {
      *curr = getUnmarkedRef(succ);
      return true;
    }
    return false;
  }

  /// @brief Search: DiLi v3 Alg. 1 lines 23-64
  /// @brief C1: every path that changes curr jumps back to the check at the
  /// @brief loop top. The paper and v1 jump to an advance step instead, which
  /// @brief skips checking one node after a restart or a delink.
  /// @param head a local subhead
  /// @param left_node set to the local predecessor of key
  /// @return nullptr if key is absent (left_node is its predecessor), a local
  /// @return ref holding the key, or a remote ref to continue at
  Item<Key>* LookupSublist(const Key& key, Item<Key>* head, Item<Key>* &left_node, int rank = RANK_REG) // D8: rank of the target
  {
    Item<Key>* properHead = getProperItemAddress(head); // caller guarantees head is local
    if (stCt(properHead) < 0) // [25-26] sublist already moved
      return properHead->newLocation.load();

    Item<Key>* properPrev = properHead;
    left_node = properPrev;
    Item<Key>* curr = loadNext(properPrev); // [28-29]
    Item<Key>* properCurr;
    while (true)
    {
      properCurr = getProperItemAddress(curr); // nodes inside a sublist are local
      #ifdef DLL_FAULT_INJECTION
      hops++; // D8 hop-count test
      #endif
      if (stCt(properCurr) < 0) { // [30-38] moved while walking
        head = registry.getByKey(key)->subhead.load();
        if (getServerId(head) != SERVERID)
          return head; // [38]
        properHead = getProperItemAddress(head); // [32-34]
        properPrev = properHead;
        left_node = properPrev;
        curr = loadNext(properPrev);
        if (stCt(getProperItemAddress(curr)) < 0) // [35-36]
          return properHead->newLocation.load();
        continue; // re-check curr (C1)
      }
      if (isST(properCurr)) { // [39-47] reached a subtail
        if (stCovers(properCurr, key)) // [40-41] Not found, left_node = prev
          return nullptr;
        Item<Key>* stRef = curr; // FIX-R1: the word properPrev->next held
        curr = loadNext(properCurr); // [42] next sublist's subhead
        if (getServerId(curr) != SERVERID) // [43-44] Moved sublist
          return curr;
        if (isFrozenSH(getProperItemAddress(curr))) { // FIX-R1: Merge froze SH_R: help its unlink instead of entering it
          if (!isMarkedRef(stRef) && helpUnlink(properPrev, stRef, curr)) {
            curr = getUnmarkedRef(loadNext(getProperItemAddress(curr))); // the first item after SH_R; re-check it
            continue;
          }
          if (isFrozenSH(properHead)) { // FIX-R1: the head we would restart from is itself frozen: re-route
            head = registry.getByKey(key)->subhead.load();
            if (getServerId(head) != SERVERID)
              return head;
            properHead = getProperItemAddress(head);
          }
          properPrev = properHead; // FIX-R1: restart from the head
          left_node = properPrev;
          curr = loadNext(properPrev);
          if (stCt(getProperItemAddress(curr)) < 0)
            return properHead->newLocation.load();
          continue;
        }
        properHead = getProperItemAddress(curr); // [45-46]
        properPrev = properHead;
        left_node = properPrev;
        curr = loadNext(properPrev); // [47]
        continue; // (C1)
      }
      if (isMarkedRef(loadNext(properCurr))) { // [48-57] curr is logically deleted
        if (delinkNode(properPrev, &curr)) // [49-51] curr = first live successor
          continue; // re-check it (C1)
        if (isFrozenSH(properHead)) { // FIX-R1: a frozen head can never be delinked through: re-route, do not restart from it
          head = registry.getByKey(key)->subhead.load();
          if (getServerId(head) != SERVERID)
            return head;
          properHead = getProperItemAddress(head);
        }
        properPrev = properHead; // [53-54] CAS lost: restart from head
        left_node = properPrev;
        curr = loadNext(properPrev);
        if (stCt(getProperItemAddress(curr)) < 0) // [55-56]
          return properHead->newLocation.load();
        continue; // (C1)
      }
      bool live = stCt(properCurr) >= 0;
      if (live && properCurr->key == key && rankOf(properCurr->kind) == rank) // [58-59] D8: only an item of the target's kind matches
        return curr;
      if (live && !before(properCurr, key, rank)) // [60-61] D8: properCurr sorts after the target
        return nullptr;
      if (!live) // [62-63]
        return properHead->newLocation.load();
      // advance
      properPrev = properCurr;
      left_node = properPrev;
      curr = loadNext(properPrev);
    }
  }

  /// @brief D8: where a search of so-key so in entry's sublist starts: its bucket's dummy.
  /// @return nullptr if entry has no index, if the index no longer covers so (a Split narrowed it: the caller re-routes),
  /// @return or if the bucket's dummy cannot be created because the sublist moved
  Item<Key>* startNode(RegistryValues<Key>* e, Key so)
  {
    #ifdef DLL_FAULT_INJECTION
    if (beforeBixLoad)
      beforeBixLoad(e); // test: a Split runs here
    #endif
    BucketIndex<Key>* x = e->bix.load();
    if (x == nullptr)
      return nullptr;
    bool guard = true;
    #ifdef DLL_FAULT_INJECTION
    guard = !disableRangeGuard;
    #endif
    if (guard && so - x->lo > ((~(Key) 0) >> x->depth)) // D8: e came from a stale snapshot and its index was narrowed by a Split
      return nullptr;
    int j = bucketOf(x, so);
    Item<Key>* d = x->slot[j].load();
    return d != nullptr ? d : initBucket(x, j);
  }

  /// @brief D8: SOL's initialize_bucket, local to one sublist. nullptr if the sublist moved
  Item<Key>* initBucket(BucketIndex<Key>* x, int j)
  {
    int p = parentOf(j);
    Item<Key>* pd = x->slot[p].load();
    if (pd == nullptr)
      pd = initBucket(x, p);
    if (pd == nullptr)
      return nullptr;
    Item<Key>* d = insertDummy(pd, dkey(x, j)); // the new dummy, or the existing one
    if (d == nullptr)
      return nullptr;
    Item<Key>* expect = nullptr;
    x->slot[j].compare_exchange_strong(expect, d); // lose = someone stored the same dummy
    return x->slot[j].load();
  }

  /// @brief D8: an ordinary DiLi insert of a DUMMY with so-key dk, starting at pd. Returns the new or the existing dummy,
  /// @brief nullptr if the sublist moved (every FIX of Insert applies: it is the same code)
  Item<Key>* insertDummy(Item<Key>* pd, Key dk)
  {
    #ifdef DLL_FAULT_INJECTION
    dummyInsertCalls++; // D8 F1 test counter (test build only)
    #endif
    Item<Key>* found = nullptr;
    InsertCore(dk, pd, Kind::DUMMY, &found);
    return found;
  }

  /// @brief D8 F1+: fill every empty slot of a local entry's index, in ascending j. Runs on the background thread only (Split, Merge,
  /// @brief start-up and Phase 0), so it never overlaps a Split, Merge or Move of the same server. Stops early, leaving filled false,
  /// @brief if the sublist moved away
  void fillIndex(RegistryValues<Key>* e)
  {
    BucketIndex<Key>* x = e->bix.load();
    if (x == nullptr || x->filled.load())
      return;
    for (int j = 1; j < (1 << BUCKET_BITS); j++) {
      if (x->slot[j].load() != nullptr)
        continue;
      Item<Key>* d = insertDummy(x->slot[j - 1].load(), dkey(x, j)); // start at the previous slot: any dummy with a smaller key is valid
      if (d == nullptr)
        return; // sublist moved away (stCt < 0): stop, leave filled = false
      Item<Key>* expect = nullptr;
      x->slot[j].compare_exchange_strong(expect, d);
    }
    x->filled.store(true);
  }

  /// @brief D9 (A.11): Phase 1 for one local entry. Walks it (the v1 count, REG items only) only if its count may have crossed a
  /// @brief threshold: the start counter changed pointer since the last walk (fresh: Split's right half, Move-in, start-up, a Merge's L
  /// @brief marked by Phase 2b), or itemCount + delta > split threshold, or itemCount - delta < merge threshold. delta = start
  /// @brief increments since the last walk, which bounds the successful inserts and deletes since then. Background thread only
  /// @return true if the entry was walked
  bool Phase1Count(RegistryValues<Key>* e, int64_t splitThreshold, int64_t mergeThreshold)
  {
    std::atomic<int64_t>* sc = e->startCount.load();
    int64_t now = sc->load();
    if (now < 0)
      return false; // moved away (NEG_INF)
    bool fresh = sc != e->lastCountPtr;
    int64_t delta = fresh ? 0 : now - e->lastCountSc;
    bool walk = fresh
      || (int64_t) e->itemCount + delta > splitThreshold
      || (mergeThreshold > 0 && (int64_t) e->itemCount - delta < mergeThreshold);
    if (!walk)
      return false;
    e->lastCountPtr = sc; // D9: read before the walk: changes made during it fall into the next delta
    e->lastCountSc = now;
    uint64_t n = 0; // unchanged v1 walk: the unmarked regular items, SH -> ST (D8: dummies are not counted)
    Item<Key>* p = getProperItemAddress(loadNext(getProperItemAddress(e->subhead.load())));
    while (p->kind != Kind::ST) {
      if (p->kind == Kind::REG && !isMarkedRef(loadNext(p)))
        n++;
      p = getProperItemAddress(loadNext(p));
    }
    e->itemCount = n;
    #ifdef DLL_FAULT_INJECTION
    phase1Walks++;
    #endif
    return true;
  }

  /// @brief D8 F1+ Phase 0, run before Phase 1 every period: fillIndex for every local entry whose index is not filled
  /// @brief (Move destinations after Switch, and fills that stopped early)
  /// @return the number of fillIndex calls
  int Phase0()
  {
    int calls = 0;
    registry.forEachLocalEntry([&](RegistryValues<Key>* e) {
      BucketIndex<Key>* x = e->bix.load();
      if (x != nullptr && !x->filled.load()) {
        fillIndex(e);
        calls++;
      }
    });
    return calls;
  }

  /// @brief D8: the node where a Find, Remove or Insert of key starts. A client request or an outdated delegate takes the registry's
  /// @brief entry; a valid delegated SH is replaced by the owner's own bucket dummy when its entry has a local subhead.
  /// @return a local start node, or a remote subhead to delegate to (as the entry check did before D8)
  Item<Key>* startFor(Key key, Item<Key>* SH)
  {
    while (true) {
      RegistryValues<Key>* entry = registry.getByKey(key);
      if (SH == nullptr || stCt(getProperItemAddress(SH)) < 0 || isFrozenSH(getProperItemAddress(SH))) { // FIX-R1: a frozen SH re-routes like a moved one
        SH = entry->subhead.load();
        if (getServerId(SH) != SERVERID)
          return SH;
      }
      else if (getServerId(entry->subhead.load()) != SERVERID)
        return SH; // the delegated SH is local but the owner's entry is not: today's path
      Item<Key>* h = startNode(entry, key);
      if (h != nullptr)
        return h;
      Item<Key>* sh = entry->subhead.load();
      if (entry->bix.load() != nullptr && stCt(getProperItemAddress(sh)) < 0)
        return sh; // the sublist moved: Search forwards through newLocation, as before D8
      SH = nullptr; // a Split narrowed the index: take a fresh entry
    }
  }

  /// @brief Find: Alg. 1 lines 74-90. RPC: DelegateLookup
  enum OPN_RESPONSE Lookup(Key key, Item<Key>* SH = nullptr) {
    // Client request or an outdated old delegate. A delegated SH is always local here
    SH = startFor(key, SH); // D8: the bucket's dummy (or the subhead), or a remote subhead to delegate to

    #ifdef DLL_FAULT_INJECTION
    if (afterEntryCheck)
      afterEntryCheck(SH);
    #endif

    int sId = getServerId(SH);
    if (sId != SERVERID)
      return serverAsClients->at(sId).delegateLookup(key, (uint64_t) SH);

    Item<Key>* left_node = nullptr;
    Item<Key>* node = LookupSublist(key, SH, left_node);
    if (node == nullptr)
      return OPN_RESPONSE_FAILED;
    int serverId = getServerId(node);
    if (serverId == SERVERID)
      return OPN_RESPONSE_SUCCESS;
    return serverAsClients->at(serverId).delegateLookup(key, (uint64_t) node);
  }

  /// @brief Remove: Alg. 1 lines 133-136. Find, except the found path calls Delete.
  /// @brief RPC: DelegateRemove
  enum OPN_RESPONSE Remove(Key key, Item<Key>* SH = nullptr) {
    // Client request or an outdated old delegate
    SH = startFor(key, SH); // D8: the bucket's dummy (or the subhead), or a remote subhead to delegate to
    int sId = getServerId(SH);
    if (sId != SERVERID)
      return serverAsClients->at(sId).delegateRemove(key, (uint64_t) SH);

    Item<Key>* left_node = nullptr;
    Item<Key>* node = LookupSublist(key, SH, left_node);
    if (node == nullptr)
      return OPN_RESPONSE_FAILED;
    int serverId = getServerId(node);
    if (serverId == SERVERID)
      return Delete(node, key);
    return serverAsClients->at(serverId).delegateRemove(key, (uint64_t) node);
  }

  /// @brief Insert: Alg. 1 lines 91-99. RPC: DelegateInsert
  enum OPN_RESPONSE Insert(Key key, Item<Key>* SH = nullptr) {
    // Client request or an outdated old delegate
    SH = startFor(key, SH); // D8: the bucket's dummy (or the subhead), or a remote subhead to delegate to
    int sId = getServerId(SH);
    if (sId == SERVERID)
      return InsertInSublist(key, SH);
    return serverAsClients->at(sId).delegateInsert(key, (uint64_t) SH);
  }

  /// @brief C4: where to send an insert after its sublist moved (Alg. 1 lines 113-117).
  /// @brief The printed line 116 dereferences SH->newLoc even when SH is remote.
  Item<Key>* rerouteMoved(Key key)
  {
    Item<Key>* SH = registry.getByKey(key)->subhead.load();
    if (getServerId(SH) == SERVERID && stCt(getProperItemAddress(SH)) < 0)
      return getProperItemAddress(SH)->newLocation.load(); // registry not yet switched here
    return SH; // remote, or local and live
  }

  /// @brief Alg. 1 lines 100-132
  enum OPN_RESPONSE InsertInSublist(Key key, Item<Key>* SH)
  {
    return InsertCore(key, SH, Kind::REG, nullptr);
  }

  /// @brief D8: Insert of a REG item (a client insert) or of a DUMMY (a bucket dummy). A DUMMY never delegates: where a REG insert
  /// @brief would re-route to another server it returns OPN_RESPONSE_NOT_APPLICABLE, and *found is nullptr.
  /// @param found for a DUMMY: the new item, or the existing item (then the result is FAILED)
  enum OPN_RESPONSE InsertCore(Key key, Item<Key>* SH, Kind kind, Item<Key>** found)
  {
    const int rank = rankOf(kind); // D8
    Item<Key>* left_node; // The last node with a lower key
    Item<Key>* right_node; // The node holding the key, or a remote ref
    Item<Key>* temp;
    Item<Key>* properTemp;
    while (true) {
      left_node = nullptr;
      right_node = LookupSublist(key, SH, left_node, rank); // [103]
      if (right_node != nullptr) { // [104-108]
        int newSId = getServerId(right_node);
        if (newSId == SERVERID) { // key already present
          if (found != nullptr) *found = right_node; // D8
          return OPN_RESPONSE_FAILED;
        }
        if (kind == Kind::DUMMY) return OPN_RESPONSE_NOT_APPLICABLE; // D8: the sublist moved
        return serverAsClients->at(newSId).delegateInsert(key, (uint64_t) right_node);
      }

      #ifdef DLL_FAULT_INJECTION
      if (afterInsertSearch)
        afterInsertSearch(left_node);
      #endif

      // [109] temp is re-read here, not taken from Search. If a concurrent insert linked a smaller
      // key j (left < j < key) after left in between, temp is j and the CAS at [126] would link key
      // before j (TODO-R4): FIX-R4 below re-searches in that case.
      temp = loadNext(left_node); // [109]
      #ifdef DLL_DEBUG
        assert(!isST(left_node));
      #endif
      // C6: left was deleted after Search. Without this, the CAS at [126]
      // would replace the marked word and un-delete left.
      if (isMarkedRef(temp)) {
        if (isSH(left_node)) { // FIX-R1: left is a frozen SH: re-route through the registry
          if (kind == Kind::DUMMY) return OPN_RESPONSE_NOT_APPLICABLE; // D8: the caller re-routes
          SH = registry.getByKey(key)->subhead.load();
          if (getServerId(SH) != SERVERID)
            return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
        }
        continue;
      }
      properTemp = getProperItemAddress(temp);
      if ((properTemp->kind == Kind::REG || properTemp->kind == Kind::DUMMY) // FIX-R4: someone linked a smaller item here;
          && before(properTemp, key, rank))                      // (DiLi-SO: the item test is kind REG or DUMMY; D8: order is (so-key, rank))
        continue;                                                // re-search for the true predecessor
      if (properTemp->kind == kind && properTemp->key == key) { // [110-117] already present
        if (stCt(properTemp) >= 0) {
          if (found != nullptr) *found = getItemRef(properTemp); // D8
          return OPN_RESPONSE_FAILED;
        }
        if (kind == Kind::DUMMY) return OPN_RESPONSE_NOT_APPLICABLE; // D8: the sublist moved
        SH = rerouteMoved(key); // C4
        if (getServerId(SH) == SERVERID)
          continue;
        return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
      }
      if (isST(properTemp) && !stCovers(properTemp, key)) { // [118-121] a concurrent Split moved the bound
        SH = loadNext(properTemp);
        if (getServerId(SH) == SERVERID && isFrozenSH(getProperItemAddress(SH))) { // FIX-R1: help Merge's unlink, then re-check
          helpUnlink(left_node, temp, SH);
          continue;
        }
        if (getServerId(SH) != SERVERID) { // C5
          if (kind == Kind::DUMMY) return OPN_RESPONSE_NOT_APPLICABLE; // D8
          return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
        }
        continue;
      }

      // Try one round of insert at left_node
      // [122] FIX-R8: count the start on the pair left_node holds after the increment
      std::atomic<int64_t>* sc;
      std::atomic<int64_t>* ec;
      while (true) { // FIX-R8
        sc = left_node->startCount.load();
        ec = left_node->endCount.load();
        #ifdef DLL_FAULT_INJECTION
        if (beforeStartIncrement)
          beforeStartIncrement(left_node); // test R8: between the pointer load and fetch_add
        #endif
        sc->fetch_add(1);
        if (left_node->startCount.load() == sc) break;   // pointer stable after the increment: counted where it belongs
        ec->fetch_add(1);                           // a walk moved it: balance the old pair, then retry
      }
      if (sc->load() < 0) { // [123-124] -> lines 113-117, on the counter the loop settled on
        if (kind == Kind::DUMMY) return OPN_RESPONSE_NOT_APPLICABLE; // D8: the sublist moved
        SH = rerouteMoved(key); // C4
        if (getServerId(SH) == SERVERID)
          continue;
        return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
      }

      Item<Key>* newItem = new Item<Key>(key, kind); // [125] D8: kind
      newItem->ts = newTs(left_node, properTemp); // D6: after temp is read at [109], before the CAS
      newItem->sId = SERVERID;
      newItem->next.store(temp);  // Point newItem to my next
      newItem->startCount.store(stCtPtr(left_node)); // TODO-R2: re-copied after the CAS (FIX-R2)
      newItem->endCount.store(endCtPtr(left_node));
      // FIX-R6: newLocation stays nullptr here; it is installed after the link CAS (below)

      #ifdef DLL_FAULT_INJECTION
      if (beforeInsertCAS)
        beforeInsertCAS(left_node, newItem);
      #endif

      if (left_node->next.compare_exchange_strong(temp, getItemRef(newItem))) { // [126] linearization point
        // FIX-R2: a Split/Merge walk may have re-pointed left_node after we copied its counters.
        std::atomic<int64_t>* s;
        std::atomic<int64_t>* e;
        do {
          s = left_node->startCount.load();
          e = left_node->endCount.load();
          newItem->startCount.store(s);
          newItem->endCount.store(e);
        } while (left_node->startCount.load() != s || left_node->endCount.load() != e);
        // v1/v3 code from here on is unchanged: replicate if newLocation != nullptr, else endCount++
        // FIX-R6: read left's newLocation only now, after the link, and race MoveNext for newItem's claim
        Item<Key>* ln = left_node->newLocation.load();
        Item<Key>* expectNull = nullptr;
        if (ln != nullptr && (uint64_t) ln != MOVE_CLAIM
            && newItem->newLocation.compare_exchange_strong(expectNull, ln)) // [127-128] Move in progress: replicate
        {
          // endCount++ happens in ReplayReceiveInsertAfter
          serverAsClients->at(getServerId(ln)).repInsertAfter(
            left_node->ts,
            left_node->sId,
            (uint64_t) ln,
            newItem->ts,
            newItem->sId,
            (uint64_t) getItemRef(newItem),
            key,
            (int) kind); // D8
        }
        else
        {
          endCtPtr(left_node)->fetch_add(1); // [129-130]
        }
        if (found != nullptr) *found = getItemRef(newItem); // D8
        return OPN_RESPONSE_SUCCESS;
      }
      endCtPtr(left_node)->fetch_add(1); // [132] CAS lost
      delete newItem; // never published
    }
  }

  uint64_t Next(Key key, Item<Key>* SH = nullptr)
  {
    // unused in sorted list
    return 0;
  }

  /// @brief Find the clone of the item identified by <sId, ts>, starting at its
  /// @brief expected location. Alg. 2 lines 232-235
  /// @return proper address of the clone
  Item<Key>* findByIdentity(Item<Key>* startLoc, int sId, uint64_t itemTs)
  {
    Item<Key>* properPrev = getProperItemAddress(startLoc);
    while (properPrev->ts != itemTs || properPrev->sId != sId)
    {
      properPrev = getProperItemAddress(loadNext(properPrev));
      if (isST(properPrev)) // not cloned yet: spin from the start (inherited busy wait)
        properPrev = getProperItemAddress(startLoc);
    }
    return properPrev;
  }

  /// @brief Replay: Alg. 2 lines 254-268. Insert (key, <itemSid, itemTs>) after prev,
  /// @brief skipping items whose ts >= compTs (they were inserted at the same place later)
  /// @param properPrev proper address
  /// @return ref of the new item
  Item<Key>* Replay(Item<Key>* properPrev, uint64_t compTs, Key key, int itemSid,
    uint64_t itemTs, bool isMarked, Kind kind = Kind::REG) // D8: kind
  {
    while (true)
    {
      Item<Key>* properCurr = properPrev;
      Item<Key>* properCurrPrev;
      do // [257-260]
      {
        properCurrPrev = properCurr;
        properCurr = getProperItemAddress(loadNext(properCurr));
      } while(properCurr->ts >= compTs && !isST(properCurr));

      Item<Key>* temp = loadNext(properCurrPrev); // keep currPrev's own mark bit
      Item<Key>* newItem = new Item<Key>(key, kind); // [262-264] D8: kind
      newItem->next.store(isMarked ? getMarkedRef(getUnmarkedRef(temp)) : getUnmarkedRef(temp));
      newItem->startCount.store(stCtPtr(properCurrPrev));
      newItem->endCount.store(endCtPtr(properCurrPrev));
      newItem->newLocation.store(properCurrPrev->newLocation.load());
      newItem->sId = itemSid;
      newItem->ts = itemTs;
      Item<Key>* newRef = getItemRef(newItem, isMarkedRef(temp)); // [265-266]
      if (properCurrPrev->next.compare_exchange_strong(temp, newRef)) // [267]
        return getItemRef(newItem);
      delete newItem;
    }
  }

  /// @brief RepInsertRecv: Alg. 2 lines 231-236. The reply's oldLocation is set to
  /// @brief itemOldLocation by the handler (C8)
  uint64_t ReplicateInsertAfterReceive(Item<Key>* prevNewLoc, Key key,
    int prevSid, uint64_t prevTs, int itemSid, uint64_t itemTs, Kind kind = Kind::REG) // D8: kind
  {
    Item<Key>* properPrev = findByIdentity(prevNewLoc, prevSid, prevTs);
    return (uint64_t) Replay(properPrev, itemTs, key, itemSid, itemTs, false, kind);
  }

  /// @brief RepDeleteRecv: Alg. 2 lines 237-244. Here "prev" names the deleted item itself.
  /// @brief The reply's oldLocation is set to itemOldLocation by the handler (C8)
  void ReplicateDeleteReceive(Item<Key>* prevNewLoc, int prevSid, uint64_t prevTs)
  {
    Item<Key>* properPrev = findByIdentity(prevNewLoc, prevSid, prevTs);
    Item<Key>* temp;
    while (true)
    {
      temp = loadNext(properPrev);
      // marking an already marked word is a no-op success
      if (properPrev->next.compare_exchange_strong(temp, getMarkedRef(temp)))
        break;
    }
  }

  /// @return Creates a new SubHead (D2: kind SH, key field unused)
  Item<Key>* NewSubHead() {
    Item<Key>* SH = new Item<Key>(0, Kind::SH);
    SH->sId = SERVERID;
    SH->ts = newTs(); // D6
    return getItemRef(SH);
  }
  /// @return Creates a new SubTail (D2: kind ST, key field unused)
  Item<Key>* NewSubTail() {
    Item<Key>* ST = new Item<Key>(0, Kind::ST);
    ST->sId = SERVERID;
    ST->ts = newTs(); // D6
    return getItemRef(ST);
  }

  /// @brief Delete: Alg. 1 lines 137-163. Marks node as deleted, then unlinks it via Search
  /// @param node Item<Key>* to delete
  /// @return OPN_RESPONSE_SUCCESS if deletion actually occured. OPN_RESPONSE_FAILED otherwise
  OPN_RESPONSE Delete(Item<Key>* node, Key key)
  {
    OPN_RESPONSE result = OPN_RESPONSE_FAILED;
    Item<Key>* properNode = getProperItemAddress(node);
    if (isMarkedRef(loadNext(properNode))) // [139-140]
      return OPN_RESPONSE_FAILED;
    // [141] FIX-R8: count the start on the pair the item holds after the increment
    std::atomic<int64_t>* sc;
    std::atomic<int64_t>* ec;
    while (true) { // FIX-R8
      sc = properNode->startCount.load();
      ec = properNode->endCount.load();
      sc->fetch_add(1);
      if (properNode->startCount.load() == sc) break;   // pointer stable after the increment: counted where it belongs
      ec->fetch_add(1);                           // a walk moved it: balance the old pair, then retry
    }

    if (sc->load() < 0) // [142-144] moved: replay at the new location (the counter the loop settled on)
    {
      Item<Key>* newLocation = properNode->newLocation.load();
      return serverAsClients->at(getServerId(newLocation)).delegateDelete(key,
        (uint64_t) newLocation);
    }

    while (true) // [145-159]
    {
      Item<Key>* next = loadNext(properNode);
      if (isMarkedRef(next)) { // a concurrent Delete won
        endCtPtr(properNode)->fetch_add(1);
        break;
      }
      if (properNode->next.compare_exchange_strong(next, getMarkedRef(next))) // [152] linearization point
      {
        result = OPN_RESPONSE_SUCCESS;
        Item<Key>* newLocation = properNode->newLocation.load();
        if (newLocation != nullptr && (uint64_t) newLocation != MOVE_CLAIM) // [154-156] Move in progress: replicate; FIX-R6: MOVE_CLAIM counts as nullptr, MoveNext's [215] re-check sends the RepDelete
        {
          // endCount++ happens in ReplayReceiveDelete
          serverAsClients->at(getServerId(newLocation)).repDelete(
            (uint64_t) newLocation,
            (uint64_t) getItemRef(properNode),
            properNode->ts,
            properNode->sId);
        }
        else
        {
          endCtPtr(properNode)->fetch_add(1); // [157-158]
        }
        break;
      }
    }

    // [160-162] Delink: physical unlink via Search
    Item<Key>* SH = startFor(key, nullptr); // D8: from the bucket's dummy, not from the subhead (a remote subhead comes back as is)
    if (getServerId(SH) == SERVERID) { // guard added (C3)
      Item<Key>* left_node = nullptr;
      LookupSublist(key, SH, left_node);
    }

    return result;
  }

  // /// @brief While a Move operation may be undergoing, Size() may be incorrect.
  // /// @brief Do not rely on this for the true size of the list.
  // /// @return Size of the list
  // int Size()
  // {
  //   return size.load(std::memory_order_acquire);
  // }

  /// @brief Move: source server (owner), background thread. Alg. 2 lines 202-210
  /// @brief Move breakdown (timestamps on the background thread only, no algorithm change): the last Move's phases
  struct MoveStats
  {
    uint64_t items = 0, dummies = 0; ///< items copied by MoveNext (REG, DUMMY); an item replicated by an insert instead is not counted
    uint64_t copyNs = 0; ///< MoveSH through the end of MoveNext [204]-[206]
    uint64_t quiesceNs = 0, casAttempts = 0; ///< the quiescence wait [207]-[209]
    uint64_t switchNs = 0; ///< Switch [210]
    uint64_t totalNs = 0;
  } lastMove;

  bool Move(RegistryValues<Key>* entry, int newServerId)
  {
    auto moveT0 = std::chrono::steady_clock::now(); // Move breakdown
    lastMove = MoveStats();
    #ifdef DLL_DEBUG
    int movedItems = 1;
    #endif
    Item<Key>* properHead = getProperItemAddress(entry->subhead.load());
    Item<Key>* remoteSH = (Item<Key>*) serverAsClients->at(newServerId).moveSH(
      properHead->sId, properHead->ts, entryMax(entry), entry->itemCount); // [204]
    if (remoteSH == nullptr) // R9: moveSH failed before anything changed; abort cleanly
      return false;
    properHead->newLocation.store(remoteSH); // [205]
    MoveItem(remoteSH, loadNext(properHead), newServerId // [206]
      #ifdef DLL_DEBUG
      , movedItems
      #endif
    );
    #ifdef DLL_DEBUG
    // Helps test Replicates
    // std::this_thread::sleep_for(std::chrono::seconds(10));
    #endif
    auto moveT1 = std::chrono::steady_clock::now(); // Move breakdown
    // [207-209] wait for a quiescent instant. Not lock-free (inherited): TODO-P1
    while (true) {
      int64_t counterTemp = entry->endCount.load()->load() + entry->offset.load();
      lastMove.casAttempts++;
      if (entry->startCount.load()->compare_exchange_strong(counterTemp, NEG_INF))
        break;
    }
    auto moveT2 = std::chrono::steady_clock::now(); // Move breakdown
    #ifdef DLL_DEBUG
        // std::this_thread::sleep_for(std::chrono::seconds(20));
        std::cout << "\33[33mNow calling Switch...\33[0m" << std::endl;
      #endif
    Switch(entry, newServerId); // [210]
    auto moveT3 = std::chrono::steady_clock::now(); // Move breakdown
    lastMove.copyNs = std::chrono::duration_cast<std::chrono::nanoseconds>(moveT1 - moveT0).count();
    lastMove.quiesceNs = std::chrono::duration_cast<std::chrono::nanoseconds>(moveT2 - moveT1).count();
    lastMove.switchNs = std::chrono::duration_cast<std::chrono::nanoseconds>(moveT3 - moveT2).count();
    lastMove.totalNs = std::chrono::duration_cast<std::chrono::nanoseconds>(moveT3 - moveT0).count();
    return true;
  }

  /// @brief MoveNext: Alg. 2 lines 211-219, written as a loop instead of recursion.
  /// @brief Copies every node after the SH, including marked ones, up to and including the ST.
  void MoveItem(Item<Key>* remoteRef, Item<Key>* currRef, int newServerId
    #ifdef DLL_DEBUG
    , int &movedItems
    #endif
  )
  {
    while (true)
    {
      Item<Key>* properCurr = getProperItemAddress(currRef);
      Item<Key>* expectNull = nullptr; // FIX-R6: claim the item before copying it
      if (properCurr->newLocation.compare_exchange_strong(expectNull, (Item<Key>*) MOVE_CLAIM)) // [212] not yet copied by a replicate
      {
        bool isDeletedTemp = isMarkedRef(loadNext(properCurr)); // [213]
        // Send Move
        uint64_t response = 0;

        // TODO: Move to dedicated test file
        #ifdef DLL_DEBUG
            std::cout << "\33[34mMoving item: " << properCurr
              << " with key: " << (isST(properCurr) ? "ST_KEY" :  std::to_string(properCurr->key))
              << " after remoteRef: " << remoteRef << "\33[0m" << std::endl;
        #endif

        if (isST(properCurr)) // [214] ST: carries its next
        {
          response = serverAsClients->at(newServerId).moveST(
            properCurr->key,
            (uint64_t) remoteRef,
            false,
            (uint64_t) getUnmarkedRef(loadNext(properCurr)),
            properCurr->sId,
            properCurr->ts
          );
        }
        else
        {
          response = serverAsClients->at(newServerId).moveItem(
            properCurr->key,
            (uint64_t) remoteRef,
            isDeletedTemp,
            properCurr->sId,
            properCurr->ts,
            (int) properCurr->kind // D8
          );
        }

        if (response == 0) { // R9: mid-copy failure after MoveSH; do not leave half-state
          LOG(ERROR) << "R9 mid-copy failure peer=" << newServerId
                     << " rpc=" << (isST(properCurr) ? "MoveST" : "MoveItem")
                     << " sublist=" << (uint64_t)currRef;
          std::_Exit(EXIT_FAILURE);
        }
        properCurr->newLocation.store((Item<Key>*) response);
        if (!isST(properCurr)) { // Move breakdown
          if (properCurr->kind == Kind::REG) lastMove.items++;
          else lastMove.dummies++;
        }

        // TODO: Move to dedicated test file
        #ifdef DLL_DEBUG
        std::cout << "\33[34mMove success: " << (response != 0)
          << ". Attempted movedItem count: "
          << (++movedItems) << "\33[0m" << std::endl;
        #endif

        #ifdef DLL_FAULT_INJECTION
        if (afterMoveCopy)
          afterMoveCopy(properCurr); // test R3: a Delete lands between the copy and the check
        #endif

        if (isMarkedRef(loadNext(properCurr)) != isDeletedTemp) // [215-216] deleted while copying
        {
          // FIX-R3: fromMove, so the reply does not count an end for a start MoveNext never took
          serverAsClients->at(newServerId).repDelete(
            response,
            (uint64_t) getItemRef(properCurr),
            properCurr->ts,
            properCurr->sId,
            true);
        }
      }

      if (isST(properCurr)) // [217-218]
        return;
      // [219] (v1 reuses the old remoteRef here; the paper is followed)
      remoteRef = properCurr->newLocation.load();
      currRef = loadNext(properCurr); // FIX-R6: an insert linking after properCurr from here on reads newLocation after its link and claims or replicates
    }
  }

  /// @brief switchNextST: Alg. 2 lines 303-309
  bool switchNextOfSL(Item<Key>* leftST, Item<Key>* newSH) {
    leftST = getProperItemAddress(leftST);
    // [304] FIX-R8: count the start on the pair the subtail holds after the increment
    std::atomic<int64_t>* sc;
    std::atomic<int64_t>* ec;
    while (true) { // FIX-R8
      sc = leftST->startCount.load();
      ec = leftST->endCount.load();
      sc->fetch_add(1);
      if (leftST->startCount.load() == sc) break;   // pointer stable after the increment: counted where it belongs
      ec->fetch_add(1);                           // a walk moved it: balance the old pair, then retry
    }
    if(sc->load() < 0) // [305], on the counter the loop settled on
      return false;
    leftST->next.store(newSH);
    endCtPtr(leftST)->fetch_add(1);
    return true;
  }

  /// @brief SwitchPrevSubtailLeftRecv: Alg. 2 SwitchSTRecv, lines 295-302
  Item<Key>* switchPrevSTNext(Key key_min, Item<Key>* newSH) {
    RegistryValues<Key>* leftEntry = registry.getByKey(key_min);
    Item<Key>* leftSH = leftEntry->subhead.load();
    int leftSId = getServerId(leftSH);
    if (leftSId == SERVERID) {
      if(switchNextOfSL(leftEntry->subtail.load(), newSH))
        return nullptr;
      else
        return getProperItemAddress(leftSH)->newLocation.load();
    }
    else
      return leftSH;
  }

  /// @brief Switch: source server, background thread. Alg. 2 lines 274-290
  void Switch(RegistryValues<Key>* entry, int newSId)
  {
    Item<Key>* head = entry->subhead.load();
    if (head == nullptr) return;
    Item<Key>* newSH = getProperItemAddress(head)->newLocation.load(); // [275]
    if (newSH == nullptr) return; // R9: guard against null newSH in all cases
    if (hasLeft(entry)) { // [276-286] re-link the left neighbour's ST
      RegistryValues<Key>* leftEntry = registry.getByKey(leftProbe(entry));
      Item<Key>* leftSH = leftEntry->subhead.load();
      bool response = false;
      int leftSId;
      // Change next pointer of previous subtail present in leftEntry
      while(response == false)
      {
        leftSId = getServerId(leftSH);
        if (leftSId == SERVERID) {
          response = switchNextOfSL(leftEntry->subtail.load(), newSH);
          // C9: left neighbour moved meanwhile; follow it.
          // The paper retries the same local ST forever.
          if (!response) {
            leftSH = getProperItemAddress(leftSH)->newLocation.load();
            if (leftSH == nullptr) return;
          }
        }
        else {
          Item<Key>* latestSH = (Item<Key>*)serverAsClients->at(leftSId).switchPrevSubtailLeft(
            (int64_t) leftProbe(entry), (uint64_t) newSH);
          if(latestSH == nullptr)
            response = true;
          else
            leftSH = latestSH;
        }
      }
    }
    // Change registry everywhere
    // Switch current server first
    entry->subhead.store(newSH); // [287]

    for (int i = 0; i < AMOUNTOFSERVERS; i++) { // [288-290]
      if (i != SERVERID && i != newSId)
        serverAsClients->at(i).switchServer((int64_t)entryMax(entry), (uint64_t)newSH);
    }

    // Switch new server last
    serverAsClients->at(newSId).switchServer((int64_t)entryMax(entry), (uint64_t)newSH);

    // TODO: Mark sublist for deletion (TODO-M1)

  }

  /// @brief MoveSHRecv: destination server. Alg. 2 lines 220-230
  Item<Key>* MoveSHReceive(int itemSid, uint64_t itemTs,
    int64_t keyMax, uint64_t listSize)
  {
    std::atomic<int64_t>* newStartCount = new std::atomic<int64_t>(0);
    std::atomic<int64_t>* newEndCount = new std::atomic<int64_t>(0);
    Item<Key>* ST = NewSubTail();
    Item<Key>* properST = getProperItemAddress(ST);
    setSTBound(properST, keyMax); // ST.keyMax = keyMax, not transparent
    properST->startCount.store(newStartCount);
    properST->endCount.store(newEndCount);
    // SH keeps the SOURCE identity
    Item<Key>* properSH = new Item<Key>(0, Kind::SH);
    properSH->sId = itemSid;
    properSH->ts = itemTs;
    properSH->startCount.store(newStartCount);
    properSH->endCount.store(newEndCount);
    properSH->next.store(ST); // pre-publication store

    RegistryValues<Key>* entry = registry.getByKey(keyMax); // this server's lazily replicated entry
    entry->subtail.store(ST);
    entry->bix.store(new BucketIndex<Key>(entry->depth.load(), entry->key_min, getItemRef(properSH))); // D8: dummies arrive as items
    entry->offset.store(0);
    entry->startCount.store(newStartCount);
    entry->endCount.store(newEndCount);
    entry->itemCount = listSize; // v1 extra, used by the balancer
    return getItemRef(properSH);
  }

  /// @brief MoveItemRecv: Alg. 2 lines 245-253
  Item<Key>* MoveReceive(Item<Key>* prev, Key key, bool isMarked,
    int itemSid, uint64_t itemTs, Kind kind = Kind::REG) // D8: kind
  {
    Item<Key>* properPrev = getProperItemAddress(prev);
    return Replay(properPrev, properPrev->ts, key, itemSid, itemTs, isMarked, kind); // [253]
  }

  /// @brief MoveSTRecv: Alg. 2 lines 245-252
  Item<Key>* MoveSubTailReceive(Item<Key>* prev, Key key, bool isMarked,
    int itemSid, uint64_t itemTs, Item<Key>* subTailNext)
  {
    // the key field of a subtail is unused (D2)
    Item<Key>* properCurr = getProperItemAddress(prev);
    // [247-250] C7: printed `curr == curr->next` is a typo for `=`
    do
    {
      properCurr = getProperItemAddress(loadNext(properCurr));
    } while(!isST(properCurr));

    properCurr->next.store(subTailNext); // [251] the clone's ST now links to the next sublist
    return getItemRef(properCurr); // [252]
  }

  /// @brief SwitchServerRecv: Alg. 2 lines 291-294
  bool SwitchReceive(Key key_max, Item<Key>* newSH)
  {
    RegistryValues<Key>* entry = registry.getByKey(key_max);
    entry->subhead.store(newSH);
    entry->lastMove = std::chrono::high_resolution_clock::now(); // v1 extra, used by the balancer
    return true;
  }

  inline uint64_t GetSize() {

    return registry.getListSize();
  }

  /// @brief RegisterSublistRecv. Used by Split to adjust registry globally
  /// @param cutKey last so-key of the left half
  /// @param newDepth depth of both halves
  /// @param isInit server 0 announces the depth-0 sublist (v1's keyMin = INT64_MIN message)
  bool RegisterSublist(Key cutKey, Item<Key>* rightSH, int newDepth, bool isInit) {
    // Initialization
    if (isInit) {
      RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(nullptr, nullptr, 0,
        rightSH, nullptr, 0, std::numeric_limits<uint64_t>::max(), 0);
      registry.addEntry(newRegistryValue);
      return true;
    }
    // Split
    RegistryValues<Key>* leftEntry = registry.getByKey(cutKey); // the not-yet-split parent entry here

    RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(nullptr,
      nullptr, 0, rightSH, nullptr, cutKey + 1, leftEntry->key_max.load(), newDepth);
    registry.addEntry(newRegistryValue);

    leftEntry->key_max.store(cutKey); // after addEntry (ordering rule, Section 3)
    leftEntry->depth.store(newDepth);
    return true;
  }

  /// @brief FindCut: the last live node with key <= cutKey: a regular item, or the SH
  /// @brief if the left half is empty
  /// @brief D8: where FindCut starts: the dummy of bucket B/2 - 1 of the entry's current index (the subhead if the index
  /// @brief is missing or the sublist moved). Everything left of it holds so-keys below the cut
  Item<Key>* cutStart(RegistryValues<Key>* entry)
  {
    BucketIndex<Key>* x = entry->bix.load();
    if (x == nullptr)
      return entry->subhead.load();
    int j = (1 << (BUCKET_BITS - 1)) - 1; // B/2 - 1
    Item<Key>* d = x->slot[j].load();
    if (d == nullptr)
      d = initBucket(x, j);
    return d != nullptr ? d : entry->subhead.load();
  }

  Item<Key>* FindCut(Item<Key>* head, Key cutKey)
  {
    while (true) {
      Item<Key>* properPrev = getProperItemAddress(head);
      Item<Key>* curr = loadNext(properPrev);
      bool restart = false;
      while (!restart) {
        Item<Key>* properCurr = getProperItemAddress(curr);
        if (isST(properCurr))
          return getItemRef(properPrev);
        if (isMarkedRef(loadNext(properCurr))) {
          if (!delinkNode(properPrev, &curr)) // delinkNode advanced curr on success
            restart = true;
          continue;
        }
        if (properCurr->key > cutKey)
          return getItemRef(properPrev);
        properPrev = properCurr;
        curr = loadNext(properCurr);
      }
    }
  }

  /// @brief Split at the dyadic midpoint (spec Section 5). Runs on the owner's background
  /// @brief thread. Cuts entry's class [lo, hi] into [lo, cutKey] and [cutKey + 1, hi]. The bound
  /// @brief is fixed by the class, so the cut item is found rather than chosen.
  /// @return The new registry value, or nullptr if the cut item was deleted (caller retries)
  /// @return or the class has a single key
  RegistryValues<Key>* Split(RegistryValues<Key>* entry)
  {
    int l = entry->depth.load();
    if (l == 64) // a single-key class cannot be cut
      return nullptr;
    if (l + 1 + BUCKET_BITS > 64) { // D8: a class this deep cannot hold a bucket index (L1 note)
      std::cout << "D8: a class of depth " << l << " cannot split further with bucket_bits = " << BUCKET_BITS << " (L1)" << std::endl;
      return nullptr;
    }
    Key cutKey = entry->key_max.load() - (Key(1) << (63 - l)); // last so-key of the left half
    std::atomic<int64_t>* newStartCount = new std::atomic<int64_t>(0);
    std::atomic<int64_t>* newEndCount = new std::atomic<int64_t>(0);
    splitCheckCount = 0;

    Item<Key>* SH = NewSubHead();
    Item<Key>* properSH = getProperItemAddress(SH);
    properSH->startCount.store(newStartCount);
    properSH->endCount.store(newEndCount);
    Item<Key>* node = FindCut(cutStart(entry), cutKey); // D8: from the dummy of bucket B/2 - 1, not from the subhead
    Item<Key>* properNode = getProperItemAddress(node);
    Item<Key>* ST = NewSubTail();
    Item<Key>* properST = getProperItemAddress(ST);
    properST->next.store(SH);
    properST->startCount.store(stCtPtr(properNode));
    properST->endCount.store(endCtPtr(properNode));
    setSTBound(properST, cutKey); // NOT node->key (DiLi uses sItem->key)

    #ifdef DLL_FAULT_INJECTION
    if (afterFindCut)
      afterFindCut(properNode, cutKey);
    #endif

    Item<Key>* next;
    while (true)
    {
      next = loadNext(properNode);
      if(isMarkedRef(next)) { // If marked, split cannot succeed as node can get delinked
        delete newStartCount;
        delete newEndCount;
        delete properST;
        delete properSH;
        return nullptr;
      }
      Item<Key>* properNext = getProperItemAddress(next);
      bool checkD1 = true;
      #ifdef DLL_FAULT_INJECTION
      checkD1 = !disableD1;
      #endif
      if (checkD1 && !isST(properNext) && properNext->key <= cutKey) { // D8: a REG item or a dummy
        // D1: a key <= cutKey was inserted after FindCut: find the new last item <= cutKey
        node = FindCut(cutStart(entry), cutKey);
        properNode = getProperItemAddress(node);
        continue;
      }
      properSH->next.store(next); // pre-publication store
      properST->ts = newTs(properNode, properNext); // D6
      properSH->ts = newTs(properST, properNext); // D6
      // all items of one sublist share these
      properST->startCount.store(stCtPtr(properNode));
      properST->endCount.store(endCtPtr(properNode));
      // The cut: node -> ST -> SH -> next
      if (properNode->next.compare_exchange_strong(next, ST))
        break;
    }

    // DiLi [177-183] the right half takes the new counters, SH - old ST. TODO-R2
    Item<Key>* curr = loadNext(properSH);
    Item<Key>* properPrev;
    do
    {
      properPrev = getProperItemAddress(curr);
      properPrev->startCount.store(newStartCount);
      properPrev->endCount.store(newEndCount);
      curr = loadNext(properPrev);
    } while (!isST(properPrev));

    int64_t a1, a2; // DiLi [184-187] TODO-P1
    do // FIX-R7
    {
      splitCheckCount++;
      // FIX-R7: all end counters first, then all start counters
      int64_t e1 = newEndCount->load(),  e2 = properNode->endCount.load()->load();
      #ifdef DLL_FAULT_INJECTION
      if (offsetWaitHook)
        offsetWaitHook(); // test R7: between the end reads and the start reads
      #endif
      int64_t s1 = newStartCount->load(), s2 = properNode->startCount.load()->load();
      a1 = s1 - e1;  a2 = s2 - e2;
    } while (a1 + a2 != entry->offset.load());

    RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(newStartCount,
      newEndCount, a1, SH, getItemRef(properPrev), cutKey + 1, entry->key_max.load(), l + 1);
    newRegistryValue->itemCount = 0; // the background thread sets it
    // D8 F1: both halves start from the old index's dummies. Old bucket j sits at 2j in its half (j < B/2: left; j >= B/2: right,
    // at 2(j - B/2)); the new indexes are filled here while still private, before they are published
    BucketIndex<Key>* oldIx = entry->bix.load();
    if (oldIx != nullptr && (oldIx->depth != l || oldIx->lo != entry->key_min)) // D8 F1: not this class's index: nothing to carry
      oldIx = nullptr;
    const int B = 1 << BUCKET_BITS;
    BucketIndex<Key>* rightIx = new BucketIndex<Key>(l + 1, cutKey + 1, SH); // D8 F1: slot[0] = SH_new
    BucketIndex<Key>* leftIx = new BucketIndex<Key>(l + 1, entry->key_min, entry->subhead.load()); // D8 F1: slot[0] = SH_left
    if (oldIx != nullptr) {
      for (int j = 1; j < B / 2; j++)
        leftIx->slot[2 * j].store(oldIx->slot[j].load()); // D8 F1
      for (int j = B / 2 + 1; j < B; j++)
        rightIx->slot[2 * (j - B / 2)].store(oldIx->slot[j].load()); // D8 F1
    }
    newRegistryValue->bix.store(rightIx); // D8: before the entry is published

    registry.addEntry(newRegistryValue); // right-half slots; doubles if l+1 > d

    entry->offset.store(a2);
    entry->key_max.store(cutKey); // after addEntry (ordering rule, Section 3)
    entry->subtail.store(ST);
    entry->depth.store(l + 1);
    entry->bix.store(leftIx); // D8: after the left half's hi and depth are updated (D8 F1: built above)
    fillIndex(entry); // D8 F1+: right after both new indexes are published
    fillIndex(newRegistryValue); // D8 F1+

    for (int i = 0; i < AMOUNTOFSERVERS; i++) { // synchronous, as in v1
      if (i != SERVERID) {
        serverAsClients->at(i).registerSublist((int64_t) cutKey, (uint64_t) SH, l + 1, false);
      }
    }

    // Return the new RegistryValue
    return newRegistryValue;
  }

  /// @brief Merge of buddy classes (spec Section 7.2). Runs on the owner's background thread.
  /// @brief Preconditions: rightEntry == buddyOf(leftEntry), leftEntry->key_min < rightEntry->key_min,
  /// @brief same depth >= 1, both local, neither is being split, moved or merged.
  /// @return The merged registry value (leftEntry)
  RegistryValues<Key>* Merge(RegistryValues<Key>* leftEntry, RegistryValues<Key>* rightEntry)
  {
    Item<Key>* midST = leftEntry->subtail.load(); // saved before subtail is overwritten (C13)
    makeTransparent(getProperItemAddress(midST), leftEntry); // D3: flag instead of keyMax = keyMin
    leftEntry->key_max.store(rightEntry->key_max.load()); // grow first (ordering rule)
    leftEntry->subtail.store(rightEntry->subtail.load());
    leftEntry->depth.store(leftEntry->depth.load() - 1);
    registry.repoint(rightEntry, leftEntry); // replaces removeEntry
    // D8 F1: the merged index (bucket width doubles) starts from both old indexes: xM[k] = xL[2k] for 1 <= k < B/2,
    // xM[k] = xR[2(k - B/2)] for B/2 < k < B; slot[B/2] stays null (it would be SH_R), slot[0] = SH_L
    {
      const int B = 1 << BUCKET_BITS;
      int ml = leftEntry->depth.load();
      BucketIndex<Key>* xL = leftEntry->bix.load();
      BucketIndex<Key>* xR = rightEntry->bix.load();
      BucketIndex<Key>* xM = new BucketIndex<Key>(ml, leftEntry->key_min, leftEntry->subhead.load());
      if (xL != nullptr && xL->depth == ml + 1 && xL->lo == leftEntry->key_min) // D8 F1: L's own index of the old depth
        for (int k = 1; k < B / 2; k++)
          xM->slot[k].store(xL->slot[2 * k].load());
      if (xR != nullptr && xR->depth == ml + 1 && xR->lo == rightEntry->key_min) // D8 F1: R's own index of the old depth
        for (int k = B / 2 + 1; k < B; k++)
          xM->slot[k].store(xR->slot[2 * (k - B / 2)].load());
      leftEntry->bix.store(xM); // D8: L's class changed
    }

    // DiLi [344-350] SH_R ... ST_R take the left counters. TODO-R2
    Item<Key>* properSHL = getProperItemAddress(leftEntry->subhead.load());
    Item<Key>* curr = rightEntry->subhead.load();
    Item<Key>* properCurr;
    do
    {
      properCurr = getProperItemAddress(curr);
      properCurr->startCount.store(stCtPtr(properSHL));
      properCurr->endCount.store(endCtPtr(properSHL));
      curr = loadNext(properCurr);
    } while (!isST(properCurr));

    // FIX-R1 [351-357] step 4: FREEZE SH_R. From now on no CAS can change SH_R.next, so rightFirst is fixed
    Item<Key>* properSHR = getProperItemAddress(rightEntry->subhead.load());
    while (true)
    {
      Item<Key>* t = loadNext(properSHR);
      if (isMarkedRef(t))
        break;
      if (properSHR->next.compare_exchange_strong(t, getMarkedRef(t)))
        break;
    }
    #ifdef DLL_FAULT_INJECTION
    if (mergeBeforeUnlink)
      mergeBeforeUnlink();
    #endif
    // FIX-R1 step 5: unlink the middle ST -> SH_R block with a plain CAS. Any thread may complete it
    Item<Key>* rightFirst = getUnmarkedRef(loadNext(properSHR));
    while (true)
    {
      Item<Key>* leftLast = properSHL; // last node before the middle ST; nullptr if the middle ST is no longer linked
      while (true) {
        Item<Key>* nx = getUnmarkedRef(loadNext(leftLast));
        if (nx == getUnmarkedRef(midST))
          break;
        Item<Key>* properNx = getProperItemAddress(nx);
        if (isST(properNx)) { // reached another subtail: a helper already unlinked the middle ST
          leftLast = nullptr;
          break;
        }
        leftLast = properNx;
      }
      if (leftLast == nullptr) {
        #ifdef DLL_FAULT_INJECTION
        mergeUnlinkHelped = true;
        #endif
        break;
      }
      Item<Key>* expect = getUnmarkedRef(midST);
      if (leftLast->next.compare_exchange_strong(expect, rightFirst))
        break;
    }
    #ifdef DLL_FAULT_INJECTION
    if (mergeAfterUnlink)
      mergeAfterUnlink();
    #endif

    int64_t a1, a2; // DiLi [358-362] TODO-P1
    do // FIX-R7
    {
      // FIX-R7: all end counters first, then all start counters (L's and R's pairs)
      int64_t e1 = leftEntry->endCount.load()->load(),   e2 = rightEntry->endCount.load()->load();
      int64_t s1 = leftEntry->startCount.load()->load(), s2 = rightEntry->startCount.load()->load();
      a1 = s1 - e1;  a2 = s2 - e2;
    } while (a1 + a2 != leftEntry->offset.load() + rightEntry->offset.load());
    leftEntry->offset.store(a1);

    for (int i = 0; i < AMOUNTOFSERVERS; i++) {
      if (i != SERVERID) {
        serverAsClients->at(i).registerMergedSublist((int64_t) (rightEntry->key_min - 1),
          (int64_t) rightEntry->key_max.load());
      }
    }
    registry.tryHalve();
    fillIndex(leftEntry); // D8 F1+: after L's index store (at the end, once the Merge is complete)
    return leftEntry;
  }

  /// @brief RegisterMergedSublistRecv
  /// @param boundary R.key_min - 1 = L's old key_max
  bool RegisterMergedSublist(Key boundary, Key mergedMax)
  {
    RegistryValues<Key>* rightEntry = registry.getByKey(mergedMax);
    RegistryValues<Key>* leftEntry = registry.getByKey(boundary);
    if (leftEntry == rightEntry) // already applied
      return true;
    leftEntry->key_max.store(mergedMax);
    leftEntry->depth.store(leftEntry->depth.load() - 1);
    registry.repoint(rightEntry, leftEntry);
    registry.tryHalve();
    return true;
  }

  /// @brief D6 test aid: walks every local sublist and counts order violations (a key smaller than its predecessor's,
  /// @brief or two live items with the same key) and duplicate <sId, ts> identities. Diagnostic; reads only
  long verifyDummies = 0; ///< D8: dummies seen by the last VerifyOrder
  long VerifyOrder()
  {
    long bad = 0;
    long dummies = 0;
    registry.forEachLocalEntry([&](RegistryValues<Key>* entry) {
      Item<Key>* head = entry->subhead.load();
      if (getServerId(head) != SERVERID)
        return;
      std::set<std::pair<int, uint64_t>> ids;
      Item<Key>* p = getProperItemAddress(head);
      Item<Key>* prev = nullptr;
      Item<Key>* prevLive = nullptr;
      for (long n = 0; n < 100000000; n++) {
        Item<Key>* nx = getUnmarkedRef(loadNext(p));
        if (getServerId(nx) != SERVERID)
          break;
        p = getProperItemAddress(nx);
        if (isST(p))
          break;
        if (!ids.insert({p->sId, p->ts}).second) {
          bad++;
          if (getenv("DILI_VERIFY_ORDER_DETAIL")) std::cout << "VERIFY dup-id " << p->sId << " " << p->ts << " key " << p->key << std::endl;
        }
        bool live = !isMarkedRef(loadNext(p));
        if (prev != nullptr && (p->key < prev->key || (p->key == prev->key && rankOf(p->kind) < rankOf(prev->kind)))) { // D8: (so-key, rank)
          bad++;
          if (getenv("DILI_VERIFY_ORDER_DETAIL")) std::cout << "VERIFY order " << prev->key << " > " << p->key << std::endl;
        }
        if (live && prevLive != nullptr && p->key == prevLive->key && p->kind == prevLive->kind) {
          bad++;
          if (getenv("DILI_VERIFY_ORDER_DETAIL")) std::cout << "VERIFY dup-live-key " << p->key << std::endl;
        }
        if (p->kind == Kind::DUMMY)
          dummies++;
        prev = p;
        if (live)
          prevLive = p;
      }
    });
    verifyDummies = dummies;
    return bad;
  }

  Registry<Key>* GetRegistry()  {return &registry; }

};

#endif
