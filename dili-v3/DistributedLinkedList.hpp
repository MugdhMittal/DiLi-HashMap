#ifndef DISTRIBUTED_LINKED_LIST_HPP
#define DISTRIBUTED_LINKED_LIST_HPP

#include <tuple>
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
  std::atomic<uint64_t> ts = 0;

  /////////////////////////////////////////////////////////
  //                                                     //
  //        Key type and helpers (spec 1.3, DiLi v3)     //
  //                                                     //
  /////////////////////////////////////////////////////////

  inline bool isST(Item<Key>* node) { return node->key == ST_KEY; }
  inline bool isSH(Item<Key>* node) { return node->key == SH_KEY; }
  inline bool isReg(Item<Key>* node) { return !isST(node) && !isSH(node); }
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
  inline bool stCovers(Item<Key>* subtail, Key key) { return key <= subtail->keyMax.load(); }
  inline void setSTBound(Item<Key>* subtail, Key key) { subtail->keyMax.store(key); }
  /// @brief Merge [340]
  inline void makeTransparent(Item<Key>* subtail, RegistryValues<Key>* leftEntry)
  {
    subtail->keyMax.store(leftEntry->key_min);
  }
  inline Key entryMax(RegistryValues<Key>* entry) { return entry->key_max.load(); }
  inline bool hasLeft(RegistryValues<Key>* entry) { return entry->key_min != KEY_NEG_INF; }
  /// @brief key_min is exclusive, so this is the left neighbour's key_max
  inline Key leftProbe(RegistryValues<Key>* entry) { return entry->key_min; }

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
  std::function<void(Item<Key>*)> afterEntryCheck; ///< Runs in Lookup after the entry check, holding the subhead the search will start from (test R1 re-route)
  std::function<void()> mergeBeforeUnlink; ///< Runs in Merge between the counter walk and the unlink (test R1; after the freeze once FIX-R1 is in)
  std::function<void()> mergeAfterUnlink; ///< Runs in Merge after the unlink, before the offset wait (test R1)
  bool mergeUnlinkHelped = false; ///< Set when Merge's unlink found the middle subtail already unlinked by a helper (test R1)
  std::function<void(Item<Key>*)> afterMoveCopy; ///< Runs in MoveNext after the copy of an item, before the [215] deleted-while-copying check (test R3)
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

      registry.addEntry(new RegistryValues<Key>(startCount, endCount,
        0, subHead, subTail, KEY_NEG_INF,
          std::numeric_limits<int64_t>::max()));

      // Get the proper addresses
      Item<Key>* properSH = getProperItemAddress(subHead);
      Item<Key>* properST = getProperItemAddress(subTail);

      properSH->endCount.store(endCount);
      properSH->startCount.store(startCount);
      properST->endCount.store(endCount);
      properST->startCount.store(startCount);

      properSH->next.store(subTail);
      setSTBound(properST, std::numeric_limits<int64_t>::max());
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
  Item<Key>* LookupSublist(const Key& key, Item<Key>* head, Item<Key>* &left_node)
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
      if (live && properCurr->key == key) // [58-59]
        return curr;
      if (live && properCurr->key > key) // [60-61]
        return nullptr;
      if (!live) // [62-63]
        return properHead->newLocation.load();
      // advance
      properPrev = properCurr;
      left_node = properPrev;
      curr = loadNext(properPrev);
    }
  }

  /// @brief Find: Alg. 1 lines 74-90. RPC: DelegateLookup
  enum OPN_RESPONSE Lookup(Key key, Item<Key>* SH = nullptr) {
    // Client request or an outdated old delegate. A delegated SH is always local here
    if (SH == nullptr || stCt(getProperItemAddress(SH)) < 0 || isFrozenSH(getProperItemAddress(SH))) { // FIX-R1: a frozen SH re-routes like a moved one
      RegistryValues<Key>* entry = registry.getByKey(key);
      SH = entry->subhead.load();
    }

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
    if (SH == nullptr || stCt(getProperItemAddress(SH)) < 0 || isFrozenSH(getProperItemAddress(SH))) { // FIX-R1: a frozen SH re-routes like a moved one
      RegistryValues<Key>* entry = registry.getByKey(key);
      SH = entry->subhead.load();
    }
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
    if (SH == nullptr || stCt(getProperItemAddress(SH)) < 0 || isFrozenSH(getProperItemAddress(SH))) { // FIX-R1: a frozen SH re-routes like a moved one
      RegistryValues<Key>* entry = registry.getByKey(key);
      SH = entry->subhead.load();
    }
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
    Item<Key>* left_node; // The last node with a lower key
    Item<Key>* right_node; // The node holding the key, or a remote ref
    Item<Key>* temp;
    Item<Key>* properTemp;
    while (true) {
      left_node = nullptr;
      right_node = LookupSublist(key, SH, left_node); // [103]
      if (right_node != nullptr) { // [104-108]
        int newSId = getServerId(right_node);
        if (newSId == SERVERID) // key already present
          return OPN_RESPONSE_FAILED;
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
          SH = registry.getByKey(key)->subhead.load();
          if (getServerId(SH) != SERVERID)
            return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
        }
        continue;
      }
      properTemp = getProperItemAddress(temp);
      if (properTemp->key != ST_KEY && properTemp->key != SH_KEY   // FIX-R4: someone linked a smaller key here;
          && properTemp->key < key)
        continue;                                                // re-search for the true predecessor
      if (isReg(properTemp) && properTemp->key == key) { // [110-117] already present
        if (stCt(properTemp) >= 0)
          return OPN_RESPONSE_FAILED;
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
        if (getServerId(SH) != SERVERID) // C5
          return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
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
        SH = rerouteMoved(key); // C4
        if (getServerId(SH) == SERVERID)
          continue;
        return serverAsClients->at(getServerId(SH)).delegateInsert(key, (uint64_t) SH);
      }

      Item<Key>* newItem = new Item<Key>(key); // [125]
      newItem->ts = ts.fetch_add(1);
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
            key);
        }
        else
        {
          endCtPtr(left_node)->fetch_add(1); // [129-130]
        }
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
    uint64_t itemTs, bool isMarked)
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
      Item<Key>* newItem = new Item<Key>(key); // [262-264]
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
    int prevSid, uint64_t prevTs, int itemSid, uint64_t itemTs)
  {
    Item<Key>* properPrev = findByIdentity(prevNewLoc, prevSid, prevTs);
    return (uint64_t) Replay(properPrev, itemTs, key, itemSid, itemTs, false);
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

  /// @return Creates a new SubHead with the reserved SH_KEY
  Item<Key>* NewSubHead() {
    Item<Key>* SH = new Item<Key>(SH_KEY);
    SH->sId = SERVERID;
    SH->ts = ts.fetch_add(1);
    return getItemRef(SH);
  }
  /// @return Creates a new SubTail with the reserved ST_KEY
  Item<Key>* NewSubTail() {
    Item<Key>* ST = new Item<Key>(ST_KEY);
    ST->sId = SERVERID;
    ST->ts = ts.fetch_add(1);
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
    Item<Key>* SH = registry.getByKey(key)->subhead.load();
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
            properCurr->ts
          );
        }

        if (response == 0) { // R9: mid-copy failure after MoveSH; do not leave half-state
          LOG(ERROR) << "R9 mid-copy failure peer=" << newServerId
                     << " rpc=" << (isST(properCurr) ? "MoveST" : "MoveItem")
                     << " sublist=" << (uint64_t)currRef;
          std::_Exit(EXIT_FAILURE);
        }
        properCurr->newLocation.store((Item<Key>*) response);
        if (!isST(properCurr)) lastMove.items++; // Move breakdown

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
    Item<Key>* properSH = new Item<Key>(SH_KEY);
    properSH->sId = itemSid;
    properSH->ts = itemTs;
    properSH->startCount.store(newStartCount);
    properSH->endCount.store(newEndCount);
    properSH->next.store(ST); // pre-publication store

    RegistryValues<Key>* entry = registry.getByKey(keyMax); // this server's lazily replicated entry
    entry->subtail.store(ST);
    entry->offset.store(0);
    entry->startCount.store(newStartCount);
    entry->endCount.store(newEndCount);
    entry->itemCount = listSize; // v1 extra, used by the balancer
    return getItemRef(properSH);
  }

  /// @brief MoveItemRecv: Alg. 2 lines 245-253
  Item<Key>* MoveReceive(Item<Key>* prev, Key key, bool isMarked,
    int itemSid, uint64_t itemTs)
  {
    Item<Key>* properPrev = getProperItemAddress(prev);
    return Replay(properPrev, properPrev->ts, key, itemSid, itemTs, isMarked); // [253]
  }

  /// @brief MoveSTRecv: Alg. 2 lines 245-252
  Item<Key>* MoveSubTailReceive(Item<Key>* prev, Key key, bool isMarked,
    int itemSid, uint64_t itemTs, Item<Key>* subTailNext)
  {
    assert(key == ST_KEY);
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
  /// @brief C11: v3 [196-201] never adds the new entry. v1 does, and is followed here.
  bool RegisterSublist(Key keyMin, Item<Key>* rightSH) {
    // Initialization: server 0 announces the first sublist
    if(keyMin == KEY_NEG_INF) {
      RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(nullptr, nullptr, 0,
        rightSH, nullptr, KEY_NEG_INF, std::numeric_limits<int64_t>::max());
      registry.addEntry(newRegistryValue);
      return true;
    }
    // Split
    RegistryValues<Key>* leftEntry = registry.getByKey(keyMin); // the not-yet-split entry here

    RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(nullptr,
      nullptr, 0, rightSH, nullptr, keyMin, leftEntry->key_max.load());
    registry.addEntry(newRegistryValue);

    leftEntry->key_max.store(keyMin);
    return true;
  }

  /// @brief Split: v3 Alg. 1 lines 164-201. Runs on the owner's background thread.
  /// @param node a live regular item of entry's sublist. The right sublist starts after it
  /// @return The new registry value, or nullptr if node was deleted (caller retries)
  RegistryValues<Key>* Split(RegistryValues<Key>* entry, Item<Key>* node)
  {
    std::atomic<int64_t>* newStartCount = new std::atomic<int64_t>(0); // [165-166]
    std::atomic<int64_t>* newEndCount = new std::atomic<int64_t>(0);
    splitCheckCount = 0;

    // The proper address for the node argument
    Item<Key>* properNode = getProperItemAddress(node);

    Item<Key>* SH = NewSubHead(); // [167-168]
    Item<Key>* properSH = getProperItemAddress(SH);
    properSH->startCount.store(newStartCount);
    properSH->endCount.store(newEndCount);
    Item<Key>* ST = NewSubTail(); // [169]
    Item<Key>* properST = getProperItemAddress(ST);
    properST->next.store(SH);
    properST->startCount.store(stCtPtr(properNode));
    properST->endCount.store(endCtPtr(properNode));
    setSTBound(properST, properNode->key);

    // Before: SH1 -> 1 -> 2 -> node -> node+1 -> node+2 _. .. -> ST1
    Item<Key>* next;
    while (true) // [170-176]
    {
      next = loadNext(properNode);  // The original item we are splitting at's next
      if(isMarkedRef(next)) { // [172-173] If marked, split cannot succeed as node can get delinked
        delete newStartCount;
        delete newEndCount;
        delete properST;
        delete properSH;
        return nullptr;
      }
      properSH->next.store(next); // pre-publication store
      properSH->ts = ts.fetch_add(1); // [175]

      // The cut: node -> ST -> SH -> node+1
      if (properNode->next.compare_exchange_strong(next, ST))
        break;
    }

    // After SH1 -> 1 -> 2 -> node -> ST -> SH -> node+1 -> node+2 -> ... ST1
    // [177-183] the right half takes the new counters, SH - ST1. TODO-R2
    Item<Key>* curr = loadNext(properSH);
    Item<Key>* properPrev;
    do
    {
      properPrev = getProperItemAddress(curr);
      properPrev->startCount.store(newStartCount);
      properPrev->endCount.store(newEndCount);
      curr = loadNext(properPrev);
    } while (!isST(properPrev)); // stops at the old ST of entry, which joins the right half

    int64_t a1, a2; // [184-187] Offset counters: wait for a write-free instant. TODO-P1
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

    // Add to our registry [188-189]
    RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(newStartCount,
      newEndCount, a1, SH, getItemRef(properPrev), properNode->key, entry->key_max.load());
    newRegistryValue->itemCount = 0; // the background thread sets it

    registry.addEntry(newRegistryValue);

    entry->offset.store(a2); // [190]
    entry->key_max.store(properNode->key); // [191]
    entry->subtail.store(ST); // [192]

    for (int i = 0; i < AMOUNTOFSERVERS; i++) { // [193-194] synchronous, as in v1
      if (i != SERVERID) {
        serverAsClients->at(i).registerSublist(properNode->key, (uint64_t) SH);
      }
    }

    // Return the new RegistryValue
    return newRegistryValue;
  }

  /// @brief Merge: v3 Appendix B, Alg. 4 lines 339-365. Runs on the owner's background thread.
  /// @brief Preconditions: leftEntry->key_max == rightEntry->key_min, both local,
  /// @brief neither is being split, moved or merged.
  /// @return The merged registry value (leftEntry)
  RegistryValues<Key>* Merge(RegistryValues<Key>* leftEntry, RegistryValues<Key>* rightEntry)
  {
    Item<Key>* midST = leftEntry->subtail.load(); // C13: saved before [342] overwrites it
    makeTransparent(getProperItemAddress(midST), leftEntry); // [340] searches now pass through the middle ST
    leftEntry->key_max.store(rightEntry->key_max.load()); // [341]
    leftEntry->subtail.store(rightEntry->subtail.load()); // [342]
    registry.removeEntry(rightEntry); // [343]

    // [344-350] SH_R ... ST_R take the left counters. TODO-R2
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

    int64_t a1, a2; // [358-361] TODO-P1
    do // FIX-R7
    {
      // FIX-R7: all end counters first, then all start counters (L's and R's pairs)
      int64_t e1 = leftEntry->endCount.load()->load(),   e2 = rightEntry->endCount.load()->load();
      int64_t s1 = leftEntry->startCount.load()->load(), s2 = rightEntry->startCount.load()->load();
      a1 = s1 - e1;  a2 = s2 - e2;
    } while (a1 + a2 != leftEntry->offset.load() + rightEntry->offset.load());
    leftEntry->offset.store(a1); // [362]

    for (int i = 0; i < AMOUNTOFSERVERS; i++) { // [363-364], arguments changed (C12)
      if (i != SERVERID) {
        serverAsClients->at(i).registerMergedSublist(rightEntry->key_min,
          rightEntry->key_max.load());
      }
    }
    return leftEntry; // [365]
  }

  /// @brief RegisterMergedSublistRecv
  /// @brief C12: v3 [366-371] looks up the left entry with getByKey(keyMid - 1), but keyMid
  /// @brief is the RIGHT entry's keyMax, so that finds R again.
  /// @param boundary R.key_min = L.key_max
  bool RegisterMergedSublist(Key boundary, Key mergedMax)
  {
    RegistryValues<Key>* rightEntry = registry.getByKey(mergedMax);
    RegistryValues<Key>* leftEntry = registry.getByKey(boundary);
    if (leftEntry == rightEntry) // already applied
      return true;
    leftEntry->key_max.store(mergedMax);
    registry.removeEntry(rightEntry);
    return true;
  }

  Registry<Key>* GetRegistry()  {return &registry; }

};

#endif
