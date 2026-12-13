#ifndef DISTRIBUTED_LINKED_LIST_HPP
#define DISTRIBUTED_LINKED_LIST_HPP

#include <tuple>
#include <set>
#include <math.h>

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

public:
  // For measuring split redos
  int splitCheckCount = 0;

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

      std::atomic<int>* startCount = new std::atomic<int>(0);
      std::atomic<int>* endCount = new std::atomic<int>(0);

      registry.addEntry(new RegistryValues<Key>(startCount, endCount,
        0, subHead, subTail, std::numeric_limits<int64_t>::min(),
          std::numeric_limits<int64_t>::max()));
      
      // Get the proper addresses
      Item<Key>* properSH = getProperItemAddress(subHead);
      Item<Key>* properST = getProperItemAddress(subTail);

      properSH->endCount = endCount;
      properSH->startCount = startCount;
      properST->endCount = endCount;
      properST->startCount = startCount;

      properSH->next.store(subTail);
      properST->keyMax = std::numeric_limits<int64_t>::max();
    }
  }

  /// Deleted for now until I deal with that stuff
  DistributedLinkedList(const DistributedLinkedList& original) = delete;

  DistributedLinkedList& operator=(const DistributedLinkedList& original) = delete;

  bool delinkNode(Item<Key>* properPrev, Item<Key>** curr)
  {
      Item<Key>* currNext = (getProperItemAddress(*curr))->next.load();
      Item<Key>* properCurrNext = getProperItemAddress(currNext);
      // last marked node in succession
      while (isMarkedRef(properCurrNext->next.load())) {
        currNext = properCurrNext->next.load();
        properCurrNext = getProperItemAddress(currNext);
      }
      Item<Key>* temp = getUnmarkedRef(*curr);
      if (properPrev->next.compare_exchange_weak(temp,
        getUnmarkedRef(currNext))) {
          *curr = currNext;
          return true;
      }
      else {
        return false;
      }
  }

  Item<Key>* LookupSublist(const Key& key, Item<Key>* head, Item<Key>* &left_node)
  {
    
    Item<Key>* curr = head, *properCurr = getProperItemAddress(head);
    Item<Key>* properHead = properCurr;

    if (properCurr->startCount->load() < 0)
      return properHead->newLocation;

    Item<Key>* prev;
    Item<Key>* properPrev;
    curr = properHead;
    properCurr = getProperItemAddress(curr);
    while (true)
    {  
      prev = curr;
      properPrev = properCurr;
      left_node = properPrev;
      curr = properCurr->next.load();
      properCurr = getProperItemAddress(curr);
      if (properCurr->startCount->load() < 0) {
        head = registry.getByKey(key)->subhead;
        if (getServerId(head) == SERVERID) {
          prev = head;
          properPrev = properHead;
          left_node = properPrev;
          curr = properPrev->next.load();
          properCurr = getProperItemAddress(curr);
          if (properCurr->startCount->load() < 0)
            return properHead->newLocation;
          continue;
        }
        else
          return head;
      }
      if(properCurr->key == ST_KEY) {
        if(key <= properCurr->keyMax) // Not found
          return nullptr; 
        curr = properCurr->next.load(); // A subhead
        if(getServerId(curr) != SERVERID) { // Moved sublist
          return curr;
        }
        properCurr = getProperItemAddress(curr);
        prev = curr;
        properPrev = properCurr;
        left_node = properPrev;
        head = curr;
        properHead = properCurr;
        curr = properCurr->next.load();
        properCurr = getProperItemAddress(curr);
      }

      // Delink check for linearizability
      if (isMarkedRef(properCurr->next.load()))
      {
        if (delinkNode(properPrev, &curr)) {
            properCurr = getProperItemAddress(curr);
            if(properCurr->key == ST_KEY) {
              if(key <= properCurr->keyMax) // Not found
                return nullptr; 
              curr = properCurr->next.load(); // A subhead
              if(getServerId(curr) != SERVERID) { // Moved sublist
                return curr;
              }
              properCurr = getProperItemAddress(curr);
              prev = curr;
              properPrev = properCurr;
              left_node = properPrev;
              head = curr;
              properHead = properCurr;
              curr = properCurr->next.load();
              properCurr = getProperItemAddress(curr);
            }
            continue;
        }
        else {
          prev = head;
          properPrev = properHead;
          left_node = properPrev;
          curr = properPrev->next.load();
          properCurr = getProperItemAddress(curr);
          if (properCurr->startCount->load() < 0)
            return properHead->newLocation;
          continue;
        }
      }
      else if (properCurr->key == key 
          && properCurr->startCount->load() >= 0)
      {
        return curr;
      }
      else if(properCurr->key > key && properCurr->startCount->load() >= 0) {
        return nullptr;
      }

    }

    if (properCurr->startCount->load() < 0)
    {
      return properHead->newLocation;
    }

    return nullptr;    
  }

  enum OPN_RESPONSE Lookup(Key key, Item<Key>* SH = nullptr) {
     // Client request or an outdated old delegate
    if (SH == nullptr || getProperItemAddress(SH)->startCount->load() < 0) {
      RegistryValues<Key>* entry = registry.getByKey(key);
      Item<Key>* entrySH = entry->subhead;
      SH = entrySH;
    }

    int sId = getServerId(SH);
    if(sId == SERVERID) {
      Item<Key>* left_node = nullptr;
      Item<Key>* node = LookupSublist(key, SH, left_node);
      if (node == nullptr)
      return OPN_RESPONSE_FAILED;
      else {
        int serverId = getServerId(node);
        if(serverId == SERVERID)
          return OPN_RESPONSE_SUCCESS;
        else
          return serverAsClients->at(serverId).delegateLookup(key,
            (uint64_t) node); 
      }
    }
    else
      return serverAsClients->at(sId).delegateLookup(key,
        (uint64_t) SH);
    
  }

  enum OPN_RESPONSE Remove(Key key, Item<Key>* SH = nullptr) {
    // Client request or an outdated old delegate
    if (SH == nullptr || getProperItemAddress(SH)->startCount->load() < 0) { 
      RegistryValues<Key>* entry = registry.getByKey(key);
      Item<Key>* entrySH = entry->subhead;
      SH = entrySH;
    }
    int sId = getServerId(SH);
    if(sId == SERVERID) {
      Item<Key>* left_node = nullptr;
      Item<Key>* node = LookupSublist(key, SH, left_node);
      if (node == nullptr)
      return OPN_RESPONSE_FAILED;
      else {
        int serverId = getServerId(node);
        if(serverId == SERVERID)
          return Delete(node, key);
        else
          return serverAsClients->at(serverId).delegateRemove(key,
            (uint64_t) node); 
      }
    }
    else
      return serverAsClients->at(sId).delegateRemove(key,
        (uint64_t) SH);
    
  }

  enum OPN_RESPONSE Insert(Key key, Item<Key>* SH = nullptr) {
    // Client request or an outdated old delegate
    if (SH == nullptr || getProperItemAddress(SH)->startCount->load() < 0) {
      RegistryValues<Key>* entry = registry.getByKey(key);
      Item<Key>* entrySH = entry->subhead;
      SH = entrySH;
    }
    int sId = getServerId(SH);
    if(sId == SERVERID) {
      return InsertInSublist(key, SH);
    }
    else
      return serverAsClients->at(sId).delegateInsert(key,
        (uint64_t) SH);
  }

  enum OPN_RESPONSE InsertInSublist(Key key, Item<Key>* SH)
  {
    Item<Key>* left_node; // The last node with a lower key
    Item<Key>* newSH; // To note the place to insert during split
    Item<Key>* right_node; // The first node with a higher key
    Item<Key>* temp;
    Item<Key>* properTemp;
    Item<Key>* newItem = new Item<Key>(key);
    enum OPN_RESPONSE result = OPN_RESPONSE_NOT_APPLICABLE;
    while (true) {
      right_node = LookupSublist(key, SH, left_node);
      if(right_node != nullptr ) {
        int newSId = getServerId(right_node);
        if(newSId == SERVERID)
          return OPN_RESPONSE_FAILED;
        else
          return serverAsClients->at(newSId).delegateInsert(key,
            (uint64_t) right_node);
      }
      
      temp = left_node->next.load(); // Get my next
      #ifdef DLL_DEBUG
        assert(left_node->key != ST_KEY);
      #endif
      properTemp = getProperItemAddress(temp);
      if (properTemp->key == key) { // already present
       // Check for delegation, before returning false 
        if (properTemp->startCount->load() >= 0)
          return OPN_RESPONSE_FAILED;
        else {
            SH = (registry.getByKey(key))->subhead;
            int newServerId = getServerId(SH);
            if(newServerId == SERVERID)
              continue;
            else
              return serverAsClients->at(newServerId).delegateInsert(key, 
                (uint64_t) getProperItemAddress(SH)->newLocation);
        }
      }
      if (properTemp->key == ST_KEY) { // End of sublist 
        if (properTemp->keyMax < key) { // Split finished, so retry
          SH = properTemp->next.load();
          continue;
        }
      }

      // Try one round of insert at left_node

      left_node->startCount->fetch_add(1);
      //Decide which server it happens on 
      if (left_node->startCount->load() < 0)
      {
        SH = (registry.getByKey(key))->subhead;
        int newServerId = getServerId(SH->newLocation);
        if(newServerId == SERVERID)
          continue;
        else
          return serverAsClients->at(newServerId).delegateInsert(key, 
            (uint64_t) getProperItemAddress(SH)->newLocation);

      }
      
      newItem->next.store(temp);  // Point newItem to my next
      newItem->startCount = left_node->startCount;
      newItem->endCount = left_node->endCount;
      newItem->newLocation = left_node->newLocation;
      newItem->sId = SERVERID;
      newItem->ts = ts.fetch_add(1);

      if (left_node->next.compare_exchange_weak(temp, getItemRef(newItem))) {
        if (newItem->newLocation != nullptr)
        {
          int sId = getServerId(newItem->newLocation);
          serverAsClients->at(sId).repInsertAfter(
            left_node->ts,
            left_node->sId,
            (uint64_t) left_node->newLocation,
            newItem->ts,
            newItem->sId,
            (uint64_t) newItem,
            key);
        }
        else
        { 
          left_node->endCount->fetch_add(1); // Atomic increment
        }
        return OPN_RESPONSE_SUCCESS;
      }
      else
        left_node->endCount->fetch_add(1);
    }
  }

  uint64_t Next(Key key, Item<Key>* SH = nullptr)
  {
    // unused in sorted list
    return 0;  
  }

  uint64_t ReplicateInsertAfterReceive(Item<Key>* prevNewLoc, Key key,
    int prevSid, uint64_t prevTs, int itemSid, uint64_t itemTs)
  {
    Item<Key>* prev = prevNewLoc;
    Item<Key>* properPrev = getProperItemAddress(prev);
    while (properPrev->ts != prevTs || properPrev->sId != prevSid )
    {
      prev = properPrev->next.load();
      properPrev = getProperItemAddress(prev);
      if (properPrev->key == ST_KEY)
      {
        prev = prevNewLoc;
        properPrev = getProperItemAddress(prev);    
      } 
    }

    Item<Key>* curr = prev;
    Item<Key>* properCurr = getProperItemAddress(curr);
    Item<Key>* currPrev;
    Item<Key>* properCurrPrev;
    Item<Key>* newItem = new Item<Key>(key);
    Item<Key>* temp;
    bool prevIsDeleted = false;
    do
    {
      curr = prev;
      do
      {
        currPrev = curr;
        curr = properCurr->next.load();
        properCurr = getProperItemAddress(curr);
      } while(properCurr->ts >= itemTs && properCurr->key != ST_KEY);

      properCurrPrev = getProperItemAddress(currPrev);
      temp = properCurrPrev->next.load(); // Get my next

      prevIsDeleted = isMarkedRef(properCurrPrev->next.load());
      newItem->next.store(temp);  // Point newItem to my next
      newItem->startCount = properCurrPrev->startCount;
      newItem->endCount = properCurrPrev->endCount;
      newItem->newLocation = properCurrPrev->newLocation;
      newItem->sId = itemSid;
      newItem->ts = itemTs;
    } while(properCurrPrev->next.compare_exchange_weak(temp,getItemRef(newItem, prevIsDeleted)) == false);

    return (uint64_t) getItemRef(newItem);
  }

  void ReplicateDeleteReceive(Item<Key>* prevNewLoc, int prevSid, uint64_t prevTs)
  {
    Item<Key>* prev = prevNewLoc;
    Item<Key>* properPrev = getProperItemAddress(prev);
    Item<Key>* temp;
    while (properPrev->ts != prevTs || properPrev->sId != prevSid )
    {
      prev = properPrev->next.load();
      properPrev = getProperItemAddress(prev);
      if (properPrev->key == ST_KEY)
      {
        prev = prevNewLoc;
        properPrev = getProperItemAddress(prev);    
      } 
    }
    do
    {
      temp = properPrev->next.load();
    } while(properPrev->next.compare_exchange_weak(temp, getMarkedRef(temp)) == false);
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
  
  /// @brief Marks prev as deleted. Delinking is handled in server
  /// @param prev Item<Key>* to delete
  /// @return true if deletion actually occured. False otherwise
  OPN_RESPONSE Delete(Item<Key>* prev, Key key)
  {
    OPN_RESPONSE result = OPN_RESPONSE_FAILED;
    Item<Key>* properPrev = getProperItemAddress(prev);
    properPrev->startCount->fetch_add(1); // Atomic increment

    if (properPrev->key == TAIL_KEY || properPrev->key == HEAD_KEY)
    {
      // Safety check. Cannot delete head or tail
    }
    else
    {
      if (properPrev->startCount->load() < 0)
      {
        if (isMarkedRef(properPrev->next.load()))
          return OPN_RESPONSE_FAILED;
        int newServerId = getServerId(properPrev->newLocation);
        return result = serverAsClients->at(newServerId).delegateDelete(key, 
          (uint64_t) getProperItemAddress(properPrev)->newLocation);
      }
      else
      {
        do
        {
          if (isMarkedRef(properPrev->next.load())) {
            properPrev->endCount->fetch_add(1); // Atomic increment
            break;
          }
          
          auto next = properPrev->next.load();
          if (properPrev->next.compare_exchange_weak(next, getMarkedRef(next)))
          {
            // --size;
            result = OPN_RESPONSE_SUCCESS;
            if (properPrev->newLocation != nullptr)
            {
              int sId = getServerId(properPrev->newLocation);
              serverAsClients->at(sId).repDelete(
                (uint64_t) properPrev->newLocation,
                (uint64_t) properPrev,
                properPrev->ts,
                properPrev->sId);
            }
            else
            {
              properPrev->endCount->fetch_add(1); // Atomic increment
            }
            break;
          }

        } while (true);
      }
    }

    
    // Delink
    Item<Key>* left_node = nullptr;
    Item<Key>* SH = registry.getByKey(key)->subhead;
    LookupSublist(key, SH, left_node);

    return result;
  }

  // /// @brief While a Move operation may be undergoing, Size() may be incorrect.
  // /// @brief Do not rely on this for the true size of the list.
  // /// @return Size of the list
  // int Size()
  // {
  //   return size.load(std::memory_order_acquire);
  // }

  // TODO: Consider having GRPC functions to take uint64_t instead of Item*
  // Additionally, have their return types be uint64_t. Cuts down on casting
  // Aborting Move Protocol

  void Move(RegistryValues<Key>* entry, int newServerId)
  {
    #ifdef DLL_DEBUG
    int movedItems = 1;
    #endif
    Item<Key>* head = entry->subhead;
    Item<Key>* properHead = getProperItemAddress(head);
    Item<Key>* remoteSH = (Item<Key>*) serverAsClients->at(newServerId).moveSH(
      properHead->sId, properHead->ts, entry->key_max, entry->itemCount);
    properHead->newLocation = remoteSH;
    MoveItem(remoteSH, properHead->next.load(), newServerId
      #ifdef DLL_DEBUG
      , movedItems
      #endif
    );
    #ifdef DLL_DEBUG
    // Helps test Replicates
    // std::this_thread::sleep_for(std::chrono::seconds(10));
    #endif
    int counterTemp = entry->endCount->load() + entry->offset;
    while (entry->startCount->compare_exchange_weak(counterTemp, INT_MIN) == false) {
      counterTemp = entry->endCount->load() + entry->offset;
      
    #ifdef DLL_DEBUG
      cout << "CAS" << endl;
    #endif
    };
    #ifdef DLL_DEBUG
        // std::this_thread::sleep_for(std::chrono::seconds(20));
        std::cout << "\33[33mNow calling Switch...\33[0m" << std::endl;
      #endif
    Switch(entry, newServerId);
  }

  void MoveItem(Item<Key>* remoteRef, Item<Key>* currRef, int newServerId
    #ifdef DLL_DEBUG
    , int &movedItems
    #endif
  )
  {
    currRef = getProperItemAddress(currRef);
    if (currRef->newLocation != nullptr)
    {
      return MoveItem(remoteRef, currRef->next.load(), newServerId
      #ifdef DLL_DEBUG
      , movedItems
      #endif
    );
    }

    bool isDeletedTemp = isMarkedRef(currRef->next.load());
    // Send Move

    uint64_t response = 0;

    // TODO: Move to dedicated test file
    #ifdef DLL_DEBUG
        std::cout << "\33[34mMoving item: " << currRef 
          << " with key: " << ((currRef->key == ST_KEY) ? "ST_KEY" :  std::to_string(currRef->key))
          << " after remoteRef: " << remoteRef << "\33[0m" << std::endl;
    #endif

    if (currRef->key == ST_KEY)
    {
      response = serverAsClients->at(newServerId).moveST(
        currRef->key,
        (uint64_t) remoteRef,
        false,
        (uint64_t) currRef->next.load(),
        currRef->sId,
        currRef->ts
      );
    }
    else
    {
      response = serverAsClients->at(newServerId).moveItem(
        currRef->key,
        (uint64_t) remoteRef,
        isMarkedRef(currRef->next.load()),
        currRef->sId,
        currRef->ts
      );
    }

    currRef->newLocation = (Item<Key>*) response;

    // TODO: Move to dedicated test file
    #ifdef DLL_DEBUG
    std::cout << "\33[34mMove success: " << (currRef->newLocation != nullptr) 
      << ". Attempted movedItem count: " 
      << (++movedItems) << "\33[0m" << std::endl; 
    #endif
  
    
    if (isMarkedRef(currRef->next.load()) != isDeletedTemp)
    {
      serverAsClients->at(newServerId).repDelete(
        (uint64_t) currRef->newLocation,
        (uint64_t) currRef,
        currRef->ts,
        currRef->sId);
    }

    if (currRef->key == ST_KEY)
    {
      return;
    }
    else
    {
      return MoveItem((Item<Key>*)(response), currRef->next.load(), newServerId
      #ifdef DLL_DEBUG
      , movedItems
      #endif
     );
    }
  }

  bool switchNextOfSL(Item<Key>* leftST, Item<Key>* newSH) {
    leftST = getProperItemAddress(leftST);
    leftST->startCount->fetch_add(1);
    if(leftST->startCount->load() < 0)
      return false; 
    leftST->next = newSH;
    leftST->endCount->fetch_add(1);
    return true;
  }

  Item<Key>* switchPrevSTNext(Key key_min, Item<Key>* newSH) {
    RegistryValues<Key>* leftEntry = registry.getByKey(key_min); 
    Item<Key>* leftSH = leftEntry->subhead;
    int leftSId = getServerId(leftSH);
    if (leftSId == SERVERID) {
      if(switchNextOfSL(leftEntry->subtail, newSH))
        return nullptr;
      else
        return getProperItemAddress(leftSH)->newLocation;
    }
    else
      return leftSH;
  }

  void Switch(RegistryValues<Key>* entry, int newSId)
  {
    Item<Key>* newSH = getProperItemAddress(entry->subhead)->newLocation;
    Key key_min = entry->key_min;
    Key key_max = entry->key_max;
    if (key_min != std::numeric_limits<int64_t>::min()) {
      RegistryValues<Key>* leftEntry = registry.getByKey(key_min);
      Item<Key>* leftSH = leftEntry->subhead;
      bool response = false;
      int leftSId;
      // Change next pointer of previous subtail present in leftEntry
      while(response == false)
      {
        leftSId = getServerId(leftSH);  
        if (leftSId == SERVERID)
          response = switchNextOfSL(leftEntry->subtail, newSH);
        else {
          leftSH = (Item<Key>*)serverAsClients->at(leftSId).switchPrevSubtailLeft(
            (int64_t) key_min, (uint64_t) newSH);
          if(leftSH == nullptr)
            response = true;
        }
      }
    }
    // Change registry everywhere
    // Switch current server first 
    entry->subhead = newSH;

    for (int i = 0; i < AMOUNTOFSERVERS; i++) {
      if (i != SERVERID && i != newSId)
        serverAsClients->at(i).switchServer((int64_t)key_max, (uint64_t)newSH);
    }
    
    // Switch new server last
    serverAsClients->at(newSId).switchServer((int64_t)key_max, (uint64_t)newSH);
    
    // TODO: Mark sublist for deletion
    
  }

  Item<Key>* MoveSHReceive(int itemSid, uint64_t itemTs,
    int64_t keyMax, uint64_t listSize)
  {
    Item<Key>* SH = NewSubHead();
    Item<Key>* ST = NewSubTail();
    Item<Key>* properSH = getProperItemAddress(SH);
    Item<Key>* properST = getProperItemAddress(ST);
    properST->keyMax = keyMax;
    std::atomic<int>* newStartCount = new std::atomic<int>(0);
    std::atomic<int>* newEndCount = new std::atomic<int>(0);
    properSH->startCount = properST->startCount = newStartCount;
    properSH->endCount = properST->endCount = newEndCount;
    properSH->next.store(ST);
    properSH->newLocation = nullptr;
    properST->newLocation = nullptr;
    properSH->sId = itemSid;
    properSH->ts = itemTs;

    RegistryValues<Key>* entry = registry.getByKey(keyMax); 
    entry->subtail = ST;
    entry->offset = 0;
    entry->startCount = newStartCount;
    entry->endCount = newEndCount;
    entry->itemCount = listSize;
    #ifdef DLL_DEBUG
    if(getServerId(entry->subtail) != SERVERID)
    {
      Item<Key>* node = nullptr;
      cout << node->key << endl;
    }
    #endif
    return SH;

  }

  Item<Key>* MoveReceive(Item<Key>* prev, Key key, bool isMarked,
    int itemSid, uint64_t itemTs)
  {
    Item<Key>* properPrev = getProperItemAddress(prev);

    Item<Key>* curr;
    Item<Key>* properCurr;
    Item<Key>* currPrev;
    Item<Key>* properCurrPrev;
    Item<Key>* temp;
    Item<Key>* newItem = new Item<Key>(key);
    do
    {
      curr = prev;
      properCurr = getProperItemAddress(curr);
      do
      {
        currPrev = curr;
        curr = properCurr->next.load();
        properCurr = getProperItemAddress(curr);
      } while(properCurr->ts >= properPrev->ts && properCurr->key != ST_KEY);

      properCurrPrev = getProperItemAddress(currPrev);
      temp = properCurrPrev->next.load(); // Get my next
      if (isMarked)
        newItem->next.store(getMarkedRef(temp)) ;
      else
        newItem->next.store(temp);  // Point newItem to my next
      newItem->startCount = properCurrPrev->startCount;
      newItem->endCount = properCurrPrev->endCount;
      newItem->newLocation = properCurrPrev->newLocation;
      newItem->sId = itemSid;
      newItem->ts = itemTs;
    } while(properCurrPrev->next.compare_exchange_weak(
      temp, getItemRef(newItem, isMarkedRef(temp))) == false);
    return getItemRef(newItem);

  }

  Item<Key>* MoveSubTailReceive(Item<Key>* prev, Key key, bool isMarked,
    int itemSid, uint64_t itemTs, Item<Key>* subTailNext)
  {
    assert(key == ST_KEY);
    Item<Key>* curr = prev;
    Item<Key>* properCurr = getProperItemAddress(curr);
    do
    {
      curr = properCurr->next.load();
      properCurr = getProperItemAddress(curr);
    } while(properCurr->key != ST_KEY);

    properCurr->next.store(subTailNext);
    return curr;
  }

  bool SwitchReceive(Key key_max, Item<Key>* newSH)
  {
    RegistryValues<Key>* entry = registry.getByKey(key_max);
    entry->lastMove = std::chrono::high_resolution_clock::now();
    entry->subhead = newSH;
    return true;
  }

  inline uint64_t GetSize() {
    
    return registry.getListSize();
  }

  /// @brief Used by Split to adjust registry globally 
  bool RegisterSublist(Key keyMin, Item<Key>* rightSH) {
    // Initialization
    if(keyMin == std::numeric_limits<int64_t>::min()) {
      RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(nullptr, nullptr, 0,
        rightSH, nullptr, keyMin, std::numeric_limits<int64_t>::max());
      registry.addEntry(newRegistryValue);
      return true;  
    }
    // Split
    RegistryValues<Key>* leftEntry = registry.getByKey(keyMin);

    RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(nullptr,
      nullptr, 0, rightSH, nullptr, keyMin, leftEntry->key_max);
    registry.addEntry(newRegistryValue);

    leftEntry->key_max = keyMin;
    return true;
  }

  /// @brief 
  /// @param SL 
  /// @param node 
  /// @return The new registry value
  RegistryValues<Key>* Split(RegistryValues<Key>* entry, Item<Key>* node)
  {
    Item<Key>* SL = entry->subhead;
    
    std::atomic<int>* newStartCount = new std::atomic<int>(0);
    std::atomic<int>* newEndCount = new std::atomic<int>(0);
    splitCheckCount = 0;
    Item<Key>* ST = NewSubTail();
    Item<Key>* properST = getProperItemAddress(ST);
    Item<Key>* SH = NewSubHead();
    Item<Key>* properSH = getProperItemAddress(SH);

    // The proper address for the node argument
    Item<Key>* properNode = getProperItemAddress(node);

    // Before: SH1 -> 1 -> 2 -> node -> node+1 -> node+2 _. .. -> ST1
    // Assign the ST's next to be the start of the next sublist     
    // ST -> SH
    properSH->startCount = newStartCount;
    properSH->endCount = newEndCount;
    properST->next.store(SH); 
    properST->keyMax = properNode->key;
    properST->startCount = entry->startCount;
    properST->endCount = entry->endCount;

    Item<Key>* next; 

    properST->startCount = properNode->startCount;
    properST->endCount = properNode->endCount;

    // ST -> SH -> node+1 -> node+2 -> ... ST1
    do
    {
      next = properNode->next.load();  // The original item we are splitting at's next
      if(isMarkedRef(next)) { // If marked, split cannot succeed as node can get delinked
        delete newStartCount;
        delete newEndCount;
        delete properST;
        delete properSH;
        return nullptr;
      }
      getProperItemAddress(SH)->next.store(next); // The new SH's next is now the original item's next
      // Keep doing that until the node we are splitting at's next is switched to the new ST.
      getProperItemAddress(SH)->ts = ts.fetch_add(1);

      if (properNode->next.compare_exchange_weak(next, ST))
      {
        break;
      }

    } while (true);

    // node -> ST -> SH -> node+1 -> node+2 -> ... ST1
    // Subsequently, that means the other links to node bring us to:
    // After SH1 -> 1 -> 2 -> node -> ST -> SH -> node+1 -> node+2 -> ... ST1
    // Starts off as SH. Goes to set start and endcount from SH - ST1 to be 0

    Item<Key>* curr = getProperItemAddress(SH)->next.load();

    Item<Key>* prev, *reffedCurr;
    Item<Key>* properPrev;
    do
    {
      reffedCurr = getProperItemAddress(curr);
      prev = curr;
      properPrev = reffedCurr;
      reffedCurr->startCount = newStartCount;
      reffedCurr->endCount = newEndCount;

      curr = reffedCurr->next;

    } while (properPrev->key != ST_KEY);

    int a1, a2; // Ofset counters 
    do
    {
      splitCheckCount++;
      a1 = newStartCount->load() - newEndCount->load(); 
      a2 = properNode->startCount->load() - properNode->endCount->load();

    } while (a1 + a2 != entry->offset);

    // Add to our registry
    RegistryValues<Key>* newRegistryValue = new RegistryValues<Key>(newStartCount,
      newEndCount, a1, SH, prev, properNode->key, entry->key_max);
    
    registry.addEntry(newRegistryValue);
  
    entry->offset = a2;
    entry->key_max = properNode->key;
    entry->subtail = ST;

    for (int i = 0; i < AMOUNTOFSERVERS; i++) {
      if (i != SERVERID) {
        serverAsClients->at(i).registerSublist(properNode->key, (uint64_t) SH);
      }
    }


    // Return the new RegistryValue
    return newRegistryValue;
  }

  Registry<Key>* GetRegistry()  {return &registry; }

};

#endif
