#include <algorithm>
#ifdef DLL_FAULT_INJECTION
#include <functional>
#endif
#include <mutex>
#include <vector>
#include "RegistryModel.hpp"
#include "HazardPointers.hpp"

/// @brief Struct with member functions for registry
/// @tparam Key
//TODO: Freeing deleted sublist entries when it is safe
template<class Key>
struct Registry 
{
  std::atomic<RegistryDescriptor<Key>*> sortedRegistry = new RegistryDescriptor<Key>(1); // V1-c: empty, capacity max(1, 0). V1-d: no wrapper, no refcount
  std::mutex retiredMutex; // V1-d: writers are rare (Split, Merge, RegisterSublist handlers)
  std::vector<RegistryDescriptor<Key>*> retired; // V1-d
  #ifdef DLL_FAULT_INJECTION
  /// @brief Test hook: runs in getByKey after the snapshot is loaded, before key_max is read
  std::function<void()> afterSnapshot;
  #endif
  uint64_t listSize = 0;

  /// @brief V1-d: a writer replaced old; free it once no thread holds it. Every 64 retirements
  void retire(RegistryDescriptor<Key>* old)
  {
    std::lock_guard<std::mutex> g(retiredMutex);
    retired.push_back(old);
    if (retired.size() < 64)
      return;
    size_t keep = 0;
    for (size_t i = 0; i < retired.size(); i++) {
      if (hpHeld(retired[i]))
        retired[keep++] = retired[i];
      else
        delete retired[i];
    }
    retired.resize(keep);
  }

  void storeListSize(uint64_t calcedSize) {
    listSize = calcedSize;
  }
  // Used by List constructor, split and move
  bool addEntry(RegistryValues<Key>* entry)
  {
    Key newKey = entry->key_min;
    while (true) {
      RegistryDescriptor<Key>* currDescriptor = hpAcquire(sortedRegistry, 1); // V1-d
      if (currDescriptor->registrySize == MAX_SUBLISTS) {
        hpRelease(1);
        return false;
      }
      // V1-c: the new copy holds exactly the live entries plus the new one
      RegistryDescriptor<Key>* newDescriptor = new RegistryDescriptor<Key>(currDescriptor->registrySize + 1);
      int i = 0;
      for (i = 0; i < currDescriptor->registrySize &&
        currDescriptor->registry[i]->key_min < newKey; i++) {
        newDescriptor->registry[i] = currDescriptor->registry[i];
      }
      newDescriptor->registry[i] = entry;
      for (; i < currDescriptor->registrySize; i++)
        newDescriptor->registry[i+1] = currDescriptor->registry[i];
      i++;
      newDescriptor->registrySize = i;
      // V1-c: no trailing clear loop, the array is value-initialised and has no slack
      RegistryDescriptor<Key>* expected = currDescriptor;
      if (sortedRegistry.compare_exchange_weak(expected, newDescriptor)) {
        hpRelease(1); // V1-d
        retire(currDescriptor); // V1-d
        return true;
      }
      // V1-c: the size may have changed: free this copy (never published) and allocate again
      delete newDescriptor;
      hpRelease(1);
    }
  }

  /// @brief Used by Merge. Copy-on-write copy of the registry without entry
  bool removeEntry(RegistryValues<Key>* entry)
  {
    while (true) {
      RegistryDescriptor<Key>* currDescriptor = hpAcquire(sortedRegistry, 1); // V1-d
      bool found = false;
      for (int i = 0; i < currDescriptor->registrySize; i++)
        if (currDescriptor->registry[i] == entry)
          found = true;
      if (!found) {
        hpRelease(1);
        return false;
      }
      // V1-c: the new copy holds exactly the remaining live entries
      RegistryDescriptor<Key>* newDescriptor = new RegistryDescriptor<Key>(std::max(1, currDescriptor->registrySize - 1));
      int j = 0;
      for (int i = 0; i < currDescriptor->registrySize; i++) {
        if (currDescriptor->registry[i] == entry)
          continue;
        newDescriptor->registry[j] = currDescriptor->registry[i];
        j++;
      }
      newDescriptor->registrySize = j;
      RegistryDescriptor<Key>* expected = currDescriptor;
      if (sortedRegistry.compare_exchange_weak(expected, newDescriptor)) {
        hpRelease(1); // V1-d
        retire(currDescriptor); // V1-d
        return true;
      }
      // V1-c: the size may have changed: free this copy (never published) and allocate again
      delete newDescriptor;
      hpRelease(1);
    }
  }

  /// @brief Used by the merge phase. The entry right of entry, or nullptr for the rightmost
  RegistryValues<Key>* rightNeighbour(RegistryValues<Key>* entry)
  {
    Key keyMax = entry->key_max.load();
    return (keyMax == std::numeric_limits<int64_t>::max()) ? nullptr : getByKey(keyMax + 1);
  }

  // Used by client operations
  inline RegistryValues<Key>* getByKey(int64_t key)
  { 
    while (true) { // FIX-R5
      RegistryDescriptor<Key>* currentDescriptor = hpAcquire(sortedRegistry, 0); // V1-d: no shared RMW
      #ifdef DLL_FAULT_INJECTION
      if (afterSnapshot)
        afterSnapshot();
      #endif
      int left = 0;
      int right = currentDescriptor->registrySize - 1;
      int middle;
      RegistryValues<Key>* result = nullptr;
      RegistryValues<Key>** registryArray = currentDescriptor->registry;
      // C10: v1's binary search, which is correct, unlike v3's printed Alg. 3 [331-337]
      while (left <= right) {
        middle = (left + right)/2;
        // K1: the leftmost entry also covers INT64_MIN
        bool belowMin = (registryArray[middle]->key_min != KEY_NEG_INF) ?
          (key <= registryArray[middle]->key_min) : false;
        if (belowMin)
          right = middle -1;
        else if (key > registryArray[middle]->key_max.load())
          left = middle + 1;
        else {
          result = registryArray[middle];
          break;
        }
      }
      hpRelease(0); // V1-d
      if (result != nullptr)
        return result;
      // FIX-R5: an older snapshot met a key_max already shrunk by Split.
      // The snapshot holding the right entry was published before that shrink: reload and retry.
    }
  }

    // Below operations only use a snapshot of the registry

  // Used in split, move, switch and load balancing logic
  int getSS(RegistryValues<Key>* ss[]) 
  {
    RegistryDescriptor<Key>* currentDescriptor = hpAcquire(sortedRegistry, 0); // V1-d
    int i = 0, j=0;
    for(i = 0; i < currentDescriptor->registrySize; i++) {
      if (getServerId(currentDescriptor->registry[i]->subhead.load()) == SERVERID) {
        ss[j] = currentDescriptor->registry[i];
        j++;
      }
      if(currentDescriptor->registry[i] == nullptr)
        break;
    }
    ss[j] = nullptr;
    hpRelease(0); // V1-d
    return i;
  }

  inline int getSize() {
    RegistryDescriptor<Key>* currentDescriptor = hpAcquire(sortedRegistry, 0); // V1-d
    int sizeResult = currentDescriptor->registrySize;
    hpRelease(0); // V1-d
    return sizeResult;
  }

  uint64_t getListSize() {
    return listSize;
  }

};

