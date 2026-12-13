#include "RegistryModel.hpp"

/// @brief Struct with member functions for registry
/// @tparam Key
//TODO: Freeing deleted sublist entries when it is safe
template<class Key>
struct Registry 
{
  std::atomic<RegistryWrapper<Key>*> sortedRegistry = new RegistryWrapper<Key>();
  uint64_t listSize = 0;

  void storeListSize(uint64_t calcedSize) {
    listSize = calcedSize;
  }
  // Used by List constructor, split and move
  bool addEntry(RegistryValues<Key>* entry)
  {
    Key newKey = entry->key_min;
    RegistryWrapper<Key>* newWrapper = new RegistryWrapper<Key>();
    RegistryDescriptor<Key>* newDescriptor = newWrapper->getPtr();
    RegistryWrapper<Key>* currWrapper;
    RegistryDescriptor<Key>* currDescriptor;
    do {
      while (true) {
        currWrapper = sortedRegistry.load();
        currDescriptor = currWrapper->getPtr();
        if (currWrapper != sortedRegistry.load()) {
          currWrapper->releasePtr();
          continue;
        }
        break;
      } 
      if (currDescriptor->registrySize == MAX_SUBLISTS)
        return false;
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
      while(newDescriptor->registry[i] != nullptr) {
        newDescriptor->registry[i] = nullptr;
        i++;
      }
    } while(! sortedRegistry.compare_exchange_weak(currWrapper, newWrapper));
    newWrapper->releasePtr();
    // Twice to enable deletion
    currWrapper->releasePtr();
    currWrapper->releasePtr();
    return true;
  }

  // Used by load balancing logic
//   inline RegistryValues<Key>* getEntry(int index)
//   { 
//     RegistryWrapper<Key>* currWrapper;
//     RegistryDescriptor<Key>* currDescriptor;
//     while (true) {
//       currWrapper = sortedRegistry.load();
//       currDescriptor = currWrapper->getPtr();
//       if (currWrapper != sortedRegistry.load()) {
//         currWrapper->releasePtr();
//         continue;
//       }
//       break;
//     }
//     RegistryValues<Key>* result = currDescriptor->registry[index];
//     currWrapper->releasePtr();
//     return result;
//   }

  // Used by client operations
  inline RegistryValues<Key>* getByKey(int64_t key)
  { 
    RegistryWrapper<Key>* currWrapper;
    RegistryDescriptor<Key>* currentDescriptor;
    while (true) {
      currWrapper = sortedRegistry.load();
      currentDescriptor = currWrapper->getPtr();
      if (currWrapper != sortedRegistry.load()) {
        currWrapper->releasePtr();
        continue;
      }
      break;
    }
    int left = 0;
    int right = currentDescriptor->registrySize - 1;
    int middle;
    RegistryValues<Key>** registryArray = currentDescriptor->registry;
    while (left <= right) {
      middle = (left + right)/2;
      if (key <= registryArray[middle]->key_min)
        right = middle -1;
      else if (key > registryArray[middle]->key_max)
        left = middle + 1;
      else {
          RegistryValues<Key>* result = registryArray[middle];
          currWrapper->releasePtr();
          return result;
      }
    }
    currWrapper->releasePtr();
    return nullptr;
  }

    // Below operations only use a snapshot of the registry

  // Used in split, move, switch and load balancing logic
  int getSS(RegistryValues<Key>* ss[]) 
  {
    RegistryWrapper<Key>* currWrapper;
    RegistryDescriptor<Key>* currentDescriptor;
    while (true) {
      currWrapper = sortedRegistry.load();
      currentDescriptor = currWrapper->getPtr();
      if (currWrapper != sortedRegistry.load()) {
        currWrapper->releasePtr();
        continue;
      }
      break;
    }
    int i = 0, j=0;
    for(i = 0; i < currentDescriptor->registrySize; i++) {
      if (getServerId(currentDescriptor->registry[i]->subhead) == SERVERID) {
        ss[j] = currentDescriptor->registry[i];
        j++;
      }
      if(currentDescriptor->registry[i] == nullptr)
        break;
    }
    ss[j] = nullptr;
    currWrapper->releasePtr();
    return i;
  }

  inline int getSize() {
    RegistryWrapper<Key>* currWrapper;
    RegistryDescriptor<Key>* currentDescriptor;
    while (true) {
      currWrapper = sortedRegistry.load();
      currentDescriptor = currWrapper->getPtr();
      if (currWrapper != sortedRegistry.load()) {
        currWrapper->releasePtr();
        continue;
      }
      break;
    }
    int sizeResult = currentDescriptor->registrySize;
    currWrapper->releasePtr();
    return sizeResult;
  }

  uint64_t getListSize() {
    return listSize;
  }

};

