#include <mutex>
#include <vector>
#include "RegistryModel.hpp"
#include "HazardPointers.hpp"
#include <new>
#include <cstdlib>

/// @brief Struct with member functions for registry
/// @brief D5: an O(1) extendible directory, copy-on-write, snapshots protected by hazard pointers
/// @brief (V1-d, spec Section 3). Readers are wait-free: one array read. Writers build a
/// @brief new directory and CAS-publish it, retrying on conflict.
/// @tparam Key
//TODO: Freeing deleted sublist entries when it is safe
template<class Key>
struct Registry
{
  std::atomic<RegistryDescriptor<Key>*> sortedRegistry = newDirectory(0);
  std::mutex retiredMutex; // V1-d: writers are rare (Split, Merge, RegisterSublist handlers)
  std::vector<RegistryDescriptor<Key>*> retired; // V1-d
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

  /// @brief An empty directory of depth d (2^d null slots)
  /// @brief L1: no depth cap. If the 2^d slots cannot be allocated the server aborts
  static RegistryDescriptor<Key>* newDirectory(int d)
  {
    RegistryDescriptor<Key>* dir = new RegistryDescriptor<Key>();
    dir->d = d;
    try {
      if (d >= 63) throw std::bad_alloc();
      dir->slot.assign(size_t(1) << d, nullptr);
    }
    catch (const std::bad_alloc&) {
      std::cout << "Registry: cannot allocate a directory of depth d = " << d << " (L1)" << std::endl;
      abort();
    }
    return dir;
  }

  /// @brief V1-d: reads the current directory and protects it in the writer's hazard slot 1
  RegistryDescriptor<Key>* acquire()
  {
    return hpAcquire(sortedRegistry, 1);
  }

  /// @brief CAS-publishes n in place of cur. Releases the writer's slot either way. V1-d: the old
  /// @brief directory is retired, the unpublished one freed at once
  bool publish(RegistryDescriptor<Key>* cur, RegistryDescriptor<Key>* n)
  {
    RegistryDescriptor<Key>* expected = cur;
    if (sortedRegistry.compare_exchange_strong(expected, n)) {
      hpRelease(1);
      retire(cur);
      return true;
    }
    hpRelease(1);
    delete n; // never published
    return false;
  }

  static inline size_t slotOf(Key key, int d)
  {
    return d == 0 ? 0 : size_t(key >> (64 - d));
  }

  /// @return the 2^(d - depth) slots of entry's class in a directory of depth d
  static std::pair<size_t, size_t> slotRange(RegistryValues<Key>* entry, int d)
  {
    size_t last = d == 0 ? 0 : size_t(entry->key_max.load() >> (64 - d));
    size_t first = last - ((size_t(1) << (d - entry->depth.load())) - 1);
    return {first, last};
  }

  /// @brief Used by client operations. O(1)
  inline RegistryValues<Key>* getByKey(Key key)
  {
    RegistryDescriptor<Key>* dir = hpAcquire(sortedRegistry, 0); // V1-d: no shared RMW
    RegistryValues<Key>* result = dir->slot[slotOf(key, dir->d)];
    hpRelease(0); // V1-d
    return result;
  }

  /// @brief Used by List constructor, split and RegisterSublist. Installs entry in its
  /// @brief slots, doubling the directory first if entry is deeper than d
  bool addEntry(RegistryValues<Key>* entry)
  {
    while (true) {
      RegistryDescriptor<Key>* cur = acquire();
      int d2 = std::max(cur->d, entry->depth.load());
      RegistryDescriptor<Key>* n = newDirectory(d2);
      for (size_t j = 0; j < n->slot.size(); j++)
        n->slot[j] = cur->slot[j >> (d2 - cur->d)];
      auto [first, last] = slotRange(entry, d2);
      for (size_t j = first; j <= last; j++)
        n->slot[j] = entry;
      if (publish(cur, n))
        return true;
    }
  }

  /// @brief Used by Merge: old's slots now name nw
  void repoint(RegistryValues<Key>* old, RegistryValues<Key>* nw)
  {
    while (true) {
      RegistryDescriptor<Key>* cur = acquire();
      RegistryDescriptor<Key>* n = newDirectory(cur->d);
      n->slot = cur->slot; // copy
      auto [first, last] = slotRange(old, n->d);
      for (size_t j = first; j <= last; j++)
        n->slot[j] = nw;
      if (publish(cur, n))
        return;
    }
  }

  static bool anyEntryWithDepth(RegistryDescriptor<Key>* dir, int d)
  {
    for (RegistryValues<Key>* entry : dir->slot)
      if (entry != nullptr && entry->depth.load() == d)
        return true;
    return false;
  }

  /// @brief Shrinks the directory while no entry has depth d. May halve more than once
  void tryHalve()
  {
    while (true) {
      RegistryDescriptor<Key>* cur = acquire();
      if (cur->d == 0 || anyEntryWithDepth(cur, cur->d)) {
        hpRelease(1);
        return;
      }
      RegistryDescriptor<Key>* n = newDirectory(cur->d - 1);
      for (size_t j = 0; j < n->slot.size(); j++)
        n->slot[j] = cur->slot[2 * j];
      publish(cur, n);
    }
  }

  /// @brief Walks the entries by key, so f may Split or Merge its entry
  template <class F> void forEachLocalEntry(F f)
  {
    Key key = 0;
    while (true) {
      RegistryValues<Key>* entry = getByKey(key);
      if (entry == nullptr)
        return;
      if (getServerId(entry->subhead.load()) == SERVERID)
        f(entry);
      Key h = entry->key_max.load();
      if (h == std::numeric_limits<Key>::max())
        return;
      key = h + 1;
    }
  }

  /// @return The same-depth sibling class of entry, or nullptr
  RegistryValues<Key>* buddyOf(RegistryValues<Key>* entry)
  {
    int l = entry->depth.load();
    if (l == 0)
      return nullptr;
    Key S = Key(1) << (64 - l); // class size (l >= 1, so it fits)
    bool isLeft = (entry->key_min & S) == 0;
    RegistryValues<Key>* b = getByKey(isLeft ? entry->key_max.load() + 1 : entry->key_min - 1);
    return b->depth.load() == l ? b : nullptr;
  }

  // Below operations only use a snapshot of the registry

  /// @brief Used in move, switch and load balancing logic: the local entries in key order,
  /// @brief nullptr-terminated
  /// @return the number of entries visited
  int getSS(RegistryValues<Key>* ss[])
  {
    int i = 0, j = 0;
    Key key = 0;
    while (j < MAX_SUBLISTS - 1) {
      RegistryValues<Key>* entry = getByKey(key);
      if (entry == nullptr)
        break;
      i++;
      if (getServerId(entry->subhead.load()) == SERVERID) {
        ss[j] = entry;
        j++;
      }
      Key h = entry->key_max.load();
      if (h == std::numeric_limits<Key>::max())
        break;
      key = h + 1;
    }
    ss[j] = nullptr;
    return i;
  }

  /// @return the number of entries
  inline int getSize() {
    int n = 0;
    Key key = 0;
    while (true) {
      RegistryValues<Key>* entry = getByKey(key);
      if (entry == nullptr)
        return n;
      n++;
      Key h = entry->key_max.load();
      if (h == std::numeric_limits<Key>::max())
        return n;
      key = h + 1;
    }
  }

  /// @return the directory depth d
  inline int getDirectoryDepth() {
    RegistryDescriptor<Key>* dir = hpAcquire(sortedRegistry, 0); // V1-d
    int d = dir->d;
    hpRelease(0); // V1-d
    return d;
  }

  uint64_t getListSize() {
    return listSize;
  }

};
