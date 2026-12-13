#ifndef SPLIT_ORDERED_SET_HPP
#define SPLIT_ORDERED_SET_HPP

// Baseline B1: libcds SplitListSet (Shalev-Shavit split-ordered list) behind v1's
// HarrisList interface, so ClientService.hpp and sharedMemoryRun.cpp keep calling
// insert / find / remove (SOL baseline spec 2.2)
#include <cds/init.h>
#include <cds/gc/hp.h>
#include <cds/container/michael_list_hp.h>
#include <cds/container/split_list_set.h>
#include <vector>

#include "Config.hpp"

/// @brief Identity hash: keys arrive pre-hashed (YCSB FNV), as DiLi-SO assumes
struct Int64IdentityHash { size_t operator()(int64_t k) const { return (size_t)(uint64_t)k; } };
/// @brief Three-way compare for MichaelList
struct Int64Cmp { int operator()(int64_t a, int64_t b) const { return a < b ? -1 : (a > b ? 1 : 0); } };

/// @brief Michael's lock-free ordered list, dynamic two-level bucket table (libcds default)
struct SolTraits : public cds::container::split_list::traits {
  typedef cds::container::michael_list_tag ordered_list;
  typedef Int64IdentityHash hash;
  struct ordered_list_traits : public cds::container::michael_list::traits {
    typedef Int64Cmp compare;
  };
};
/// @brief Hazard-pointer reclamation (cds::gc::HP)
typedef cds::container::SplitListSet<cds::gc::HP, int64_t, SolTraits> SolSet;

/// @brief Attaches the calling thread to libcds on first use and detaches it at thread exit
struct CdsThreadGuard {
  CdsThreadGuard()  { if (!cds::threading::Manager::isThreadAttached()) cds::threading::Manager::attachThread(); }
  ~CdsThreadGuard() { cds::threading::Manager::detachThread(); }
};
inline void cdsAttach() { thread_local CdsThreadGuard g; (void)g; }

/// @brief Same name and interface as v1's baseline, so ClientService.hpp and sharedMemoryRun.cpp are unchanged
template <class KeyType = int64_t>
class HarrisList
{
private:
  SolSet set;
public:
  HarrisList() : set(SOL_EXPECTED_ITEMS, SOL_LOAD_FACTOR) {}
  bool insert(KeyType key) { cdsAttach(); return set.insert(key); }
  bool find(KeyType key)   { cdsAttach(); return set.contains(key); }
  bool remove(KeyType key) { cdsAttach(); return set.erase(key); }
  void dumpKeys(std::vector<KeyType>& out) const {
    cdsAttach();
    out.clear();
    for (auto it = set.cbegin(); it != set.cend(); ++it) {
      out.push_back(*it);
    }
  }
  size_t Size()            { return set.size(); }
};
#endif
