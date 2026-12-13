#ifndef DLL_HAZARD_POINTERS_HPP
#define DLL_HAZARD_POINTERS_HPP

#include <atomic>
#include <cstdlib>
#include <iostream>

/////////////////////////////////////////////////////////
//                                                     //
//    V1-d: hazard pointers for registry snapshots     //
//    (deviations doc Section 15)                      //
//                                                     //
/////////////////////////////////////////////////////////

/// @brief V1-d: at most this many threads touch registries at the same time (ids are recycled when a thread ends)
constexpr int MAX_THREADS = 512;

/// @brief V1-d: one slot pair per thread, on its own cache line pair. Slot 0 is the reader's, slot 1 is the
/// @brief writers', so a writer called from a reader's test hook does not unprotect the reader's snapshot
struct alignas(64) HpSlot
{
  std::atomic<void*> p[2] = {nullptr, nullptr};
};

inline HpSlot hp[MAX_THREADS]; // V1-d
inline std::atomic<bool> hpUsed[MAX_THREADS]; // V1-d: thread ids in use

/// @brief V1-d: the thread's id, taken on first use and returned when the thread ends
struct HpThreadId
{
  int id = -1;
  HpThreadId()
  {
    for (int i = 0; i < MAX_THREADS; i++) {
      if (!hpUsed[i].exchange(true)) {
        id = i;
        return;
      }
    }
    std::cout << "V1-d: more than " << MAX_THREADS << " threads use the registry at once" << std::endl;
    abort();
  }
  ~HpThreadId()
  {
    hp[id].p[0].store(nullptr);
    hp[id].p[1].store(nullptr);
    hpUsed[id].store(false);
  }
};

inline int myTid() // V1-d
{
  thread_local HpThreadId t;
  return t.id;
}

/// @brief V1-d: publish the snapshot in the thread's slot and re-validate. One store and one load, no shared RMW.
/// @param cur the atomic pointer to the current snapshot
/// @param slot 0 for readers, 1 for writers
template<class T>
inline T* hpAcquire(std::atomic<T*>& cur, int slot)
{
  int t = myTid();
  while (true) {
    T* s = cur.load();
    hp[t].p[slot].store(s); // seq_cst
    if (cur.load() == s)
      return s;
  }
}

inline void hpRelease(int slot) // V1-d
{
  hp[myTid()].p[slot].store(nullptr);
}

/// @brief V1-d: true if some thread holds p. Called by the writer that retired p
inline bool hpHeld(const void* p)
{
  for (int i = 0; i < MAX_THREADS; i++)
    if (hp[i].p[0].load() == p || hp[i].p[1].load() == p)
      return true;
  return false;
}

#endif
