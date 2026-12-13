#include "Utility.hpp"
#include <chrono>
#include <vector>


typedef std::chrono::_V2::system_clock::time_point TimeType;

// This should come from server config later
// Size of the local-entry snapshot arrays filled by Registry::getSS
const int MAX_SUBLISTS = 400000;
const int THETA = 5000;


/// @brief D8: per-sublist split-ordered bucket index; immutable except the slot CASes. A fresh one is allocated
/// @brief (never shared, never freed: M1) whenever an entry's class changes
template<class Key>
struct BucketIndex
{
  int depth; // class depth when built
  Key lo; // class lo when built
  std::atomic<Item<Key>*>* slot; // 2^BUCKET_BITS refs to dummies; slot[0] = the subhead, the rest start as nullptr
  std::atomic<bool> filled{false}; // D8 F1+: set by fillIndex once every slot holds its dummy

  BucketIndex(int depth, Key lo, Item<Key>* subhead) : depth(depth), lo(lo),
    slot(new std::atomic<Item<Key>*>[size_t(1) << BUCKET_BITS]())
  {
    slot[0].store(subhead);
  }
};

/// @brief D8: bucket of the so-key in index x
template<class Key>
inline int bucketOf(BucketIndex<Key>* x, Key so) { return (int)((so - x->lo) >> (64 - x->depth - BUCKET_BITS)); }
/// @brief D8: the first so-key of bucket j, the key of its dummy
template<class Key>
inline Key dkey(BucketIndex<Key>* x, int j) { return x->lo + ((Key)j << (64 - x->depth - BUCKET_BITS)); }
/// @brief D8 (A.9): j with its lowest set bit cleared (j > 0). The parent's dummy precedes j's by lowbit(j) buckets
inline int parentOf(int j) { return j & (j - 1); } // D8 (A.9): clears the LOWEST set bit: the adjacent coarser bucket in split order

/// @brief Struct for registry values
/// @brief D5: an entry covers exactly one dyadic class [key_min, key_max] of depth depth:
/// @brief key_max - key_min + 1 = 2^(64 - depth) and key_min = 0 mod 2^(64 - depth) (Invariant D)
/// @tparam Key
template<class Key>
struct RegistryValues
{
  // Fields written after publication are atomic (spec 1.2.2)
  std::atomic<std::atomic<int64_t>*> startCount;
  std::atomic<std::atomic<int64_t>*> endCount;
  std::atomic<int64_t> offset; // startCount - endCount when no update is in flight
  std::atomic<Item<Key>*> subhead; // Used to identify the sublist for non client operations. Id bits name the owner
  std::atomic<Item<Key>*> subtail; // To consume subtail->next fast in MoveLock() and switchPrevSTRight(). Owner only
  uint64_t itemCount = 0; // Only read and modified by Delinker / load balancer thread
  std::atomic<int64_t>* lastCountPtr = nullptr; // D9: the start-counter pointer at the last Phase-1 walk (background thread only)
  int64_t lastCountSc = 0; // D9: its value, read BEFORE that walk (background thread only)
  Key key_min; // lo: INCLUSIVE, frozen
  std::atomic<Key> key_max; // hi: INCLUSIVE. Shrinks on Split, grows on Merge
  std::atomic<int> depth; // prefix length, 0..64
  std::atomic<BucketIndex<Key>*> bix{nullptr}; // D8: nullptr while the subhead is remote
  TimeType lastMove = std::chrono::high_resolution_clock::now() - std::chrono::milliseconds(2*THETA);

  RegistryValues(std::atomic<int64_t>* start, std::atomic<int64_t>* end, int64_t off,
    Item<Key>* head, Item<Key>* tail, Key kmin, Key kmax, int depth, uint64_t listSize=0)
    : startCount(start), endCount(end), offset(off), subhead(head), subtail(tail),
      itemCount(listSize), key_min(kmin), key_max(kmax), depth(depth) {}

  RegistryValues() {
    std::cout << "We shouldn't be needing this constructor" << std::endl;
    startCount = nullptr;
    endCount = nullptr;
    offset = 0;
    subhead = nullptr;
  };

  ~RegistryValues()
  {
    delete startCount.load();
    delete endCount.load();
  }

  RegistryValues(const RegistryValues&) = delete;  // Avoid copy

  RegistryValues& operator=(const RegistryValues&) = delete;

};

/// @brief D5: the O(1) extendible directory. slot.size() == 2^d; slot j names the entry
/// @brief whose class holds the so-keys with top d bits equal to j
template<class Key>
struct RegistryDescriptor
{
  int d = 0;
  std::vector<RegistryValues<Key>*> slot;
};
