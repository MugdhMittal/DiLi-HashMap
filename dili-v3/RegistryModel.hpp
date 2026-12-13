#include "Utility.hpp"
#include <chrono>


typedef std::chrono::_V2::system_clock::time_point TimeType;

// This should come from server config later
// V1-c: a limit only (addEntry refuses to grow past it); no array of this size is allocated
const int MAX_SUBLISTS = 400000;
const int THETA = 5000;


/// @brief Struct for registry values
/// @brief An entry covers the keys in (key_min, key_max] (spec 2)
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
  Key key_min; // EXCLUSIVE, frozen. KEY_NEG_INF for the leftmost
  std::atomic<Key> key_max; // INCLUSIVE. Shrinks on Split, grows on Merge
  TimeType lastMove = std::chrono::high_resolution_clock::now() - std::chrono::milliseconds(2*THETA);

  RegistryValues(std::atomic<int64_t>* start, std::atomic<int64_t>* end, int64_t off,
    Item<Key>* head, Item<Key>* tail, Key kmin, Key kmax, uint64_t listSize=0)
    : startCount(start), endCount(end), offset(off), subhead(head), subtail(tail),
      itemCount(listSize), key_min(kmin), key_max(kmax) {}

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

/// @brief V1-c: sized to the live entry count instead of MAX_SUBLISTS
template<class Key>
struct RegistryDescriptor
{
  RegistryValues<Key>** registry;
  int registrySize = 0;
  int capacity;
  explicit RegistryDescriptor(int cap) : registry(new RegistryValues<Key>*[cap]()), capacity(cap) {}
  ~RegistryDescriptor() { delete[] registry; }
};
