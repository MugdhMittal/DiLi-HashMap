#include "Utility.hpp"
#include <chrono>


typedef std::chrono::_V2::system_clock::time_point TimeType;

// This should come from server config later
const int MAX_SUBLISTS = 400000;
const int THETA = 5000;


/// @brief Struct for registry values
/// @tparam Key
template<class Key>
struct RegistryValues
{
  std::atomic<int>* startCount;
  std::atomic<int>* endCount;
  int offset;
  Item<Key>* subhead; // Used to identify the sublist for non client operations
  Item<Key>* subtail; // To consume subtail->next fast in MoveLock() and switchPrevSTRight()
  uint64_t itemCount = 0; // Only read and modified by Delinker / load balancer thread
  Key key_min;
  Key key_max;
  TimeType lastMove = std::chrono::high_resolution_clock::now() - std::chrono::milliseconds(2*THETA);

  RegistryValues(std::atomic<int>* start, std::atomic<int>* end, int off,
    Item<Key>* head, Item<Key>* tail, Key kmin, Key kmax, uint64_t listSize=0)
    : startCount(start), endCount(end), offset(off), subhead(head), subtail(tail),
      key_min(kmin), key_max(kmax), itemCount(listSize) {}

  RegistryValues() {
    std::cout << "We shouldn't be needing this constructor" << std::endl;
    startCount = nullptr;
    endCount = nullptr;
    offset = 0;
    subhead = nullptr;
  };

  ~RegistryValues()
  {
    delete startCount;
    delete endCount;
  }

  RegistryValues(const RegistryValues&) = delete;  // Avoid copy

  RegistryValues& operator=(const RegistryValues&) = delete;

};

template<class Key>
struct RegistryDescriptor
{
  RegistryValues<Key>* registry[MAX_SUBLISTS] = {nullptr};
  int registrySize = 0;
};

template<class Key>
struct RegistryWrapper
{
  RegistryDescriptor<Key>* registryObj = new RegistryDescriptor<Key>();
  std::atomic<int>* refCount = new std::atomic<int>(1);
  std::atomic<bool> reached = false;
  RegistryDescriptor<Key>* getPtr() {
    refCount->fetch_add(1);
    return registryObj;
  }
  void releasePtr() {
    if(refCount->fetch_sub(1) == 1) {
      bool iDelete = false;
      if (reached.compare_exchange_weak(iDelete, true)) {
        delete registryObj;
        // std::cout << "Delete has been called : " << refCount->load() << std::endl;
      }
    }
  }
};