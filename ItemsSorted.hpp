#ifndef ITEM_REF_HPP
#define ITEM_REF_HPP
#include <atomic>
#include <iostream>

template <class Key>
class Item
{
public:
  Key key;
  Key keyMax;// Used by Dummy Node
  uint64_t ts;
  int sId;
  std::atomic<Item<Key>*> next;
  std::atomic<int>* startCount;
  std::atomic<int>* endCount;
  Item<Key>* newLocation = nullptr;

  Item(Key key) : key(key), next(nullptr) {}

  /// @brief Explicit conversion for uint64_t
  explicit operator uint64_t() const
  {
    return reinterpret_cast<uint64_t>(this);
  }
};

#endif
