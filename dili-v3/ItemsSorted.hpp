#ifndef ITEM_REF_HPP
#define ITEM_REF_HPP
#include <atomic>
#include <iostream>

/// @brief A list node. alignas(8) keeps bits 0-2 of its address free for
/// @brief the MARK tag (spec 1.1, 2)
template <class Key>
class alignas(8) Item
{
public:
  Key key; // Frozen before publication
  std::atomic<Key> keyMax{Key()}; // Used by subtails. Merge rewrites it
  uint64_t ts;
  int sId;
  std::atomic<Item<Key>*> next; // MARK bit
  // Shared by every item of one sublist. Split and Merge re-point them (spec 1.2.2)
  std::atomic<std::atomic<int64_t>*> startCount{nullptr};
  std::atomic<std::atomic<int64_t>*> endCount{nullptr};
  std::atomic<Item<Key>*> newLocation{nullptr}; // Set by MoveItem or by a replicate reply

  Item(Key key) : key(key), next(nullptr) {}

  /// @brief Explicit conversion for uint64_t
  explicit operator uint64_t() const
  {
    return reinterpret_cast<uint64_t>(this);
  }
};

#endif
