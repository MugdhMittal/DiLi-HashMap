#ifndef ITEM_REF_HPP
#define ITEM_REF_HPP
#include <atomic>
#include <cstdint>
#include <iostream>

/// @brief D2: the node kind replaces the reserved SH_KEY / ST_KEY, because every
/// @brief 64-bit so-key is a user key
enum class Kind : uint8_t { REG, SH, ST, DUMMY }; // D8: DUMMY is a bucket dummy inside a sublist

/// @brief A list node. alignas(8) keeps bits 0-2 of its address free for
/// @brief the MARK tag (spec 1.1, 2)
template <class Key>
class alignas(8) Item
{
public:
  Key key; // so-key (REG only). Frozen before publication
  Kind kind = Kind::REG; // Frozen before publication (D2)
  std::atomic<Key> keyMax{Key()}; // ST only: inclusive bound = last so-key of its class
  std::atomic<bool> transparent{false}; // ST only: set by Merge (D3)
  uint64_t ts;
  int sId;
  std::atomic<Item<Key>*> next; // MARK bit
  // Shared by every item of one sublist. Split and Merge re-point them (spec 1.2.2)
  std::atomic<std::atomic<int64_t>*> startCount{nullptr};
  std::atomic<std::atomic<int64_t>*> endCount{nullptr};
  std::atomic<Item<Key>*> newLocation{nullptr}; // Set by MoveItem or by a replicate reply

  Item(Key key, Kind kind = Kind::REG) : key(key), kind(kind), next(nullptr) {}

  /// @brief Explicit conversion for uint64_t
  explicit operator uint64_t() const
  {
    return reinterpret_cast<uint64_t>(this);
  }
};

#endif
