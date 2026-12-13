#ifndef HARRIS_UTILITY_HPP
#define HARRIS_UTILITY_HPP
#include "Node.hpp"

/// @brief Gets whether this Node is logically deleted
/// @return true if marked (logically deleted). false otherwise
template<class KeyType>
bool is_marked_reference(Node<KeyType>* node)
{
  // Reinterpret the pointer as an integer (uintptr_t) and check the lowest bit
  return ( (reinterpret_cast<uintptr_t>(node) & 0x1) != 0 );
}

/// @brief Gets the unmarked reference to next
/// @return The true next pointer
template<class KeyType>
Node<KeyType>* get_unmarked_reference(Node<KeyType>* node)
{
  // Casts to ptr to int and then clears the last bit then cast it to a Node<int>*
  return reinterpret_cast<Node<KeyType>*>(reinterpret_cast<uintptr_t>(node) & ~std::uintptr_t(1));
}

/// @brief Gets a new Node who's address would be the marked reference of this node
template<class KeyType>
Node<KeyType>* get_marked_reference(Node<KeyType>* node)
{
  return reinterpret_cast<Node<KeyType>*>(reinterpret_cast<uintptr_t>(node) | std::uintptr_t(1));
}
#endif