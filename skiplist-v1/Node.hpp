#ifndef HARRIS_NODE
#define HARRIS_NODE

#include <atomic>

const int MAX_LEVEL = 25;
// Node template
template <class KeyType>
class Node
{
public:
  KeyType key;
  int level;
  std::atomic<Node<KeyType>*> next[MAX_LEVEL] = {nullptr};

public:
  Node(KeyType key) : key(key){}
};

#endif