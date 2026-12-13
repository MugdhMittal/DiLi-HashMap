#ifndef HARRIS_LINKED_LIST
#define HARRIS_LINKED_LIST

// #include <assert.h>
#include "Utility.hpp"
#include <random>

using namespace std;
template<class KeyType = int64_t>
class HarrisList
{
private:

  /// @brief The head sentinel node
  Node<KeyType> *head;
  /// @brief The tail sentinel node
  Node<KeyType> *tail;
  #ifdef DLL_DEBUG
    /// @brief Size of the linked list
    std::atomic<size_t> size{0};
  #endif

  int rand_level() {
    int level = 1;
    int toss = rand()%2;
    while(toss && level < MAX_LEVEL) {
      level = level + 1;
      toss = rand()%2;
    }
    return level;
  }

  /// @brief Searches for the insertion range search_key would be
  /// @param search_key The key to find location of
  /// @param left_list Pointers to the node that would be on the left of search_key on each level
  /// @param right_list The nodes that would be to the right of search_key on each level, tail, or an existing search_key
  void search(KeyType search_key, Node<KeyType>* left_list[],  Node<KeyType>* right_list[])
  {
    Node<KeyType>* left;
    Node<KeyType>* left_next;
    Node<KeyType>* right;
    Node<KeyType>* right_next;
    retry: 
      left = head;
      for (int i = MAX_LEVEL - 1; i >= 0; i--) {
        left_next = left->next[i].load();
        if (is_marked_reference(left_next)) {
          goto retry;
        }
        // Find unmarked node pair at this level
        for (right = left_next; ; right = right_next) {
          // Skip marked nodes
          while (true) {
            right_next = right->next[i].load();
            if (!is_marked_reference(right_next))
              break;
            right = get_unmarked_reference(right_next);
          }
          if (right == tail || right->key >= search_key)
            break;
          left = right;
          left_next = right_next;
        }

        // Ensure left and right nodes are adjacent

        if ((left_next != right) &&
          ! (left->next[i].compare_exchange_weak(left_next, right)))
          goto retry;
        
          left_list[i] = left;
          right_list[i] = right;
      }
  }


public:

  /// @brief Creates a LinkedList
  HarrisList()
  {
    head = new Node<KeyType>(KeyType());
    tail = new Node<KeyType>(KeyType());
    head->level = MAX_LEVEL;
    tail->level = MAX_LEVEL;
    for(int i = 0; i < MAX_LEVEL; i++)
      head->next[i].store(tail);
    #ifdef DLL_DEBUG
      size = 0;
    #endif
  }

  ~HarrisList()
  {
    // TODO: Clean up the whole list. Traverse and delete nodes
    delete head;
    delete tail;
  }

  #ifdef DLL_DEBUG
  /// @brief Gets the size of the LL
  /// @return Size of the LL
  size_t Size() {return size.load(std::memory_order_acquire); }
  #endif

  /// @brief Inserts a new node into the list
  /// @param key Key of the new node
  /// @return true if insertion was succesful. False if the node already exists
  bool insert(KeyType key) 
  {
    Node<KeyType> *new_node = new Node<KeyType>(key);
    new_node->level = rand_level();
    Node<KeyType>* preds[MAX_LEVEL];
    Node<KeyType>* succs[MAX_LEVEL];
    Node<KeyType>* pred;
    Node<KeyType>* succ;
    Node<KeyType>* new_next;
    Node<KeyType>* unmarked_new_next;
    
    retry:
  
      search(key, preds, succs);
    
      if (succs[0]->key == key) {
        if (is_marked_reference(succs[0]->next[0].load())) {
          mark_node_ptrs(succs[0]);
          goto retry;
        }
        else
          return false;
      }

      for (int i = 0; i < new_node->level; i++)
        new_node->next[i].store(succs[i]);
      
      if (! preds[0]->next[0].compare_exchange_weak(
        succs[0], new_node))
        goto retry;
      
      for (int i = 1; i < new_node->level; i++) {
        while (true) {
          pred = preds[i];
          succ = succs[i];
          // Update forward pointer if stale
          new_next = new_node->next[i].load();
          unmarked_new_next = get_unmarked_reference(new_next);
          // Give up if marked
          if ((new_next != succ) && ! new_node->next[i].compare_exchange_weak(
            unmarked_new_next, succ))
            break;
          
          // Check for old reference of a k-node
          if (succ->key == key)
            succ = get_unmarked_reference(succ->next[i].load());
          
          // We retry search if CAS fails
          if (pred->next[i].compare_exchange_weak(succ,new_node))
            break;
          
          search(key, preds, succs);
        }
      }

    return true;
  }  

  /// @brief Finds search_key and returns true if it's in the list. False otherwise
  /// @param search_key key to search for
  /// @return true if found. false otherwise
  bool find(KeyType search_key)
  {
    Node<KeyType> *right_nodes[MAX_LEVEL], *left_nodes[MAX_LEVEL];

    search(search_key, left_nodes, right_nodes);
    if ( (right_nodes[0] == tail) || (right_nodes[0]->key != search_key) )
      return false;
    else
      return ! is_marked_reference(right_nodes[0]->next[0].load());
  }

  void mark_node_ptrs(Node<KeyType>* x)
  {
    Node<KeyType>* x_next;
    for (int i = x->level-1; i > 0; i--) {
      do {
        x_next = x->next[i].load();
        if (is_marked_reference(x_next))
          break;
      } while (! x->next[i].compare_exchange_weak(
        x_next, get_marked_reference(x_next)));
    }
  }

  /// @brief Removes search_key from the list if it exists
  /// @param search_key key to search for
  /// @return true if successfully removed. false otherwise
  bool remove(KeyType search_key) // Named remove to not conflict with cpp delete()
  {
    Node<KeyType>* succs[MAX_LEVEL];
    Node<KeyType>* preds[MAX_LEVEL];
    search(search_key, preds, succs);

    if (succs[0] == tail || succs[0]->key != search_key)
      return false;
    
    Node<KeyType>* bottomNode = succs[0];
    Node<KeyType>* bottomNext;
    do {
      bottomNext = bottomNode->next[0].load();
      if (is_marked_reference(bottomNext))
        return false;
    } while(!bottomNode->next[0].compare_exchange_weak(
      bottomNext, get_marked_reference(bottomNext)));
    
    mark_node_ptrs(succs[0]);
    search(search_key, preds, succs);
    return true;
  }
    

};
#endif