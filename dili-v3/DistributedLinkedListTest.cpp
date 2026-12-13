#include <iostream>
#include <stdint.h>
#include <assert.h>
#include <cmath>
#include <bitset>
#include <climits>
#include "DistributedLinkedList.hpp"

#include "Utility.hpp"
// Given arbitrary value = 0x7fffffffdc04
// And an Address of 0x0123456789ABCDEF

// I want 0x7123456789ABCDEF

void SetUp(int amountOfServer)
{
  if (amountOfServer <= 0)
  {
    std::cout << "Amount of servers must be at least 1";
    exit(1);
  }

  int serverId = rand()%amountOfServer; // Assign myself a random ServerID

  Setup<int>(amountOfServer, serverId);

  /*
  // Head used to determine the address space
  Item<int>* head = new Item<int>(0);
  uintptr_t ogAddr = reinterpret_cast<uintptr_t>(head);

  RESERVEDBITS = reservedBits;
  // Set Utility.Mask
  uintptr_t mask = ((1ULL << 63 - reservedBits) - 1);
  MASK = ((1ULL << 63 - reservedBits) - 1);
  // Set AddressSpace
  uintptr_t addr = (ogAddr >> (63 - reservedBits)) << (63 - reservedBits);
  ADDRESS_SPACE = (ogAddr >> 63 - reservedBits) << 63 - reservedBits; // Keeps only $(reservedBits)
  delete head;
  */
}

class DistributedLinkedListTest : public DistributedLinkedList<int>
{
private:

public:

  void ProperTest()
  {
    assert(Size() == 0);
  }

  void TestInsert()
  {
    // Insert after head
    auto head = Head();
    auto tail = Next(head);
    // Insert after tail should not work
    assert(nullptr == InsertAfter(tail, 9));
    // Linked list: head -> tail

    auto item10 = InsertAfter(head, 10);
    // Linked list: head -> 10+ -> tail
    assert(getProperItemAddress(head)->next.load() == item10);
    assert(getProperItemAddress(item10)->next.load() == tail);
    assert(Size() == 1);


    auto item1_1 = InsertAfter(item10, 1);
    // Linked list: head -> 10 -> 1+ -> tail
    assert(Size() == 2);
    assert(getProperItemAddress(item10)->next.load() == item1_1);
    assert(getProperItemAddress(item1_1)->next.load() == tail);
    // Insert duplicate item in middle

    auto item1_2 = InsertAfter(item10, 1); 
    // Linked list: head -> 10 -> 1+ -> 1 -> tail
    assert(getProperItemAddress(item10)->next.load() == item1_2);
    assert(getProperItemAddress(item1_1)->next.load() == tail);
    assert(getProperItemAddress(item1_2)->next.load() == item1_1);
    assert(getProperItemAddress(head)->next.load() == item10);
    assert(Size() == 3);

    // Insert after head while there is a list already
    auto item3 = InsertAfter(head, 3);
    // Linked list: head -> 3+ -> 10 -> 1 -> 1 -> tail
    assert(getProperItemAddress(head)->next.load() == item3);
    assert(getProperItemAddress(item3)->next.load() == item10);
    assert(getProperItemAddress(item10)->next.load() == item1_2);
    assert(Size() == 4);

    auto itemNeg27 = InsertAfter(item1_2, -27); // Negative number
    // Linked list: head -> 3 -> 10 -> 1 -> -27 -> 1 -> tail
    auto itemINTMIN = InsertAfter(item1_1, INT_MIN); // Really big negative number
    // Linked list: head -> 3 -> 150 -> 1 -> -27 -> 1 -> INT_MIN -> tail
    auto itemINTMAX = InsertAfter(item3, INT_MAX); // Really Big number
    // Linked list: head -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1 -> INT_MIN -> tail
    assert(Size() == 7);

    std::cout << "Completed TestInsertAfter()" << std::endl;
    
  }

  void TestLookup()
  {
    // Linked list: head -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1 -> INT_MIN -> tail
    
    // Search for a non-existing Node;
    auto resultSet = Lookup(-1);
    assert(resultSet.size() == 0);
    assert(0 == Lookup(0).size()); // Should still be nothing

    InsertAfter(Head(), 0);
    // Linked list: head -> 0 -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1 -> INT_MIN -> tail
    assert(Size() == 8);
    // Test the inserted node was indeed after head and points to the one that was previously at head
    resultSet = Lookup(0);
    assert(resultSet.size() == 1);
    assert(getProperItemAddress(*resultSet.begin())->next.load() == *(Lookup(3).begin()));

    // We properly test Delete next
    assert(Delete(getProperItemAddress(*(resultSet.begin()))) == true); // Delete only logically removes node but we traverse it still
    // Linked list: head -> 0* -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1 -> INT_MIN -> tail

    assert(Size() == 7);
    assert(getProperItemAddress(Head())->next.load() == *(resultSet.begin()));  // We do not delink nodes

    assert(Lookup(1).size() == 2);  // 

    std::cout << "Completed TestLookup" << std::endl;
  }

  void TestDelete()
  {
    // Test deleting invalid item
    // Item<int>* tempItem = new Item<int>(0);
    // assert(false == Delete(tempItem));
    // assert(Size() == 7);
    // delete(tempItem);

    // Starting Linked list: head -> 0* -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1 -> INT_MIN -> tail

    // Delete something after head (The item was previously deleted...)
    assert(false == Delete(getProperItemAddress(Head())->next.load()));
    assert(Size() == 7);

    // Linked list: head -> 0* -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1 -> INT_MIN -> tail
    assert(Next(Head()) == *(Lookup(3).begin())); // We properly test Next next


    auto resultSet = Lookup(1); // Should return 2
    assert(resultSet.size() == 2);
    Item<int> *item1_1 = *(--resultSet.end());  // The first 1
    Item<int> *item1_2 = *(resultSet.begin());  // The second 1 is at the front cause the result appends them in descending order
    Item<int> *item10 = *(Lookup(10).begin());

    
    assert(Delete(item1_2) == true);  // Delete the second 1
    // Linked list: head -> 0* -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1* -> INT_MIN -> tail
    
    assert(Size() == 6);
    assert(Next(item10) == item1_1);
    assert(Lookup(1).size() == 1);  // We indeed only found 1 one.

    assert(Delete(Head()) == false); // Cannot delete head
    auto itemINTMIN = *(Lookup(INT_MIN).begin());  // It points to tail. Testing deleting tail
    assert(Delete(Next(itemINTMIN)) == false);  // Cannot

    std::cout << "Completed TestDelete()" << std::endl;
  }

  void TestNext()
  {
    // Starting Linked list: head -> 0* -> 3 -> INT_MAX -> 10 -> 1 -> -27 -> 1* -> INT_MIN -> tail
    auto item3 = Next(Head());
    auto itemINTMAX = Next(item3);
    assert(getProperItemAddress(item3)->next.load() == itemINTMAX);
    assert(getProperItemAddress(item3)->next.load() == itemINTMAX);
    assert(Next(itemINTMAX) == getProperItemAddress(itemINTMAX)->next.load());
    
    assert(Delete(Next((Head()))) == true);
    // Linked list: head -> 0* -> 3* -> INT_MAX -> 10 -> 1 -> -27 -> 1* -> INT_MIN -> tail
    assert(Next(Head()) == itemINTMAX);


    std::cout << "Completed TestNext()" << std::endl;
  }

  void RunTests(int serverID = 0)
  {
    if (serverID > 0)
      SetUp(serverID);

    TestInsert();
    TestLookup();
    TestDelete();
    TestNext();
  }
};


int main(int argc, char* argv[]) 
{
  SetUp(rand()%17);
  DistributedLinkedListTest DLL;
  DLL.RunTests();
  
}
