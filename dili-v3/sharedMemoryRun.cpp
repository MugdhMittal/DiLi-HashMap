#include <iostream>
#include <thread>
#include <string>
#include <vector>
#include <fstream>

#include "DistributedLinkedList.hpp"

const std::string FILEPATH = "tests/files/";
size_t MAX_INDEX;
std::vector<Item<int>*> testItems;

void threadFunction(int id, DistributedLinkedList<int>* DLL)
{

  std::string file = "testfile" + std::to_string(id) + ".txt";
  std::ifstream ifp(FILEPATH + file);
  std::ofstream ofp(FILEPATH + "output/" + file);

  if (!ifp.is_open() || !ofp.is_open()) // Did we successfully open the file
  {
    std::cerr << "Unable to open file: " << file << std::endl;
    exit(3);
  }

  // Read the file
  std::string line;

  // Helper Lambda functions
  auto incrementCurrPos = [&line](size_t &currPos) {
    currPos = line.find(' ', currPos + 1);
  };

  auto getSubstring = [&line](const size_t currPos) {
      size_t nextSpace = line.find(' ', currPos + 1); 
      if (nextSpace == std::string::npos) {
          nextSpace = line.size(); // Set end of line if no more spaces are found
      }
      return line.substr(currPos + 1, nextSpace - currPos - 1);
  };

  while (std::getline(ifp, line))
  {
    ofp << "Thread " << id << " read: " << line << '\n';

    size_t curr_pos = line.find(' ');
    std::string instruction = line.substr(0, curr_pos);
    // The first argument
    std::string ptr = getSubstring(curr_pos);
    incrementCurrPos(curr_pos);

    if (instruction == "add")
    {
      int key = std::stoi(getSubstring(curr_pos));
      incrementCurrPos(curr_pos);

      // Get the "->"
      std::string storeValue = getSubstring(curr_pos);
      incrementCurrPos(curr_pos);


      Item<int>* item, *prev;
      prev = (ptr == "head") ? DLL->Head() : testItems[std::stoi(ptr)];

      if (prev == nullptr)
      {
        ofp << "No item at the provided index: \'" << prev << '\'';
      }
      else
      {
        item = DLL->InsertAfter(prev, key);
        ofp << "Inserted item: " << item << " with key \'" << getProperItemAddress(item)->key << "\' After " 
            << ((prev == DLL->Head()) ? "Head: " : "") << prev << '.';
      }
      
      // Are we saving it into our list for later manipulation?
      int storedIndex;
      if (storeValue != "")
      {
        storedIndex = std::stoi(getSubstring(curr_pos));
        testItems[storedIndex] = item;  // Save the item
        ofp << " Stored item at index " << storedIndex;
      }

      ofp << '\n';

    }
    else if (instruction == "remove")
    {
      int loc = std::stoi(ptr);
      if (testItems[loc] != nullptr)
      {
        ofp << "Deleting item: " << testItems[loc] << " with key \'"<< getProperItemAddress(testItems[loc])->key 
            << "\'. Success: " << std::boolalpha << DLL->Delete(testItems[loc]); 
      }
      else
      {
        ofp << "No item at the provided index \'" << loc << '\'';
      }

      ofp << '\n';
    }
    else if (instruction == "next")
    {
      // Get the "->"
      std::string storeValue = getSubstring(curr_pos);
      incrementCurrPos(curr_pos);


      Item<int>* item, *prev;
      prev = (ptr == "head") ? DLL->Head() : testItems[std::stoi(ptr)];

      if (prev == nullptr)
      {
        ofp << "No item at the provided index \'" << ptr << '\'';
      }
      else
      {
        item = DLL->Next(prev);
        ofp << "Next of " << ((prev == DLL->Head()) ? "Head( " : "") << prev
            <<") is " << item << " with key \'" << getProperItemAddress(item)->key << '\'';

          if (storeValue != "")
          {
            int storedIndex = std::stoi(getSubstring(curr_pos));  // Get the next argument
            incrementCurrPos(curr_pos);
            testItems[storedIndex] = item;  // Store the item
            ofp << ". Stored at index \'" << storedIndex << '\'';
          }
      }

      ofp << '\n';

    }
    else if (instruction == "lookup")
    {

    }

  }

  ofp.close();
  ifp.close();
}


void SetUp(int amountOfServer)
{
  if (amountOfServer <= 0)
  {
    std::cout << "Amount of servers must be at least 1";
    exit(1);
  }

  Setup<int>(amountOfServer, 7);
  return;

  /*
  if (reservedBits > 16)
  {
    std::cout << "Cannot reserve more than 16 bits. log_2(amountOfServers) must be less than 16";
    exit(1);
  }

  // Assign ServerID
  SERVERID = 7;

  // Head used to determine the address space
  Item<int>* head = new Item<int>(0);
  uintptr_t ogAddr = reinterpret_cast<uintptr_t>(head);

  RESERVEDBITS = reservedBits;
  // Set Utility.Mask
  uintptr_t mask = ((1ULL << (64 - reservedBits)) - 1);
  MASK = ((1ULL << 64 - reservedBits) - 1);
  // Set AddressSpace
  uintptr_t addr = (ogAddr >> (64 - reservedBits)) << (64 - reservedBits);
  ADDRESS_SPACE = (ogAddr >> (64 - reservedBits)) << (64 - reservedBits); // Keeps only $(reservedBits)
  delete head;
  */
}


int main(int argc, char* argv[])
{
  // Get the max number of concurrent threads supported by the hardware

  // max number of threads
  int maxThreads = std::thread::hardware_concurrency();
  if (argc != 3) // Check arguments are appropriate
  {
    std::cout << "Usage: <number_of_threads_to_spawn> <max number of indices>" << std::endl;
    std::cout << maxThreads << " concurrent threads are supported by your hardware." << std::endl;
    return 1;
  }

  int numThreads = std::stoi(argv[1]);
  // Error check to make sure the user is not trying to spawn more threads than the hardware supports
  if (numThreads < 1 || numThreads > maxThreads) 
  {
    std::cerr << "You are trying to spawn more threads than your hardware supports. Max threads: " << maxThreads << std::endl;
    return 2;
  }

  // Start program
  SetUp(16); // Potential issue with more than 1? Because it's 1 machine?...
  MAX_INDEX = std::stoull(argv[2]);
  testItems = std::vector<Item<int>*>(MAX_INDEX, nullptr);

  DistributedLinkedList<int> DLL; // The global Distributed LL;

  std::vector<std::thread> threads(numThreads);

  for (size_t i = 0; i < numThreads; ++i)
  {
    threads[i] = std::thread(threadFunction, i, &DLL);
  }



  for (size_t i = 0; i < numThreads; ++i)
  {
    std::cout << "Joining thread " << i << '\n';
    threads[i].join();
  }
  
  std::cout << "Shutting down main thread" << std::endl;


  return 0;
}
