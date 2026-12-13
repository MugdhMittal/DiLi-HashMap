#ifndef DLL_UTILITY_HPP
#define DLL_UTILITY_HPP

#include <fstream>
#include <cassert>
#include <limits>
#include "ItemsSorted.hpp"

// Mask to clear the last bit
#define LAST_BIT_MASK uint64_t(0xFFFFFFFFFFFFFFFE)
/// @brief Logical delete bit (Harris), bit 0 of a ref
#define MARK_BIT uint64_t(0x1)
/// @brief FIX-R6: value of Item::newLocation while MoveNext (or an insert) has claimed the item for copying but the real location is not stored yet. Never a valid Ref
const uint64_t MOVE_CLAIM = 0x2;
/// @brief D8: log2 of the number of buckets B per sublist (parameter bucket_bits)
inline int BUCKET_BITS = 8; // default B = 256 (final round); servers and drivers set it from parameters
/// @brief D8: items per bucket L (parameter bucket_load). The split threshold is L * B
inline int BUCKET_LOAD = 3;
/// @brief D8: the order rank of an item with the same so-key: SH < DUMMY < REG
const int RANK_DUMMY = 1;
const int RANK_REG = 2;
inline int rankOf(Kind k) { return k == Kind::DUMMY ? RANK_DUMMY : (k == Kind::REG ? RANK_REG : 0); }
/// @brief Counter value after Move's quiescence CAS (spec 1.2.4). v1 used INT_MIN on int counters
const int64_t NEG_INF = std::numeric_limits<int64_t>::min();

/// @brief Reverses the 64 bits of x
inline uint64_t bitreverse64(uint64_t x)
{
  x = ((x >> 1) & 0x5555555555555555ULL) | ((x & 0x5555555555555555ULL) << 1);
  x = ((x >> 2) & 0x3333333333333333ULL) | ((x & 0x3333333333333333ULL) << 2);
  x = ((x >> 4) & 0x0F0F0F0F0F0F0F0FULL) | ((x & 0x0F0F0F0F0F0F0F0FULL) << 4);
  return __builtin_bswap64(x);
}

/// @brief D4: the so-key (split-ordered key) of a client key, a bijection on 64 bits.
/// @brief Applied as soon as a client request arrives (services/ClientService.hpp)
inline uint64_t so(int64_t key) { return bitreverse64((uint64_t)key); }
/// @brief D4: the client key of a so-key
inline int64_t unso(uint64_t soKey) { return (int64_t)bitreverse64(soKey); }
/// @brief Reserved Key for Subhead Items const_cast is used during setup
static int64_t SH_KEY;
/// @brief Reserved Key for Subtail Items const_cast is used during setup
static int64_t ST_KEY;
/// @brief Reserved Key for Head Items const_cast is used during setup
static int64_t HEAD_KEY;
/// @brief Reserved Key for Tail Items const_cast is used during setup
static int64_t TAIL_KEY;
/// @brief Reserved Key for Dummy Items const_cast is used during setup
static int64_t DUMMY_KEY;


// Set MASK first. Then use MASK to set ADDRESS_SPACE. Handled by the server
static int RESERVEDBITS; // The amount of bits reserved for address space = log_2(amountOfServers + 1);
static uint64_t MASK;  // = ((1ULL << 64 - RESERVEDBITS) - 1)
static uint64_t ADDRESS_SPACE; // SomeAddr >> (64 - RESERVEDBITS) << (64 - RESERVEDBITS)
static uint64_t SERVERID;
static int AMOUNTOFSERVERS;
static uint64_t SERVERMASK;  // SERVERID << (64 - RESERVEDBITS)
static uint64_t SERVEROFFSET;

/// @brief Copy this function to be used in Server.cpp... probably
/// @brief Sets up the server by setting the reserved bits, and necessary things needed to reconstruct an Item*
/// @param amountOfServers amount of servers. Used to calculate the amount of bits needed to be reserved
/// @param serverID the serverID of the server that called this function
template<class Key>
void Setup(int amountOfServers, int serverID)
{
  // int reservedBits = ceil(log2(amountOfServer + 1));
  // Stack overflow
  if (serverID > amountOfServers) {
    std::cout << "ServerID cannot be greater than amount of servers\n";
    exit(1);
  }

  AMOUNTOFSERVERS = amountOfServers;
  RESERVEDBITS = sizeof(unsigned long long) * 8 - __builtin_clzll(amountOfServers);
  if (RESERVEDBITS > 16)
  {
    std::cout << "Cannot reserve more than 16 bits\n";
    exit(1);
  }

  SERVEROFFSET = 64-RESERVEDBITS;
  MASK = (1ULL << SERVEROFFSET) - 1;
  SERVERID = serverID;
  SERVERMASK = SERVERID << SERVEROFFSET; // Clear bits below the top RESERVEDBITS

  int reservedBitsForClients = 16;
  uint64_t clientOffset = 64 - reservedBitsForClients;
  // CREATE CONSTANT NODE KEYS 
  // Read constants file and then assign SH_KEY and the rest
  std::ifstream constantsFile("constants.txt");
  if (!constantsFile.is_open())
  {
    std::cout << "Could not open constants.txt\n";
    exit(1);
  }
  constantsFile >> SH_KEY >> ST_KEY >> HEAD_KEY >> TAIL_KEY >> DUMMY_KEY;
  constantsFile.close();

  // Create address Sppace
  Item<Key>* tempAddr = new Item<Key>(Key());
  ADDRESS_SPACE = (reinterpret_cast<uint64_t>(tempAddr) >> SERVEROFFSET) << SERVEROFFSET;
  delete tempAddr;
}


/////////////////////////////////////////////////////////
//                                                     //
//                uint64_t utilities                   //
//                                                     //
/////////////////////////////////////////////////////////

inline int getServerId(uint64_t node)
{
  return node >> SERVEROFFSET;
}

inline bool isMarkedRef(const uint64_t node)
{
  return ((node & 0x1) != 0);
}

inline uint64_t getMarkedRef(uint64_t node)
{
  return (node | std::uint64_t(1));
}

inline uint64_t getUnmarkedRef(uint64_t node)
{
  return (node & LAST_BIT_MASK);
}

inline uint64_t getItemRef(uint64_t node, bool markRef = false)
{
  uint64_t refAddress = ((node & MASK) | SERVERMASK);
  return (markRef) ? refAddress | std::uint64_t(1) : refAddress;
}

inline uint64_t getProperItemAddress(uint64_t node)
{
  // Never dereference a remote ref (spec 1.1)
  assert(getServerId(node) == (int)SERVERID);
  node = (node & MASK) | ADDRESS_SPACE;
  return (node & ~MARK_BIT);
}

/////////////////////////////////////////////////////////
//                                                     //
//                  Item utilities                     //
//                                                     //
/////////////////////////////////////////////////////////

/// @brief Gets whether this Node is logically deleted
/// @param node node to check
/// @return true if marked (logically deleted). false otherwise
template<class Key>
inline bool isMarkedRef(const Item<Key>* node)
{
  // Reinterpret the pointer as an integer (uintptr_t) and check the lowest bit
  return ( (reinterpret_cast<uint64_t>(node) & 0x1) != 0 );
}

/// @brief Gets a new Node who's address would be the marked reference of this node
/// @param node Node to mark
/// @return node but with the last bit set
template<class Key>
inline Item<Key>* getMarkedRef(Item<Key>* node)
{
  return reinterpret_cast<Item<Key>*>(reinterpret_cast<uint64_t>(node) | std::uint64_t(1));
}

/// @brief Gets the address of node with the last bit cleared
/// @param node ItemRef to unmark
/// @return node with the last bit cleared.
template<class Key>
inline Item<Key>* getUnmarkedRef(Item<Key>* node)
{
  return reinterpret_cast<Item<Key>*>(reinterpret_cast<uint64_t>(node) & LAST_BIT_MASK);
}

template<class Key>
Item<Key>* getItemRef(Item<Key>* node, bool markRef = false)
{
  // Easier to read to have refAddress. Compiler will probably inline it in the return anyways
  uint64_t refAddress = (reinterpret_cast<uint64_t>(node) & MASK) | SERVERMASK; // Clears the top RESERVEDBITS and then sets them to this ServerID

  return reinterpret_cast<Item<Key>*>( (markRef) ?  refAddress | std::uint64_t(1) : refAddress);
}

template<class Key>
Item<Key>* getProperItemAddress(Item<Key>* node)
{
  uint64_t refAddress = reinterpret_cast<uint64_t>(node);
  // Never dereference a remote ref (spec 1.1)
  assert(getServerId(refAddress) == (int)SERVERID);
  uint64_t properAddress = (refAddress & MASK) | ADDRESS_SPACE;

  // Clear the mark bit and then return it as an Item*
  return reinterpret_cast<Item<Key>*>(properAddress & ~MARK_BIT);
}


template<class Key>
inline int getServerId(Item<Key>* node)
{
  // assert(node != nullptr); // Disabled for easier testing.
  return getServerId((uint64_t)node);
}

/// @brief Every read of a next field goes through loadNext (spec 1.2.6). FIX-R1: a plain load, there is no descriptor to help
template<class Key>
inline Item<Key>* loadNext(Item<Key>* node)
{
  return node->next.load();
}

#endif
