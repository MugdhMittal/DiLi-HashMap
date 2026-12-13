#ifndef SHARD_HASH_HPP
#define SHARD_HASH_HPP
#include <cstddef>
#include <cstdint>
inline uint64_t shardHash64(int64_t key) {
  uint64_t x = static_cast<uint64_t>(static_cast<int64_t>(static_cast<int32_t>(key)));
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}
inline size_t shardForKey(int64_t key, size_t numShards) {
  return static_cast<size_t>(shardHash64(key) % numShards);
}
#endif
