#ifndef CLIENT_DATA_HPP
#define CLIENT_DATAF_HPP
#include <atomic>
#include <iostream>
#include <map>
#include <vector>
#include <ctime>
#include <random>
#include <chrono>

using std::vector;
using std::pair;


const int64_t UNKNOWN_KEY = -10000;
typedef std::chrono::_V2::system_clock::time_point TimeType;
typedef pair<uint64_t, TimeType> ValidRef;

struct ClientData
{
public:
    // each key has a vector of nodes and their corresponding expiry times
    std::map<int64_t, vector<ValidRef>> validReferences;

    // unused
    int64_t getExistingKey() {
        size_t keyCount = validReferences.size();
        if (keyCount == 0)
            return -1;
        auto iterator = validReferences.begin();
        std::advance(iterator, rand()%keyCount);
        int64_t existingKey = iterator->first; //key
    }

    // used by remove() and next()
    uint64_t getValidRef(int64_t &returnedKey)
    {
        TimeType currTime = std::chrono::high_resolution_clock::now();
        while(true) {
            size_t keyCount = validReferences.size();
            if (keyCount == 0) {
                returnedKey = -1;
                return 0;
            }
            auto iterator = validReferences.begin();
            std::advance(iterator, rand()%keyCount);
            int64_t existingKey = iterator->first; //key

            for(auto keyRef = validReferences[existingKey].begin();
                keyRef != validReferences[existingKey].end(); keyRef++) {
                if (keyRef->second < currTime) {
                    validReferences[existingKey].erase(keyRef);
                    if(validReferences[existingKey].size() == 0) {
                        validReferences.erase(existingKey);
                        break;
                    }
                    continue;
                }
                else {
                    returnedKey = existingKey;
                    return keyRef->first;
                }
            }        
        }
    }

    // used by pre population and remove
    uint64_t getValidRefByKey(int64_t key)
    {
        TimeType currTime = std::chrono::high_resolution_clock::now();
        if (validReferences.count(key))
        {
            for(auto keyRef = validReferences[key].begin();
                keyRef != validReferences[key].end(); keyRef++) {
                if (keyRef->second < currTime) {
                    validReferences[key].erase(keyRef);
                    if(validReferences[key].size() == 0) {
                        validReferences.erase(key);
                        return 0;
                    }
                }
                else {
                    return keyRef->first;
                }
            }      
        }
        return 0;
    }

    uint64_t getValidRefNotHead(int64_t &returnedKey, int64_t headKey)
    {
        TimeType currTime = std::chrono::high_resolution_clock::now();
        while(true) {
            size_t keyCount = validReferences.size();
            if (keyCount == 0) {
                returnedKey = -1;
                return 0;
            }
            auto iterator = validReferences.begin();
            std::advance(iterator, rand()%keyCount);
            int64_t existingKey = iterator->first; //key
            if(existingKey == headKey && keyCount == 1) {
                returnedKey = -1;
                return 0;
            }
            else if(existingKey == headKey)
                continue;
            for(auto keyRef = validReferences[existingKey].begin();
                keyRef != validReferences[existingKey].end(); keyRef++) {
                if (keyRef->second < currTime) {
                    validReferences[existingKey].erase(keyRef);
                    if(validReferences[existingKey].size() == 0) {
                        validReferences.erase(existingKey);
                        break;
                    }
                    continue;
                }
                else {
                    returnedKey = existingKey;
                    return keyRef->first;
                }
            }        
        }
    }

    void saveRef(uint64_t ref, TimeType expiry, int64_t key = UNKNOWN_KEY)
    {
        if (!validReferences.count(key)) {
            validReferences.insert(pair<int64_t, vector<ValidRef>>(key, vector<ValidRef>()));
        }
        validReferences[key].emplace_back(ref, expiry);
    }

    void removeRef(int64_t key, int64_t ref) 
    {
        if(validReferences.count(key)) {
            for(auto keyRef = validReferences[key].begin();
                keyRef != validReferences[key].end(); keyRef++) {
                if (keyRef->first == ref) {
                    validReferences[key].erase(keyRef);
                    if(validReferences[key].size() == 0) {
                        validReferences.erase(key);
                    }
                    break;
                }
            }        
        }  
    }
};

#endif
