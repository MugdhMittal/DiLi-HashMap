#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <vector>
#include <queue>

#include "absl/log/check.h"
#include "dll_am.grpc.pb.h"

#include "server.hpp"
#include "services/ClientService.hpp"
#include "services/ServerForClients.hpp"
#include "services/ServerForServers.hpp"
#include "services/ServerAsClient.hpp"
#include "Config.hpp"
#include "../harness/h2/Counters.hpp"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerCompletionQueue;
using google::protobuf::RepeatedField;

using dll_am::DLL_AM;

using std::string;
using std::thread;
using std::vector;
using std::to_string;
// ItemRef refers to a pointer to an address of the form
// <serverID+phyAddr+MarkBit> as a 64bit address. ServerID is padded to 
// the amount of bits required to represent the amount of servers
using ItemRef = Item<int64_t>*;

const int64_t PAYLOAD_KEY = -10001;

typedef std::pair<uint64_t, uint64_t> PQSizeType; 

void DistributedServer::launchServerForClients(int serverId, string hostname,
  string cPort, int threads) {
  ServerForClients server;
  cout << "DistributedServer " << serverId << " is listening on port: " << cPort << endl;
  server.Run(hostname, cPort, threads, this);
}

void DistributedServer::launchServerForServers(int serverId, string hostname,
  string sPort, int threads) {
  ServerForServers server;
  cout << "DistributedServer " << serverId << " is listening on port: " << sPort << endl;
  server.Run(hostname, sPort, threads, this);
}

void DistributedServer::handleDelinkingAndLoadBalancing(int me) {
  ifstream configFile("../../server_config");
  std::this_thread::sleep_for(std::chrono::seconds(5));

  int s, currId;
  string hostname, cPort, sPort;
  configFile >> s;

  // vector<DLL_AM_SERVERClient> serverAsClients_;

  for(int i=0; i < s; i++) {
      configFile >> currId;
      configFile >> hostname;
      configFile >> cPort;
      configFile >> sPort;

      string target_address(hostname + ":" + sPort); 
      cout << "Target address is : " <<  target_address << endl;   
      serverAsClients_.push_back(DLL_AM_SERVERClient(
      target_address));
      
  }
  configFile.close();

  auto registryObj = distributedList_->GetRegistry();
  RegistryValues<int64_t>* registrySS[MAX_SUBLISTS] = {nullptr}; 

  if (SERVERID == 0)
  {
    auto firstSL = registryObj->getByKey(10);
    for (int i = 1; i < s; i++) {
      serverAsClients->at(i).registerSublist(std::numeric_limits<int64_t>::min(), (uint64_t)firstSL->subhead.load());
    }

  }

  Parameters params = getParameters();
  #ifdef DLL_DEBUG
    std::cerr << "\33[31mI have disabled server - server communications for the time being\33[0m" << std::endl;
    uint64_t loopIteration = 0;
  #endif

  std::ofstream results;
  // results file
  std::ostringstream oss;
  oss << "results/server/results_" << std::chrono::system_clock::now().time_since_epoch().count()
      << "server_"<<SERVERID<<".txt";
  
  results.open(oss.str());
  
  results << "Operation " << "StartEpoch(ns) " << "EndEpoch(ns) " << "Duration(ms) " << "ReplicationCount/Redos " << "SublistSize" << endl;

  #ifdef DLL_DEBUG
    cout << "Registry size is : " << registryObj->getSize() << endl;
  #endif
  // std::this_thread::sleep_for(std::chrono::milliseconds(10000));

  // Sleep for load purposes
  // std::this_thread::sleep_for(std::chrono::seconds(10));

  // Delinking and Load Balancing
  // Min Heap
  std::priority_queue<PQSizeType, vector<PQSizeType>, std::greater<PQSizeType>> pqServer;
  // Max Heap
  std::priority_queue<PQSizeType, vector<PQSizeType>, std::greater<PQSizeType>> pqSublists;

  uint64_t slSize = 0, localSize = 0, otherServerSize = 0, totalSize = 0;
  Item<int64_t>* prev, *curr, *properPrev, *properCurr;
  
  TimeType lastLBTime = std::chrono::high_resolution_clock::now();
  std::chrono::steady_clock::time_point moveBackoffUntil{};
  TimeType LBStartTime, LBFinishTime;

  int regSize = 0;
  TimeType execStartTime = std::chrono::high_resolution_clock::now();

  while (true)
  {
    regSize = registryObj->getSS(registrySS); 
    #ifdef DLL_DEBUG
      int delinkCount = 0;
      loopIteration++;
      cout << "\nIteration "<< loopIteration <<  " of Splitting and moving... \n" << endl;
      cout << "Registry size is : " << regSize << endl;

    #endif

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    const auto bgPassT0 = std::chrono::steady_clock::now();
    struct BgActiveGuard {
      std::chrono::steady_clock::time_point t0;
      ~BgActiveGuard() {
        if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
          auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - t0).count();
          if (ns > 0) g_h2Counters.bgActiveNs.fetch_add((uint64_t)ns, std::memory_order_relaxed);
        }
      }
    } bgActiveGuard{bgPassT0};
    localSize = 0;

    #ifdef DLL_DEBUG

    cout << "\nPhase 1: Delinking \n" << endl;
    #endif
    /*
      PHASE 1 : De-linking
    */
    long passWalks = 0; // bench: BG-PASS line (Phase 1 walks every local entry)
    uint64_t localSublists = 0;
    for (int i = 0; registrySS[i] != nullptr; i++)
    {
      auto reg = registrySS[i];
      slSize = 0;
      if (getServerId(reg->subhead.load()) != SERVERID)
      {
        #ifdef DLL_DEBUG
          // std::cout << "\33[35mAccessing a unowned sublist. Skipping...\33[0m"
          //   << std::endl;
        #endif
        continue;
      }

      localSublists++;

      prev = reg->subhead.load();
      properPrev = getProperItemAddress(prev);
      curr = loadNext(properPrev);
      properCurr = getProperItemAddress(curr);

      while (properCurr->key != ST_KEY)
      {
        // If current node is deleted
        if (!isMarkedRef(loadNext(properCurr)))
          slSize++;
        prev = curr;
        curr = loadNext(properCurr);
        properPrev = getProperItemAddress(prev);
        properCurr = getProperItemAddress(curr);
      }
      // slSize--;

      reg->itemCount = slSize;
      localSize += slSize;
      passWalks++;
    }
    
    registryObj->storeListSize(localSize);
    if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
      g_h2Counters.keys.store(localSize, std::memory_order_relaxed);
      g_h2Counters.sublists.store(localSublists, std::memory_order_relaxed);
    }
    #ifdef DLL_DEBUG
    cout << "\nPhase 2: Splitting \n" << endl;
    #endif
    long passSplits = 0; // bench: settle (BG-PASS line)
    /*
      PHASE 2 : Splitting
    */

    TimeType splitStartTime, splitEndTime;
    uint64_t splitSize = 0, splitReDo = 0;
    for (int i = 0; registrySS[i] != nullptr; i++)
    {
      auto reg = registrySS[i];
      if (getServerId(reg->subhead.load()) != SERVERID)
        continue;
      while (reg->itemCount > params.sublist_split_threshold) {
        // The (itemCount/2)-th UNMARKED regular item.
        // v1's loop does j++ twice per live item and lands near 1/4 (fix, spec Section 9).
        uint64_t splitIndex = reg->itemCount / 2;
        uint64_t liveCount = 0;
        ItemRef splitNode = reg->subhead.load();
        ItemRef properSplitNode = getProperItemAddress(splitNode);
        while (liveCount < splitIndex) {
          splitNode = getUnmarkedRef(loadNext(properSplitNode));
          properSplitNode = getProperItemAddress(splitNode);
          if (properSplitNode->key == ST_KEY)
            break;
          if (!isMarkedRef(loadNext(properSplitNode)))
            liveCount++;
        }
        if (properSplitNode->key == ST_KEY || liveCount < splitIndex) // the sublist shrank meanwhile
          break;
        splitStartTime = std::chrono::high_resolution_clock::now();
        RegistryValues<int64_t>* newRegistryValue = distributedList_->Split(reg, splitNode);
        if (newRegistryValue == nullptr) // splitNode was deleted: pick again
          continue;
        splitEndTime = std::chrono::high_resolution_clock::now();
        passSplits++; // bench: settle (BG-PASS line)
        if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
          g_h2Counters.splitsCompleted.fetch_add(1, std::memory_order_relaxed);
          g_h2Counters.sublists.fetch_add(1, std::memory_order_relaxed);
        }
        splitSize = reg->itemCount;
        splitReDo = distributedList_->splitCheckCount - 1;
        newRegistryValue->itemCount = splitSize - splitSize / 2;
        reg->itemCount = splitSize / 2;

        results << "Split " << splitStartTime.time_since_epoch().count() << " " << splitEndTime.time_since_epoch().count()
          << " " << (std::chrono::duration<double, std::milli>(splitEndTime - splitStartTime)).count()
          << " " << splitReDo << " " << splitSize << endl;
      }
    }

    /*
      PHASE 2b : Merging. Skipped when sublist_merge_threshold == 0, the default
    */
    if (params.sublist_merge_threshold != 0) {
      TimeType mergeStartTime, mergeEndTime;
      bool merged = false;
      RegistryValues<int64_t>* mergedAway = nullptr;
      for (int i = 0; registrySS[i] != nullptr; i++)
      {
        auto reg = registrySS[i];
        // The right entry of a merge earlier in this pass is no longer in the registry
        if (reg == mergedAway)
          continue;
        if (getServerId(reg->subhead.load()) != SERVERID)
          continue;
        RegistryValues<int64_t>* rightReg = registryObj->rightNeighbour(reg);
        if (rightReg != nullptr && getServerId(rightReg->subhead.load()) == SERVERID
          && reg->itemCount + rightReg->itemCount < (uint64_t) params.sublist_merge_threshold) {
          mergeStartTime = std::chrono::high_resolution_clock::now();
          distributedList_->Merge(reg, rightReg);
          mergeEndTime = std::chrono::high_resolution_clock::now();
          if (g_h2Counters.enabled.load(std::memory_order_relaxed))
            g_h2Counters.sublists.fetch_sub(1, std::memory_order_relaxed);
          reg->itemCount += rightReg->itemCount;
          mergedAway = rightReg;
          merged = true;

          results << "Merge " << mergeStartTime.time_since_epoch().count() << " " << mergeEndTime.time_since_epoch().count()
            << " " << (std::chrono::duration<double, std::milli>(mergeEndTime - mergeStartTime)).count()
            << " " << 0 << " " << reg->itemCount << endl;
        }
      }
      // Phase 3 must not pick a merged-away entry from the old snapshot
      if (merged)
        regSize = registryObj->getSS(registrySS);
    }

    if (getenv("DILI_PASS_LOG") != nullptr) // bench (final round): E2 settle waits for a pass with 0 Splits and 0 fillIndex calls
      cout << "BG-PASS server " << SERVERID << " splits " << passSplits << " fills " << 0 << " walks " << passWalks << endl;
    LBStartTime = std::chrono::high_resolution_clock::now();

    // Wait for some load from server 0 first
    if(std::chrono::duration<double, std::milli>(LBStartTime - execStartTime).count() < params.wait_time_for_others)
      continue;

    if (std::chrono::duration<double, std::milli>(LBStartTime - lastLBTime).count()
      < params.load_balance_periodicity_ms || !params.load_balance ||
      std::chrono::steady_clock::now() < moveBackoffUntil)
      continue;

    /*
      PHASE 3 : Moving
    */

    #ifdef DLL_DEBUG
    cout << "\nPhase 3: Moving \n" << endl;

    #endif
    cout << "\n My size is : " << localSize << endl;
    // cout << "Registry size is : " << registry->getSize() << endl;

    // Add sublists into a Max Heap

    while(pqServer.empty() == false) {
      pqServer.pop();
    }

    if (SERVERID != 0)
      continue;

    #ifdef DLL_DEBUG
    cout << "\nGetting Sizes from other servers...\n" << endl;
    #endif
    // Add server sizes into a Min Heap
    totalSize = localSize;    
    for(int i = 0; i < s; i++) {
      if (i != SERVERID) {
        otherServerSize = serverAsClients_[i].getSize();
        totalSize += otherServerSize;
        pqServer.push(std::make_pair(otherServerSize, i));
      }
    }

    if ((localSize > params.threshold_for_move
      && localSize > ((100 + params.load_diff_percent_for_move)/100.0)*(totalSize/s)
      ) == false){
      lastLBTime = std::chrono::high_resolution_clock::now();
      continue;
    }

    while(pqSublists.empty() == false) {
      pqSublists.pop();
    }

    for (int i = 0; registrySS[i] != nullptr; i++)
    {
      auto reg = registrySS[i];
      if (getServerId(reg->subhead.load()) != SERVERID)
        continue;

      if(reg->itemCount != 0 && 
        (std::chrono::duration<double, std::milli>(LBStartTime - reg->lastMove).count()) > THETA)
        pqSublists.push(std::make_pair(reg->itemCount, (uint64_t)reg));
    }

    int moveCount = 10;
    #ifdef DLL_DEBUG    
    cout << "\n Moving sublists as appropriate...\n" << endl;
    #endif
    while (localSize > params.threshold_for_move
        && localSize > ((100 + params.load_diff_percent_for_move)/100.0)*(totalSize/s)
        && !pqSublists.empty() && moveCount > 0) {
      PQSizeType serverSize = pqServer.top();
      pqServer.pop();
      
      PQSizeType sublistSize = pqSublists.top();
      RegistryValues<int64_t>* sublistToMove = (RegistryValues<int64_t>*) sublistSize.second;
      uint64_t movedSize = sublistSize.first;
      pqSublists.pop();

    
      LBStartTime = std::chrono::high_resolution_clock::now();
      int newServerId = serverSize.second;

      if (sublistToMove == nullptr) {
        cout << "Error: Node to move is not found!" << endl;
      }

      replicationCount.store(0);

      cout << "\nMoving sublists with subhead "<< uint64_t(sublistToMove->subhead.load()) << endl;

      if (g_h2Counters.enabled.load(std::memory_order_relaxed))
        g_h2Counters.movesInFlight.fetch_add(1, std::memory_order_relaxed);

      bool moved = distributedList_->Move(sublistToMove, newServerId);

      if (!moved) {
        if (g_h2Counters.enabled.load(std::memory_order_relaxed))
          g_h2Counters.movesInFlight.fetch_sub(1, std::memory_order_relaxed);
        sublistToMove->lastMove = std::chrono::high_resolution_clock::now();
        moveBackoffUntil = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        static CompletionFailureLimiter r9MoveLimiter;
        if (r9MoveLimiter.ShouldLog()) {
          LOG(ERROR) << "R9 Move aborted at MoveSH peer=" << newServerId
                     << " sublist=" << uint64_t(sublistToMove->subhead.load()) << "; backing off 5s";
        }
        break;
      }

      if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
        g_h2Counters.movesInFlight.fetch_sub(1, std::memory_order_relaxed);
        g_h2Counters.movesCompleted.fetch_add(1, std::memory_order_relaxed);
        g_h2Counters.keys.store(localSize - sublistSize.first, std::memory_order_relaxed);
        g_h2Counters.sublists.fetch_sub(1, std::memory_order_relaxed);
      }

      cout << "\nFinished Moving sublists with subhead "<< uint64_t(sublistToMove->subhead.load()) << endl;
      LBFinishTime = std::chrono::high_resolution_clock::now();
      uint64_t totalDelegations = 0;
      moveCount--;
      for(int i = 0; i < s; i++) {
        if (i != SERVERID) {
          totalDelegations += serverAsClients_[i].delegationCount;
          serverAsClients_[i].delegationCount = 0;
        }
      }
      { const auto& m = distributedList_->lastMove; // Move breakdown
        results << "MoveBreakdown " << m.items << " " << m.dummies << " " << m.copyNs / 1e6 << " " << m.quiesceNs / 1e6 << " " << m.casAttempts << " " << m.switchNs / 1e6 << " " << m.totalNs / 1e6 << endl; }
      results << "Move " << LBStartTime.time_since_epoch().count() << " " << LBFinishTime.time_since_epoch().count()
        << " " << (std::chrono::duration<double, std::milli>(LBFinishTime-LBStartTime)).count()
        << " " << replicationCount.load() << " " << movedSize + replicationCount.load() << endl;

      // Move changes the sizes in two servers

      localSize = localSize - sublistSize.first;
      serverSize.first = serverSize.first + sublistSize.first;

      pqServer.push(serverSize);
    }
    lastLBTime = std::chrono::high_resolution_clock::now();      
  }
  results.close();

}

DistributedServer::DistributedServer(int serverId, std::string hostname, std::string cPort,
  std::string sPort, int amountOfServers, int serverThreads, int clientThreads) : Id(serverId),
  hostname_(hostname), cPort_(cPort), sPort_(sPort), amountOfServers_(amountOfServers), 
  serverThreads_(serverThreads), clientThreads_(clientThreads)
  {
    std::cout << "Starting server threads\n" << endl;

    Setup<int64_t>(amountOfServers, Id);
    serverAsClients = &serverAsClients_;
    distributedList_ = new DistributedLinkedList<int64_t>();
    // Create threads for handling server to server operations
    serverForServers_ = thread([this](){launchServerForServers(Id, hostname_, sPort_, 
      serverThreads_);});
    // Create threads for internal operations
    serverOperations_ = thread([this](){handleDelinkingAndLoadBalancing(Id);});
    // Create threads to handle client requests
    serverForClients_ = thread([this](){launchServerForClients(Id, hostname_, cPort_,
      clientThreads_);});

    std::cout << "DistributedServer Initialised" << std::endl;
  }

DistributedServer::~DistributedServer()
  {
    // std::cout << "Shutting down server\n";
    serverForClients_.join();
    serverOperations_.join();
    serverForServers_.join();
    delete distributedList_;
    std::cout << "DistributedServer shutdown complete\n";
  }


int main(int argc, char **argv)
{
  if (argc < 4)
  {
    cout << "DistributedServer ID, Number of threads for client "
         << "operations and Number of threads for"
         << "server operations should be provided" << std::boolalpha << endl;
    return 0;
  }

  std::string countersPath;
  for (int i = 4; i < argc; i++) {
    std::string arg = argv[i];
    if (arg == "--counters" && i + 1 < argc) {
      countersPath = argv[++i];
    } else if (arg.rfind("--counters=", 0) == 0) {
      countersPath = arg.substr(11);
    }
  }

  int serverId = atoi(argv[1]);
  cout << "Fetching configuration from config file ..." << endl;
  stringstream config = getConfig(serverId);

  cout << "Config Fetched!" << endl;
  string amountOfServers, hostname, cPort, sPort;
  config >> amountOfServers >> hostname  >> cPort >> sPort;

  if (cPort == "-1")
  {
    return 0;
  }

  H2CounterSampler h2Sampler;
  if (!countersPath.empty())
    h2Sampler.start(countersPath);

  cout << "Creating a server..." << endl;
  // Create server
  DistributedServer server(serverId, hostname, cPort, sPort, std::stoi(amountOfServers),
    atoi(argv[3]), atoi(argv[2]));

  /* Moved to DistributedServer class
  thread serverForServers = thread(launchServerForServers, serverId, sPort, atoi(argv[3]));
  thread serverOperations = thread(handleDelinkingAndLoadBalancing, serverId);
  thread serverForClients = thread(launchServerForClients, serverId, cPort, atoi(argv[2]));


  serverForClients.join();
  serverOperations.join();
  serverForServers.join();
  */

  return 0;
}
