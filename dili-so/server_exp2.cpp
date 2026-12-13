#include <set>
#include <fstream>
#include <sstream>
#include <string>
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

// Test aid (test 5): the ORDER / FILL / D9 check lines are written to their own file, logs/checks_server<N>.txt, one complete line
// per write, so the other threads' stdout debug output cannot split them. Only used when a DILI_VERIFY_* variable is set.
static void writeCheckLine(int serverId, const std::string& line)
{
  static std::ofstream checks("logs/checks_server" + std::to_string(serverId) + ".txt", std::ios::app);
  checks << line << '\n' << std::flush;
}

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
using ItemRef = Item<uint64_t>*;

const int64_t PAYLOAD_KEY = -10001;

typedef std::pair<uint64_t, uint64_t> PQSizeType; 

/// @brief Phase 1 walk: the unmarked regular items of a local sublist, SH -> ST
static uint64_t countLive(RegistryValues<uint64_t>* reg)
{
  uint64_t slSize = 0;
  ItemRef properCurr = getProperItemAddress(loadNext(getProperItemAddress(reg->subhead.load())));
  while (properCurr->kind != Kind::ST)
  {
    if (properCurr->kind == Kind::REG && !isMarkedRef(loadNext(properCurr))) // D8: dummies are not counted
      slSize++;
    properCurr = getProperItemAddress(loadNext(properCurr));
  }
  return slSize;
}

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
  RegistryValues<uint64_t>* registrySS[MAX_SUBLISTS] = {nullptr}; 

  if (SERVERID == 0)
  {
    auto firstSL = registryObj->getByKey(10);
    for (int i = 1; i < s; i++) {
      serverAsClients->at(i).registerSublist(0, (uint64_t)firstSL->subhead.load(), 0, true);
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
  Item<uint64_t>* prev, *curr, *properPrev, *properCurr;
  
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
          if (ns > 0)
            g_h2Counters.bgActiveNs.fetch_add(static_cast<uint64_t>(ns), std::memory_order_relaxed);
        }
      }
    } bgActiveGuard{bgPassT0};
    localSize = 0;
    uint64_t localSublists = 0;
    if (getenv("DILI_VERIFY_ORDER") != nullptr) // D6 test aid (test 5): strict order and unique identities of every local sublist
    {
      long v = distributedList_->VerifyOrder();
      std::ostringstream line;
      line << "ORDER-CHECK server " << SERVERID << " violations " << v << " dummies " << distributedList_->verifyDummies;
      writeCheckLine(SERVERID, line.str());
    }

    /*
      PHASE 0 : D8 F1+, fill the bucket index of every local entry whose index is not filled yet
    */
    // D8 F1+ test aid (A.10 test 3): the entries local when Phase 0 runs; one switched in later (a Move driven by the other server's
    // thread can Switch at any time) is checked in the next period
    static std::set<RegistryValues<uint64_t>*> fillAtPhase0, fillPending;
    if (getenv("DILI_VERIFY_FILL") != nullptr) {
      fillAtPhase0.clear();
      registryObj->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) { fillAtPhase0.insert(reg); });
    }
    int passFills = distributedList_->Phase0(); // bench: settle (BG-PASS line)

    if (getenv("DILI_VERIFY_FILL") != nullptr) // D8 F1+ test aid (test 5, addendum A.10 test 3): is every local index filled?
    {
      // entries local at Phase 0 are checked now; one switched in after Phase 0 (skipped) or still unfilled must be filled at the
      // next period's check (pending-unfilled otherwise: the test fails)
      long checked = 0, movedIn = 0, unfilled = 0, skipped = 0, pendingBad = 0;
      std::set<RegistryValues<uint64_t>*> nextPending;
      registryObj->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) {
        BucketIndex<uint64_t>* x = reg->bix.load();
        checked++;
        if (getProperItemAddress(reg->subhead.load())->sId != SERVERID) // SH keeps the source identity: a moved-in sublist
          movedIn++;
        bool ok = x != nullptr && x->slot[0].load() == reg->subhead.load();
        for (int j = 1; ok && j < (1 << BUCKET_BITS); j++) {
          Item<uint64_t>* d = x->slot[j].load();
          ok = d != nullptr && getProperItemAddress(d)->kind == Kind::DUMMY && getProperItemAddress(d)->key == dkey(x, j);
        }
        if (fillPending.count(reg) && !ok)
          pendingBad++;
        if (!fillAtPhase0.count(reg)) { skipped++; nextPending.insert(reg); }
        else if (!ok) { unfilled++; nextPending.insert(reg); }
      });
      fillPending = nextPending;
      std::ostringstream line;
      line << "FILL-CHECK server " << SERVERID << " entries " << checked << " moved-in " << movedIn << " unfilled " << unfilled
           << " skipped " << skipped << " pending-unfilled " << pendingBad;
      writeCheckLine(SERVERID, line.str());
    }

    #ifdef DLL_DEBUG

    cout << "\nPhase 1: Delinking \n" << endl;
    #endif
    /*
      PHASE 1 : De-linking
    */
    // D9 test aid (test 5, A.11 test 3): an entry that became local since the last pass (Move-in, Split's right half) or was a
    // Merge's L must be walked in this pass
    static std::set<RegistryValues<uint64_t>*> d9PrevLocal, d9Merged;
    std::set<RegistryValues<uint64_t>*> d9Local;
    long d9Required = 0, d9Ok = 0;
    long passWalks = 0; // bench: BG-PASS line
    bool d9Check = getenv("DILI_VERIFY_D9") != nullptr;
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

      bool walked = distributedList_->Phase1Count(reg, params.sublist_split_threshold, params.sublist_merge_threshold); // D9
      passWalks += walked ? 1 : 0;
      localSize += reg->itemCount;
      localSublists++;
      if (d9Check) {
        d9Local.insert(reg);
        if (!d9PrevLocal.count(reg) || d9Merged.count(reg)) { d9Required++; if (walked) d9Ok++; }
      }
    }
    if (d9Check) {
      std::ostringstream line;
      line << "D9-CHECK server " << SERVERID << " required " << d9Required << " walked " << d9Ok;
      writeCheckLine(SERVERID, line.str());
      d9PrevLocal = d9Local;
      d9Merged.clear();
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
      PHASE 2 : Splitting. Dyadic, so the halves are not equal: recount both halves
    */

    TimeType splitStartTime, splitEndTime;
    uint64_t splitSize = 0, splitReDo = 0;
    registryObj->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) {
      while (reg->itemCount > params.sublist_split_threshold && reg->depth.load() < 64 - BUCKET_BITS) {
        splitStartTime = std::chrono::high_resolution_clock::now();
        RegistryValues<uint64_t>* newRegistryValue = distributedList_->Split(reg);
        if (newRegistryValue == nullptr) // the cut item was deleted: retry
          continue;
        splitEndTime = std::chrono::high_resolution_clock::now();
        passSplits++; // bench: settle (BG-PASS line)
        if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
          g_h2Counters.splitsCompleted.fetch_add(1, std::memory_order_relaxed);
          g_h2Counters.sublists.fetch_add(1, std::memory_order_relaxed);
        }
        splitSize = reg->itemCount;
        splitReDo = distributedList_->splitCheckCount - 1;
        newRegistryValue->itemCount = countLive(newRegistryValue);
        reg->itemCount = countLive(reg);
        if (g_h2Counters.enabled.load(std::memory_order_relaxed)) {
          g_h2Counters.splitsCompleted.fetch_add(1, std::memory_order_relaxed);
          g_h2Counters.sublists.fetch_add(1, std::memory_order_relaxed);
        }

        results << "Split " << splitStartTime.time_since_epoch().count() << " " << splitEndTime.time_since_epoch().count()
          << " " << (std::chrono::duration<double, std::milli>(splitEndTime - splitStartTime)).count()
          << " " << splitReDo << " " << splitSize << endl;
      } // newRegistryValue is visited later in the same walk (keys > reg->key_max)
    });

    /*
      PHASE 2b : Merging buddies. Off when sublist_merge_threshold == 0, the default
    */
    if (params.sublist_merge_threshold != 0) {
      TimeType mergeStartTime, mergeEndTime;
      bool merged = false;
      registryObj->forEachLocalEntry([&](RegistryValues<uint64_t>* reg) {
        RegistryValues<uint64_t>* buddy = registryObj->buddyOf(reg);
        if (buddy != nullptr && getServerId(buddy->subhead.load()) == SERVERID
          && reg->key_min < buddy->key_min
          && reg->itemCount + buddy->itemCount < (uint64_t) params.sublist_merge_threshold) {
          mergeStartTime = std::chrono::high_resolution_clock::now();
          distributedList_->Merge(reg, buddy);
          mergeEndTime = std::chrono::high_resolution_clock::now();
          if (g_h2Counters.enabled.load(std::memory_order_relaxed))
            g_h2Counters.sublists.fetch_sub(1, std::memory_order_relaxed);
          reg->itemCount += buddy->itemCount;
          if (g_h2Counters.enabled.load(std::memory_order_relaxed))
            g_h2Counters.sublists.fetch_sub(1, std::memory_order_relaxed);
          reg->lastCountPtr = nullptr; // D9: L keeps its counters but now holds R's items (R's delta is on R's counter): walk L next pass
          if (getenv("DILI_VERIFY_D9") != nullptr) d9Merged.insert(reg); // D9 test aid
          merged = true;

          results << "Merge " << mergeStartTime.time_since_epoch().count() << " " << mergeEndTime.time_since_epoch().count()
            << " " << (std::chrono::duration<double, std::milli>(mergeEndTime - mergeStartTime)).count()
            << " " << 0 << " " << reg->itemCount << endl;
        }
      });
      // Phase 3 must not pick a merged-away entry from the old snapshot
      if (merged)
        regSize = registryObj->getSS(registrySS);
    }

    if (getenv("DILI_PASS_LOG") != nullptr) // bench (final round): E2 settle waits for a pass with 0 Splits and 0 fillIndex calls
      cout << "BG-PASS server " << SERVERID << " splits " << passSplits << " fills " << passFills << " walks " << passWalks << endl;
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
      RegistryValues<uint64_t>* sublistToMove = (RegistryValues<uint64_t>*) sublistSize.second;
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
        g_h2Counters.sublists.fetch_sub(1, std::memory_order_relaxed);
        g_h2Counters.keys.store(localSize - sublistSize.first, std::memory_order_relaxed);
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

    Setup<uint64_t>(amountOfServers, Id);
    serverAsClients = &serverAsClients_;
    BUCKET_BITS = getParameters().bucket_bits; // D8: before the list creates its first bucket index
    BUCKET_LOAD = getParameters().bucket_load;
    distributedList_ = new DistributedLinkedList<uint64_t>();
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
