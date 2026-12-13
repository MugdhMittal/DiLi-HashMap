#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <vector>

#include "absl/log/check.h"
#include "dll_am.grpc.pb.h"

#include "server.hpp"
#include "services/ClientService.hpp"
#include "services/ServerForClients.hpp"
#include "services/ServerForServers.hpp"
#include "services/ServerAsClient.hpp"
#include "Config.hpp"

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



void DistributedServer::launchServerForClients(int serverId, string cPort, int threads) {
  ServerForClients server;
  cout << "DistributedServer " << serverId << " is listening on port: " << cPort << endl;
  server.Run(cPort, threads, this);
}

void DistributedServer::launchServerForServers(int serverId, string sPort, int threads) {
  ServerForServers server;
  cout << "DistributedServer " << serverId << " is listening on port: " << sPort << endl;
  server.Run(sPort, threads, this);
}

void DistributedServer::handleDelinkingAndLoadBalancing(int me) {
ifstream configFile("../../server_config");

int s, currId;
string cPort, sPort;
configFile >> s;

// vector<DLL_AM_SERVERClient> serverAsClients_;

for(int i=0; i < s; i++) {
    configFile >> currId;
    configFile >> cPort;
    configFile >> sPort;

    string target_address("0.0.0.0:" + sPort);    
    serverAsClients_.push_back(DLL_AM_SERVERClient(
    target_address));
    
}
  configFile.close();
  #ifdef DLL_DEBUG
    std::cerr << "\33[31mI have disabled server - server communications for the time being\33[0m" << std::endl;
  #endif

  // Try and initiate split/move operations
  int sleepTimer = 10, movedTimes = 0;
  std::unordered_set<Item<int64_t>*> movedSublists;
  
  while (true)
  {
    // Try and do a split/move every 30s and 1/6 of the time
    std::this_thread::sleep_for(std::chrono::seconds(sleepTimer));

    // This is here just to print info about the server1 if move was successful
    if (me == 1)
    {
      std::cout << "\33[33mServer" << me << " registry count: " << distributedList_->GetRegistry()->size()
        << ". List count: " << distributedList_->Size() <<"\33[0m" << std::endl;
      continue;
    }

    if (distributedList_->Size() > 5)
    {
      #ifdef DLL_DEBUG
        std::cout << "\33[34mPerforming Split Operation. Size = " 
        << distributedList_->Size() << "\33[0m" << std::endl;
      #endif

      Registry<int64_t>* registry = distributedList_->GetRegistry();
      // auto chosenSublist = subLists->begin();
      ItemRef chosenSublist = nullptr;
      // std::advance(chosenSublist, rand()%subLists->size()); // Pick a random sublist
      ItemRef splitNode = nullptr; 
      for (int i = 0; registry->getEntry(i) != nullptr; i++) 
      {
        if(registry->getEntry(i)->isDeleted == false) {
          splitNode = registry->getEntry(i)->subhead;
          break;
        }
      }
      // ItemRef splitNode = (chosenSublist)->first;
      if (movedSublists.count(splitNode) || splitNode == nullptr)
      {
        #ifdef DLL_DEBUG
          std::cout << "\33[32mChosen sublist has already been moved. Skipping \33[0m" << std::endl;
          continue;
        #endif
      }
      
      chosenSublist = splitNode;
      
      // Atleast one next has to be done, so split doesn't happen at subhead
      splitNode = splitNode->next.load();
      Item<int64_t>* properSplitNode = getProperItemAddress(splitNode);

      // 2/5 chance to split at current node
      while (properSplitNode->key != ST_KEY && 
        !isMarkedRef(properSplitNode->next.load()) &&
        rand()%5 < 3)
      {
        // Using Next() client operation would accidentally traverse to the next sublist.
        splitNode = splitNode->next.load();
        properSplitNode = getProperItemAddress(splitNode);
      }
      // while-else
      if (properSplitNode->key == ST_KEY || isMarkedRef(properSplitNode->next.load()))
      {
        std::cout << "\33[33mRNG was not in favour. Aborting Split\33[0m" << std::endl;
        sleepTimer = 10;
        continue; 
      }
      
      //########################################################################
      //########                          SPLIT                         ########
      //########################################################################

      // Split in chosenSublist at the randomly chosen splitNode
      auto [leftST, rightSH] = distributedList_->
        Split(chosenSublist, splitNode);
      #ifdef DLL_DEBUG
        std::cout << "\33[33mSplit at " << splitNode << " with key " << properSplitNode->key
          << ". newSubTail: " << leftST << ", newSubHead: " << rightSH
          << ". Now Moving to server 1... \33[0m" << std::endl;
      #endif

      //########################################################################
      //########                          MOVE                          ########
      //########################################################################
      
      // 3/5 chance to cause a move as well
      if (true)
      {
        #ifdef DLL_DEBUG
          std::cout << std::endl << "\33[34mMove at " << rightSH << " with key " 
            << getProperItemAddress(rightSH)->key
            << " to server 1.\33[0m" << std::endl;
        #endif
        distributedList_->Move(rightSH, 1);

        movedSublists.insert(rightSH);
        ++movedTimes;

        #ifdef DLL_DEBUG
          std::cout << "\33[33mSublist: " << rightSH
            << " still needs to be marked as deleted. Otherwise it can be chosen "
            << "to be moved again.\33[0m" << std::endl;

          std::cout << "Completed " << movedTimes << " Moves" << std::endl;
        #endif

        sleepTimer = 10;
      }  
    }
  }
 
/* Disabled Server-Server communications for now
while (true) {
    int operation = std::rand();
    int serverId = me;
    while(serverId == me) {
    serverId = std::rand()%s;
    }

    switch(operation%7) {
    case 0: { // InsertAfter
        uint64_t existingNode = abs(std::rand()); 
        int key = std::rand();

        string operationName = "DelegateInsertAfter(" + to_string(existingNode) + ", "  + to_string(key) + ")";
        cout << "Operation input for server " << serverId 
            << ": " << operationName << endl;

        uint64_t response = serverAsClients_[serverId].delegateInsertAfter(existingNode, key);          

        cout << operationName << " response from server " << serverId << " : " << response << endl;
        break;
    }
    
    case 1: { // Remove
        uint64_t existingNode = abs(std::rand()); 

        string operationName = "DelegateRemove(" + to_string(existingNode) + ")";
        cout << "Operation input for server " << serverId 
            << ": " << operationName << endl;

        bool response = serverAsClients_[serverId].delegateRemove(existingNode);

        cout << operationName << " response from server " << serverId << " : " << response << endl;
        break;
    }
    case 2: { // LookUp
        uint64_t subhead = abs(std::rand());
        int key = std::rand();

        string operationName = "DelegateLookup(" + to_string(subhead) + ", " + to_string(key) + ")";
        cout << "Operation input for server " << serverId 
        << ": " << operationName << endl;
        
        RepeatedField<uint64_t> nodes = serverAsClients_[serverId].delegateLookup(subhead, key);

        cout << operationName << " response from server " << serverId << " : " ;

        for (auto node : nodes) {
        cout << node << " ";
        }
        cout << endl;
        break;

    }

    case 3: {
        uint64_t existingNode = abs(std::rand()); 

        string operationName = "DelegateNext(" + to_string(existingNode) + ")";
        cout << "Operation input for server " << serverId 
        << ": " << operationName << endl;

        uint64_t response = serverAsClients_[serverId].delegateNext(existingNode);

        cout << operationName << " response from server " << serverId << " : " << response << endl;
        break;      
    }

    case 4: {
        uint64_t remotePrev = abs(std::rand());
        int key = std::rand();
        bool isMarked = operation % 6;

        string operationName = "MoveItem(" + to_string(remotePrev) + ", " + to_string(key) + ", " + to_string(isMarked) + ")";
        
        cout << "Operation input for server " << serverId 
        << ": " << operationName << endl;

        uint64_t response = serverAsClients_[serverId].moveItem(remotePrev, key, isMarked);

        cout << operationName << " response from server " << serverId << " : " << response << endl;
        break; 
    }

    case 5: {
        uint64_t subhead = abs(std::rand());

        string operationName = "DeleteSublist(" + to_string(subhead) + ")";
        
        cout << "Operation input for server " << serverId 
        << ": " << operationName << endl;

        bool response = serverAsClients_[serverId].deleteSublist(subhead);

        cout << operationName << " response from server " << serverId << " : " << response << endl;
        break; 
    }

    case 6: {
        uint64_t newSubhead = abs(std::rand());
        uint64_t prevSubtail = abs(std::rand());

        string operationName = "SwitchServer(" + to_string(newSubhead) + ", " + to_string(prevSubtail) + ")";
        
        cout << "Operation input for server " << serverId 
        << ": " << operationName << endl;

        bool response = serverAsClients_[serverId].switchServer(newSubhead, prevSubtail);

        cout << operationName << " response from server " << serverId << " : " << response << endl;
        break; 
    }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

  }
  */
}

DistributedServer::DistributedServer(int serverId, std::string cPort, std::string sPort, int amountOfServers, 
  int serverThreads, int clientThreads) : Id(serverId), cPort_(cPort), 
    sPort_(sPort), amountOfServers_(amountOfServers), 
    serverThreads_(serverThreads), clientThreads_(clientThreads)
  {
    std::cout << "Starting server threads\n";

    Setup<int64_t>(amountOfServers, Id);
    serverAsClients = &serverAsClients_;
    distributedList_ = new DistributedLinkedList<int64_t>();
    // Create threads for handling server to server operations
    serverForServers_ = thread([this](){launchServerForServers(Id, sPort_, 
      serverThreads_);});
    // Create threads for internal operations
    serverOperations_ = thread([this](){handleDelinkingAndLoadBalancing(Id);});
    // Create threads to handle client requests
    serverForClients_ = thread([this](){launchServerForClients(Id, cPort_,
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
  if (argc != 4)
  {
    cout << "DistributedServer ID, Number of threads for client "
         << "operations and Number of threads for"
         << "server operations should be provided" << std::boolalpha << endl;
    return 0;
  }

  int serverId = atoi(argv[1]);
  cout << "Fetching configuration from config file ..." << endl;
  stringstream config = getConfig(serverId);

  string amountOfServers, cPort, sPort;
  config >> amountOfServers >> cPort >> sPort;

  if (cPort == "-1")
  {
    return 0;
  }

  // Create server
  DistributedServer server(serverId, cPort, sPort, std::stoi(amountOfServers),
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
