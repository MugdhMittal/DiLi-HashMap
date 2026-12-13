#include "Client.hpp"
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <fstream>
#include <random>
#include <map>
#include <sstream>

#include "../Utility.hpp" // I really hope we don't have cycles


using std::string;
using std::vector;
using std::endl;  
using std::cout;
using std::ifstream;
using std::thread;
using google::protobuf::RepeatedField;


/// @param num number to convert to hex
/// @return A string in hex
std::string to_dll_string(int64_t num)
{
  std::ostringstream oss;
  oss << "0x" << std::hex << num;
  return oss.str();
}

int64_t CLIENT_HEAD_KEY = -3, CLIENT_TAIL_KEY = -4; 

// map of {serverId : {key : [addr1,...], key2 : [addr0, addr28, ...]} }
std::map<int, std::map<uint64_t, RepeatedField<uint64_t>> > validReferences;

// Performs lookup to one machine
void lookupFn(DLL_AMClient &client, RepeatedField<uint64_t> &nodes, int64_t key) {
  nodes = client.lookup(key);
}

// TODO:
/// @brief In practice, we will have a protobuf call to DLL::Head
/// @param client 
/// @param nodes 
/// @param index pass in clientId to add head to validReferences
void lookUpHead(DLL_AMClient &client, RepeatedField<uint64_t> &nodes, int index = -1)
{
  lookupFn(client, nodes, CLIENT_HEAD_KEY);

  if (nodes.size() && index > -1)
    validReferences[index] = {{CLIENT_HEAD_KEY, nodes}};  // Fresh memory for each server
}

void runClient() {
  ifstream constantsFile("constants.txt");
  if (!constantsFile.is_open())
  {
    std::cout << "Unable to open constants file" << std::endl;
    exit(1);
  }
  constantsFile >> CLIENT_HEAD_KEY >> CLIENT_HEAD_KEY >> CLIENT_HEAD_KEY >> CLIENT_TAIL_KEY;
  constantsFile.close();

  ifstream configFile("../../server_config");

  int s, currId;
  string cPort, sPort;
  configFile >> s;

  vector<DLL_AMClient> clients;
  
  for(int i=0; i < s; i++) {
    configFile >> currId;
    configFile >> cPort;
    configFile >> sPort;

    string target_address("0.0.0.0:" + cPort);    
    clients.push_back(DLL_AMClient(
      target_address));
    
  }
  configFile.close();

  // So that we can getserverId.
  Setup<int64_t>(s, -1);

  std::default_random_engine generator;
  
  // 0 - InsertAfter, 1 - Remove, 2 - Lookup, 3 - Next
  std::discrete_distribution<int> distribution {40,20,30,10};

  // Prepopulate lookUpKeys
  for (size_t i = 0; i < clients.size(); ++i)
  {
    RepeatedField<uint64_t> nodes;
    lookUpHead(clients[i], nodes, i);
  }

  // The server that actually did the operation. In case of delegations
  int respondedServer;


  // TO DO : We need to prepopulate some Refs through lookup(key) here before we start the experiment
  // vector<vector<uint64_t>> lookedUpKeys {{100, 10}, {100, 20}, {100, 60}, {100, 80} };
  #ifdef CLIENTIGNORE1
    int insertCnt = 0;
  #endif
  while (true) {
    int operation = distribution(generator);

    // TO DO: Server choice is never random. This will be updated once AM server library is ready.
    int serverId = std::rand()%s;
    respondedServer = serverId;
    #ifdef CLIENTIGNORE1  // Skip client ops on server1
    if (serverId == 1) 
    {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      continue;
    }

    operation = 0;
    if (insertCnt++ >= 10)
    {
      std::cout << "Client has inserted " << insertCnt << " items. Shutting down";
      exit(0);
    }
      
    #endif
    bool useValidRef = std::rand()%2;
    
    // Get the node, key, and index of the item we want to work with
    std::map<uint64_t, RepeatedField<uint64_t>>& availableKeys = validReferences[serverId];
    auto itr = availableKeys.begin(); // iterator to selected nodeList

    if (!availableKeys.size()) // Server was unreachable prior
    {
      // 31 = red, 32 = green, 33 = yellow
      std::cerr << "\n\n\033[33mServer" << serverId << " was considered unreachable. Trying again\033[0m" << std::endl;
      RepeatedField<uint64_t> nodes;
      lookUpHead(clients[serverId], nodes, serverId);
      if (!nodes.size()) 
      {
        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        continue;  // Server is still considered unreachable 
      }
      std::cout << "\033[32mServer" << serverId << " is now rechable\033[0m" << std::endl;
      std::this_thread::sleep_for(std::chrono::milliseconds(1000));
      continue;
    }

    std::advance(itr, rand()%availableKeys.size());
    int64_t existingKey = (*itr).first; //key
    RepeatedField<uint64_t>& availableNodes = (*itr).second;  // [addr1, addr2, ...]
    size_t nodeIndex = rand()%availableNodes.size();  // index of node in nodeList
    uint64_t& existingNode = availableNodes[nodeIndex];  //ItemRef

    // Stored reference to a node in the wrong 
    if (operation != 2 && (getServerId(existingNode) != serverId))
    {
      std::cout <<  "\33[31mPotential client mistake in making request to server" 
        << serverId << " whilst node: 0x" << std::hex << existingNode 
        << " belongs to server" << getServerId(existingNode) 
        << " Removing from list and Skipping...\33[0m" << std::endl;   

      availableNodes.erase(availableNodes.begin() + nodeIndex);
      if (availableNodes.size() == 0)
        availableKeys.erase(existingKey);

      continue;
    }

    switch(operation) {
      case 0: { // InsertAfter
          int64_t key = std::rand();
          string operationName = "InsertAfter(" + to_dll_string(existingNode) + ", "  + std::to_string(key) + ")";
          cout << "Operation input for server " << serverId 
            << ": " << operationName << endl;

          //measure latency of only the rpc line
          // a start clock
          uint64_t response = clients[serverId].insertAfter(existingNode, key);
          respondedServer = getServerId(response);
          
          // a end clock
          if(response != 0)
          {
            validReferences[respondedServer][key].Add(response);
            // lookedUpKeys.push_back(vector<uint64_t> {key, response});
          }

          cout << operationName << " response from server " << respondedServer << " : 0x" << response << endl;
          if (respondedServer != serverId) // Delegate
          {
            cout << "\33[33mThis must've been a delegateInsertAfter from server " 
              << serverId << " to server " << respondedServer << "\33[0m" << std::endl; 
          }
          break;
      }
      
      case 1: { // Remove

          // int randomIndex = std::rand()%lookedUpKeys.size();
          // uint64_t existingNode = lookedUpKeys[randomIndex][1]; 

          string operationName = "Remove(" + to_dll_string(existingNode) + ")";
          cout << "Operation input for server " << serverId 
            << ": " << operationName << endl;

          //measure latency of only the rpc line
          // a start clock
          bool response = clients[serverId].remove(existingNode);
          
          
          // a end clock
          if (response)
          {
            // std::cout << "Size before " << availableNodes.size()
            //   << ". removing: " << availableNodes.Get(nodeIndex) << std::endl;
            availableNodes.erase(availableNodes.begin() + nodeIndex);
            // std::cout << "Size after: " << availableNodes.size() << std::endl;

            if (availableNodes.size() == 0)
              availableKeys.erase(existingKey);
          }
          // lookedUpKeys.erase(lookedUpKeys.begin()+randomIndex);

          cout << operationName << " response from server " << serverId << " : " << response << endl;
          break;
      }
      case 2: { // LookUp

        ulong key = (useValidRef) ? existingKey : std::rand();

        string operationName = "Lookup(" + std::to_string(key) + ")";
        cout << "Operation input for server " << serverId 
          << ": " << operationName << endl;


        vector<RepeatedField<uint64_t>> nodes(s,  RepeatedField<uint64_t>());
        vector<thread> lookupRequests;

        // measure only the rpc line
        // a start clock
        
        for(int i = 0; i < s; i++) {
          #ifdef CLIENTIGNORE1
            if (i == 1) continue;
          #endif
          lookupRequests.push_back(thread(lookupFn, std::ref(clients[i]), std::ref(nodes[i]), key));
        }

        // For every server, add the found nodes to the key
        for(int i = 0; i < s; i++) {
          #ifdef CLIENTIGNORE1
            if (i == 1) continue;
          #endif
          lookupRequests[i].join();
          // For every node with our given key that was returned
          for (auto& node : nodes[i])
          {
            // Add the found node to the list if it wasn't already in the list
            for (auto presentNode : availableNodes)
            {
              if (presentNode == node)
                break;
              availableNodes.Add(node);
            }
          }
        }
        // a end clock

/*         for (auto nodeList : nodes) {
          for (auto node: nodeList) {
            bool isPresent = false;
            for (auto existingKey : lookedUpKeys) {
              if (existingKey[1] == node) {
                isPresent = true;
                break;
              }
            }
            
            if (isPresent == false && node != 0) {
              lookedUpKeys.push_back(vector<uint64_t> {key, node});
            }

          }
        } */

        int currServer = 0;
        for (auto nodeList : nodes) {
          cout << operationName << " response from server " << currServer << " : [" ;
          for (auto node : nodeList) {
            cout << "0x" << std::hex << node << ", ";
          }
          ++currServer;
          cout << "]\n" << endl;
        }
        break;

      }

      case 3: { // Next
        // int randomIndex = std::rand()%lookedUpKeys.size();
        // uint64_t existingNode = lookedUpKeys[randomIndex][1]; 

        string operationName = "Next(" + to_dll_string(existingNode) + ")";
        cout << "Operation input for server " << serverId 
          << ": " << operationName << endl;

        //measure latency of only the rpc line
        // a start clock

        if (existingNode == CLIENT_TAIL_KEY) // Skip Tail Lookup
        {
          std::cout << "Skipping attempt to lookup tail";
          continue;
        }

        uint64_t response = clients[serverId].next(existingNode);

        if (response == 0)
        {
          std::cerr << "\n\33[31m server" << serverId <<".Next(0x" << std::hex << existingNode << ") returned nullptr\33[0m" << std::endl;
        }

        respondedServer = getServerId(response);
        
        // a end clock

        // See if you can add it to the list.

/*         bool isPresent = false;
        for (auto existingKey : lookedUpKeys) {
            if (existingKey[1] == response) {
              isPresent = true;
              break;
            }
          }
          
        if (isPresent == false && response != 0) {
          // key here is unknown
          lookedUpKeys.push_back(vector<uint64_t> {INT_MAX, response});
        } */

        cout << operationName << " response from server " << respondedServer << " : " << response << endl;
        if (respondedServer != serverId) // Delegate
        {
          cout << "\33[33mThis must've been a delegateNext from server " 
            << serverId << " to server " << respondedServer << "\33[0m" << std::endl; 
        }
        break;      
      }
    }

    // This can be removed
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  
}

int main(int argc, char* argv[]) {
  if(argc < 2) {
    cout << "Pass Client ID in command line" << endl;
    return 0;
  }

  std::cout << std::boolalpha << std::hex;

  int clientId =  atoi(argv[1]);
  srand(1+clientId);
  runClient();

  return 0;
}
