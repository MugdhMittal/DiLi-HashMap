#include "Client.hpp"
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <fstream>


using std::string;
using std::vector;
using std::endl;  
using std::cout;
using std::ifstream;


void runClient() {
  ifstream configFile("../../server_config");

  int s, currId;
  string cPort, sPort;
  configFile >> s;

  vector<HLLClient> clients;

  for(int i=0; i < s; i++) {
    configFile >> currId;
    configFile >> cPort;
    configFile >> sPort;

    string target_address("0.0.0.0:" + cPort);    
    clients.push_back(HLLClient(
      target_address));
    
  }
  configFile.close();

  while (true) {
    int operation = std::rand();
    int serverId = std::rand()%s;
    bool response;
    #ifdef DLL_DEBUG
    cout << "Operation Input for server " << serverId 
      << " : " << operation%3 << "(" << operation << ")" << endl;
    #endif

    switch(operation % 3) {
      case 0: {
          response = clients[serverId].insert(operation);
          break;
      }
      case 1: {
        response = clients[serverId].find(operation);
        break;
      }
      case 2: {
        response = clients[serverId].remove(operation);
      }  
    }
    // Prints results
    #ifdef DLL_DEBUG
    cout << "Operation response from server " << serverId << " : " << response << endl;
    #endif
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  
  
}

int main(int argc, char* argv[]) {
  if(argc < 2) {
    cout << "Pass Client ID in command line" << endl;
    return 0;
  }

  int clientId =  atoi(argv[1]);
  srand(1+clientId);
  runClient();

  return 0;
}
