#include "services/ClientService.hpp"
#include "../Config.hpp"

#include <string>
#include <sstream>
#include <stdlib.h>
#include <fstream>
#include <thread>
#include <vector>

using std::endl;
using std::ifstream;
using std::cout;
using std::thread;
using std::vector;
using std::string;
using std::stringstream;

void runServerForServers(string port) {
  string server_address("0.0.0.0:" + port);
  HLLServerService service;

  ServerBuilder builder;
  // Listen on the given address without any authentication mechanism
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  // Register "service" as the instance through which
  // communication with client takes place
  builder.RegisterService(&service);

  // Assembling the server
  std::unique_ptr<Server> server(builder.BuildAndStart());
  cout << "Server Service listening on port: " << server_address << endl;

  server->Wait();
}

void runServerForClients(string port) {
  string server_address("0.0.0.0:" + port);
  HLLService service;

  ServerBuilder builder;
  // Listen on the given address without any authentication mechanism
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  // Register "service" as the instance through which
  // communication with client takes place
  builder.RegisterService(&service);

  // Assembling the server
  std::unique_ptr<Server> server(builder.BuildAndStart());
  cout << "Client Service listening on port: " << server_address << endl;

  server->Wait();
}

//server as client to other servers
void runServerOperations(int serverId) {  
  ifstream configFile("../../server_config");

  int s, currId;
  string cPort, sPort;
  configFile >> s;

  vector<HLLServerServiceClient> serverClients;

  for(int i=0; i < s; i++) {
    configFile >> currId;
    configFile >> cPort;
    configFile >> sPort;

    string target_address("0.0.0.0:" + sPort);    
    serverClients.push_back(HLLServerServiceClient(
      grpc::CreateChannel(target_address,
                          // Indicate when channel is not authenticated
                          grpc::InsecureChannelCredentials())
    ));
    
  }
  configFile.close();
  int request = 0;
  while (true) {
    request++;
    if(request%s != serverId) {
      int response = serverClients[request%s].loadBalance(request);

      // Prints results
      #ifdef DLL_DEBUG
      cout << "Operation Input: " << request << endl;
      cout << "Operation response " << response << endl;
      #endif
      std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    }
  }
}

int main(int argc, char** argv) {
  if(argc < 2) {
    cout << "Pass server ID in command line" << endl;
    return 0;
  }

  int serverId =  atoi(argv[1]);
  #ifdef DLL_DEBUG
  cout << "Fetching configuration from config file ..." << endl;
  #endif

  stringstream config = getConfig(serverId);

  string cPort, sPort;
  config >> cPort >> sPort;

  if(cPort == "-1") {
    return 0;
  }

  #ifdef DLL_DEBUG
  cout << "Opening cPort " << cPort << " and sPort " << sPort << " for server "<< serverId << endl;
  #endif
  
  // thread clientThread(runServerForServers, sPort);
  thread serverThread(runServerForClients, cPort);
  // thread selfThread(runServerOperations, serverId);

  // clientThread.join();
  serverThread.join();
  // selfThread.join();
  return 0;
}
