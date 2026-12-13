#ifndef DLL_AM_DISTRIBUTEDSERVER
#define DLL_AM_DISTRIBUTEDSERVER

#include <string>
#include <thread>
#include <vector>
#include <unordered_map>

#include "DistributedLinkedList.hpp"

/// @brief Class to launch a distributed Linked List Server
/// @brief Note that there is no shutdown method
class DistributedServer
{
private:
  // Consider string address? If somone wanted, it's all in the config file
  int Id = 0; ///< DistributedServer Id
  std::string hostname_ = 0; ///< Hostname for other machines to contact this server
  std::string cPort_ = 0;  ///< Port to reach for client ops
  std::string sPort_ = 0;  ///< Port to reach for server-server ops
  int amountOfServers_ = 0;  ///< Total amount of servers in the network
  int serverThreads_ = 0;  ///< Amount of threads handling server ops
  int clientThreads_ = 0;  ///< Amount of threads handling client ops
  std::thread serverForServers_; ///< Thread for server-server communications
  std::thread serverOperations_; ///< Thread for internal operations
  std::thread serverForClients_; ///< Thread that handles client requests
  DistributedLinkedList<uint64_t>* distributedList_;
  std::vector<DLL_AM_SERVERClient> serverAsClients_;


  /// @brief Starts server for server - client requests
  /// @param serverId The ID of this server
  /// @param hostname Hostname of this server
  /// @param cPort The port to listen for client requests
  /// @param threads Amount of threads to handle these requests
  /// @param registry The registry for the server
  void launchServerForClients(int serverId, std::string hostname, std::string cPort, int threads);

  /// @brief Starts server for server - server requests
  /// @param serverId The ID of this server
  /// @param hostname Hostname of this server
  /// @param sPort The port to listen for server requests
  /// @param threads Amount of threads to handle these requests
  void launchServerForServers(int serverId, std::string hostname, std::string sPort, int threads);

  /// @brief Starts internal server management such as 
  /// @brief node delinking and loadBalance requests
  /// @param me the Id of this server
  void handleDelinkingAndLoadBalancing(int me);

public:

  DistributedServer(int serverId, std::string hostname, std::string cPort, std::string sPort,
    int amountOfServers, int serverThreads, int clientThreads);
  
  // Constructor things

  /// @brief Deleted
  DistributedServer() = delete;
  /// @brief Deleted
  DistributedServer(const DistributedServer&) = delete;
  /// @brief Deleted
  DistributedServer& operator=(const DistributedServer&) = delete;

  /// @brief Shuts down the server and calls thread.join for respective threads
  ~DistributedServer();
  std::vector<DLL_AM_SERVERClient>* GetServerAsClients() {return &serverAsClients_; }
  DistributedLinkedList<uint64_t>* GetDistributedList() {return distributedList_;}
};

#endif
