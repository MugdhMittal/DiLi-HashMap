#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <random>
#include <chrono>

#include "../../rpc/CompletionFailure.hpp"
#include "hll.grpc.pb.h"

#include "services/ClientService.hpp"
#include "../SplitOrderedSet.hpp"
#include "../Config.hpp"


using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerCompletionQueue;

using hll::HLL;

using std::thread;
using std::vector;
using std::string;

void HandleRpcs(int, HLL::AsyncService*,
  ServerCompletionQueue*, HarrisList<int64_t>*);

class ServerImpl final {
 public:
  ~ServerImpl() {
    server_->Shutdown();
    // Always shutdown the completion queue after the server.
    cq_->Shutdown();
  }

  // There is no shutdown handling in this code.
  void Run(string hostname, string port, int numThreads) {
    string server_address = hostname + ":" + port;

    ServerBuilder builder;
    // Listen on the given address without any authentication mechanism.
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    // Register "service_" as the instance through which we'll communicate with
    // clients. In this case it corresponds to an *asynchronous* service.
    builder.RegisterService(&service_);
    // Get hold of the completion queue used for the asynchronous communication
    // with the gRPC runtime.
    cq_ = builder.AddCompletionQueue();
    // Finally assemble the server.
    server_ = builder.BuildAndStart();
    cout << "Split-ordered list: expected items " << SOL_EXPECTED_ITEMS << ", load factor " << SOL_LOAD_FACTOR << endl;
    cout << "Server listening on " << server_address << endl;

    // Proceed to the server's main loop.

    vector<thread> clientServiceThreads;
    // HandleRpcs();
    for (int i = 0; i < numThreads; i++) {
      clientServiceThreads.push_back(
        thread(HandleRpcs, i, &service_, cq_.get(), &harrisList));
    }

    for (int i = 0; i < numThreads; i++) {
      clientServiceThreads[i].join();
    }
  }

  std::unique_ptr<ServerCompletionQueue> cq_;
  HLL::AsyncService service_;
  std::unique_ptr<Server> server_;
  HarrisList<int64_t> harrisList;
};

// This can be run in multiple threads if needed.
  void HandleRpcs(int threadId, HLL::AsyncService* service,
    ServerCompletionQueue* completionQueue, HarrisList<int64_t>* harrisList) {
    new CallDataInsert(service, completionQueue, harrisList);
    new CallDataFind(service, completionQueue, harrisList);
    new CallDataRemove(service, completionQueue, harrisList);
    new CallDataDumpKeys(service, completionQueue, harrisList);
    new CallDataBulkInsert(service, completionQueue, harrisList);
    new CallDataBulkRemove(service, completionQueue, harrisList);
    void* tag;
    bool ok;
    while (completionQueue->Next(&tag, &ok)) {
      auto* call = static_cast<CallDataBase*>(tag);
      if (!ok) {
        static CompletionFailureLimiter limiter;
        if (limiter.ShouldLog()) {
          LogCompletionFailure("client", call->Peer(), call->RpcName());
        }
        delete call;
        continue;
      }
      call->Proceed();
    }
  }

int main(int argc, char** argv) {
  if (argc != 3) {
    cout << "Server ID and Number of threads for client "
      << "operations should be provided" << endl;
    return 0;
  }

  int serverId = atoi(argv[1]);
  #ifdef DLL_DEBUG
    cout << "Fetching configuration from config file ..." << endl;
  #endif
  stringstream config = getConfig(serverId);
  int s;
  string hostname, cPort, sPort;
  config >> s >> hostname >> cPort >> sPort;

  if(cPort == "-1") {
    return 0;
  }

  srand(std::chrono::high_resolution_clock::now().time_since_epoch().count());

  // libcds start-up, before the set is constructed (SOL baseline spec 2.2)
  cds::Initialize();
  cds::gc::HP hpGC(/*nHazardPtrCount*/ 0, /*nMaxThreadCount*/ 256);   // >= all gRPC + worker threads
  cds::threading::Manager::attachThread();                            // main thread

  ServerImpl server;
  
  cout << "Server "<<  serverId << " is listening on "<< hostname <<":" << cPort << endl;

  server.Run(hostname, cPort, atoi(argv[2]));

  cds::threading::Manager::detachThread();
  cds::Terminate();
  return 0;
}
