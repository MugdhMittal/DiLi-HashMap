#ifndef DLL_AM_SERVER_FOR_CLIENTS
#define DLL_AM_SERVER_FOR_CLIENTS

#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "../../rpc/CompletionFailure.hpp"
#include "dll_am.grpc.pb.h"

#include "ClientService.hpp"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerCompletionQueue;

using dll_am::DLL_AM;

using std::string;
using std::thread;
using std::vector;


void HandleRpcClients(int threadId, DLL_AM::AsyncService *service,
                ServerCompletionQueue *completionQueue, 
                DistributedServer* distributedServer)
{
  new CallDataInsert(service, completionQueue, distributedServer);
  new CallDataLookup(service, completionQueue, distributedServer);
  new CallDataRemove(service, completionQueue, distributedServer);
  new CallDataNext(service, completionQueue, distributedServer);
  void *tag;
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

class ServerForClients final
{
public:
    ~ServerForClients()
    {
        server_->Shutdown();
        // Always shutdown the completion queue after the server.
        cq_->Shutdown();
    }

    // There is no shutdown handling in this code.
    void Run(string hostname, string port, int numThreads, DistributedServer* distributedServer)
    {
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
        cout << "Server is listening for clients on " << server_address << endl;

        // Proceed to the server's main loop.

        vector<thread> clientServiceThreads;
        for (int i = 0; i < numThreads; i++)
        {
            clientServiceThreads.push_back(
                thread(HandleRpcClients, i, &service_, cq_.get(), distributedServer));
        }

        for (int i = 0; i < numThreads; i++)
        {
            clientServiceThreads[i].join();
        }
    }

    std::unique_ptr<ServerCompletionQueue> cq_;
    DLL_AM::AsyncService service_;
    std::unique_ptr<Server> server_;
};

#endif
