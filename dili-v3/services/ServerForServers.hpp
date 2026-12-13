#ifndef DLL_AM_SERVER_FOR_SERVERS
#define DLL_AM_SERVER_FOR_SERVERS

#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <cstdlib>
#include "../../rpc/CompletionFailure.hpp"
#include "dll_am.grpc.pb.h"

#include "ServerService.hpp"

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerCompletionQueue;

using dll_am::DLL_AM_SERVER;

using std::string;
using std::thread;
using std::vector;


void HandleRpcServers(int threadId, DLL_AM_SERVER::AsyncService *service,
                ServerCompletionQueue *completionQueue, 
                DistributedServer* distributedServer)
{
  new CallDataDelegateInsert(service, completionQueue, distributedServer);
  new CallDataDelegateLookup(service, completionQueue, distributedServer);
  new CallDataDelegateRemove(service, completionQueue, distributedServer);
  new CallDataDelegateDelete(service, completionQueue, distributedServer);
  new CallDataDelegateNext(service, completionQueue, distributedServer);
  new CallDataMoveSH(service, completionQueue, distributedServer);
  new CallDataMoveItem(service, completionQueue, distributedServer);
  new CallDataMoveST(service, completionQueue, distributedServer);
  new CallDataSwitchServer(service, completionQueue, distributedServer);
  new CallDataSwitchPrevSubtailLeft(service, completionQueue, distributedServer);
  new CallDataRepInsertAfter(service, completionQueue, distributedServer);
  new CallDataRepDelete(service, completionQueue, distributedServer);
  new CallDataGetSize(service, completionQueue, distributedServer);
  new CallDataRegisterSublist(service, completionQueue, distributedServer);
  new CallDataRegisterMergedSublist(service, completionQueue, distributedServer);

  void *tag;
  bool ok;
  while (completionQueue->Next(&tag, &ok)) {
    auto* call = static_cast<CallDataBase*>(tag);
    if (!ok) {
      LogCompletionFailure("peer", call->Peer(), call->RpcName());
      std::_Exit(EXIT_FAILURE);
    }
    call->Proceed();
  }
  LOG(ERROR) << "Inter-server completion queue closed";
  std::_Exit(EXIT_FAILURE);
}

class ServerForServers final
{
public:
    ~ServerForServers()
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
        cout << "Server is listening for servers on " << server_address << endl;

        // Proceed to the server's main loop.

        vector<thread> clientServiceThreads;
        // HandleRpcs();

        for (int i = 0; i < numThreads; i++)
        {
            clientServiceThreads.push_back(
                thread(HandleRpcServers, i, &service_, cq_.get(), distributedServer));
        }


        for (int i = 0; i < numThreads; i++)
        {
            clientServiceThreads[i].join();
        }

    }

    std::unique_ptr<ServerCompletionQueue> cq_;
    DLL_AM_SERVER::AsyncService service_;
    std::unique_ptr<Server> server_;
};

#endif
