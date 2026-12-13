#include <grpcpp/grpcpp.h>
#include "hll.grpc.pb.h"

#include <iostream>

using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;

using hll::InsertRequest;
using hll::InsertResponse;
using hll::RemoveRequest;
using hll::RemoveResponse;
using hll::FindRequest;
using hll::FindResponse;
using hll::HLL;
using hll::HLLServer;
using hll::LoadBalanceRequest;
using hll::LoadBalanceResponse;

using std::cout;
using std::endl;


#include "../../SkipList.hpp"


class HLLService final : public HLL::Service {

  HarrisList<int64_t> harrisList = HarrisList<int64_t>();
  Status Insert(ServerContext* context, const InsertRequest* request,
                     InsertResponse* response) override {

    int key = request->key();
    bool success = harrisList.insert(key);
    #ifdef DLL_DEBUG
    cout << "Operation is Insert(" << key << ") success: " << success << endl;
    #endif

    response->set_success(success);
    return Status::OK;
  }

  Status Find(ServerContext* context, const FindRequest* request,
                     FindResponse* response) override {

    int key = request->key();
    bool success = harrisList.find(key);
    #ifdef DLL_DEBUG
    cout << "Operation is Find(" << key << ") success: " << success << endl; 
    #endif
    
    response->set_success(success);
    return Status::OK;
  }

  Status Remove(ServerContext* context, const RemoveRequest* request,
                    RemoveResponse* response) override {

  int key = request->key();
  bool success = harrisList.remove(key);
  #ifdef DLL_DEBUG
  cout << "Operation is Remove(" << key << ") success: " << success << endl;
  #endif

  response->set_success(success);
  return Status::OK;
}

};

class HLLServerService : public HLLServer::Service {
  Status LoadBalance(ServerContext* context, const LoadBalanceRequest* request,
                     LoadBalanceResponse* response) override {
    int req = request->request();
    #ifdef DLL_DEBUG
    cout << "Load Balance Request " <<  req << endl; 
    #endif

    response->set_response(req*10);
    return Status::OK;
  }
};

class HLLServerServiceClient {
  public:
  HLLServerServiceClient(std::shared_ptr<Channel> channel)
      : stub_(HLLServer::NewStub(channel)) {}

  int loadBalance(int req) {
    // Data to be sent to server
    LoadBalanceRequest request;
    request.set_request(req);

    // Container for server response
    LoadBalanceResponse response;

    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;

    // Actual Remote Procedure Call
    Status status = stub_->LoadBalance(&context, request, &response);

    // Returns results based on RPC status
    if (status.ok()) {
      return response.response();
    } else {
      #ifdef DLL_DEBUG
      cout << status.error_code() << ": " << status.error_message()
                << endl;
      #endif
      return -1;
    }

  }

  private:
    std::unique_ptr<HLLServer::Stub> stub_;
};

