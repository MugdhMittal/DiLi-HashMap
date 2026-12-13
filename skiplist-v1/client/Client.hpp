#ifndef HLL_CLIENT
#define HLL_CLIENT

#include "../../rpc/ClientOptions.hpp"
#include "hll.grpc.pb.h"
#include <iostream>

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

using std::endl;
using std::cout;

class HLLClient {
 public:
  HLLClient(std::string target_address,
               std::chrono::milliseconds timeout = defaultRpcTimeout)
      : timeout_(timeout), stub_(HLL::NewStub(
        grpc::CreateChannel(target_address,
                          // Indicate when channel is not authenticated
                          grpc::InsecureChannelCredentials()))) {}

  // Assembles client payload, sends it to the server, and returns its response
  bool insert(int key, RpcOutcome* outcome = nullptr) {
    // Data to be sent to server
    InsertRequest request;
    request.set_key(key);

    // Container for server response
    InsertResponse response;

    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    // Actual Remote Procedure Call
    Status status = stub_->Insert(&context, request, &response);

    // Returns results based on RPC status
    if (RecordRpcStatus(status, outcome)) {
      return response.success();
    } else {
      cout << "Failed with code: " << status.error_code() << ": " << status.error_message() << endl;
      return false;
    }
  }

  bool remove(int key, RpcOutcome* outcome = nullptr) {
    // Data to be sent to server
    RemoveRequest request;
    request.set_key(key);

    // Container for server response
    RemoveResponse response;

    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    // Actual Remote Procedure Call
    Status status = stub_->Remove(&context, request, &response);

    // Returns results based on RPC status
    if (RecordRpcStatus(status, outcome)) {
      return response.success();
    } else {
      cout << status.error_code() << ": " << status.error_message()
                << endl;
      return false;
    }
  }

  bool find(int key, RpcOutcome* outcome = nullptr) {
    // Data to be sent to server
    FindRequest request;
    request.set_key(key);

    // Container for server response
    FindResponse response;

    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    // Actual Remote Procedure Call
    Status status = stub_->Find(&context, request, &response);

    // Returns results based on RPC status
    if (RecordRpcStatus(status, outcome)) {
      return response.success();
    } else {
      std::cout << status.error_code() << ": " << status.error_message()
                << std::endl;
      return false;
    }

  }

 private:
  std::chrono::milliseconds timeout_;
  std::unique_ptr<HLL::Stub> stub_;
};

#endif