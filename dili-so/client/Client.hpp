#ifndef DLL_AM_CLIENT
#define DLL_AM_CLIENT

#include "../../rpc/ClientOptions.hpp"
#include "dll_am.grpc.pb.h"
#include <iostream>
#include <vector>

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;

using dll_am::InsertRequest;
using dll_am::InsertResponse;
using dll_am::RemoveRequest;
using dll_am::RemoveResponse;
using dll_am::LookupRequest;
using dll_am::LookupResponse;
using dll_am::NextRequest;
using dll_am::NextResponse;
using dll_am::DLL_AM;
using dll_am::OPN_RESPONSE;
using dll_am::OPN_RESPONSE;
using dll_am::OPN_RESPONSE_UNSPECIFIED;
using dll_am::OPN_RESPONSE_SUCCESS;
using dll_am::OPN_RESPONSE_FAILED;
using dll_am::OPN_RESPONSE_NOT_APPLICABLE;


using std::endl;
using std::cout;
using std::vector;
using google::protobuf::RepeatedField;

class DLL_AMClient {
 public:
  DLL_AMClient(std::string target_address,
               std::chrono::milliseconds timeout = defaultRpcTimeout)
      : timeout_(timeout), stub_(DLL_AM::NewStub(
        grpc::CreateChannel(target_address,
                          // Indicate when channel is not authenticated
                          grpc::InsecureChannelCredentials()))) {}

  // Assembles client payload, sends it to the server, and returns its response
  enum OPN_RESPONSE insert(int64_t key, RpcOutcome* outcome = nullptr) {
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
      return response.result();
    } else {
      cout << "Failed with code: " << status.error_code() << ": " << status.error_message() << endl;
      return OPN_RESPONSE_NOT_APPLICABLE;
    }
  }

  enum OPN_RESPONSE remove(int64_t key, RpcOutcome* outcome = nullptr) {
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
      return response.result();
    } else {
      cout << status.error_code() << ": " << status.error_message()
                << endl;
      return OPN_RESPONSE_NOT_APPLICABLE;
    }
  }

  int64_t next(int64_t key, RpcOutcome* outcome = nullptr) {
    // Data to be sent to server
    NextRequest request;
    request.set_prev(key);
    // Container for server response
    NextResponse response;

    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    // Actual Remote Procedure Call
    Status status = stub_->Next(&context, request, &response);

    // Returns results based on RPC status
    if (RecordRpcStatus(status, outcome)) {
      return response.node();
    } else {
      cout << status.error_code() << ": " << status.error_message()
                << endl;
      return 0;
    }
  }

  enum OPN_RESPONSE lookup(int64_t key, RpcOutcome* outcome = nullptr) {
    // Data to be sent to server
    LookupRequest request;
    request.set_key(key);

    // Container for server response
    LookupResponse response;

    // Context can be used to send meta data to server or modify RPC behaviour
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    // Actual Remote Procedure Call
    Status status = stub_->Lookup(&context, request, &response);

    // Returns results based on RPC status
    if (RecordRpcStatus(status, outcome)) {
      return response.result();
    } else {
      std::cout << status.error_code() << ": " << status.error_message()
                << std::endl;
      return OPN_RESPONSE_NOT_APPLICABLE;
    }

  }

 private:
  std::chrono::milliseconds timeout_;
  std::unique_ptr<DLL_AM::Stub> stub_;
};

#endif
