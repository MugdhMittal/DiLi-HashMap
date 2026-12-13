#ifndef HLL_CLIENT
#define HLL_CLIENT

#include "../../rpc/ClientOptions.hpp"
#include "hll.grpc.pb.h"
#include <cstdint>
#include <iostream>
#include <vector>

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

  bool dumpKeysPage(int64_t cursor, bool hasCursor, int32_t pageSize,
                    std::vector<int64_t>& out, int64_t& nextCursor, bool& hasMore,
                    RpcOutcome* outcome = nullptr) {
    hll::DumpKeysRequest request;
    request.set_cursor(cursor);
    request.set_has_cursor(hasCursor);
    request.set_page_size(pageSize);

    hll::DumpKeysResponse response;
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    Status status = stub_->DumpKeys(&context, request, &response);
    if (RecordRpcStatus(status, outcome)) {
      out.assign(response.keys().begin(), response.keys().end());
      nextCursor = response.next_cursor();
      hasMore = response.has_more();
      return true;
    }
    return false;
  }

  bool bulkInsert(const std::vector<int64_t>& keys, int64_t& inserted,
                  RpcOutcome* outcome = nullptr) {
    hll::BulkKeysRequest request;
    for (int64_t k : keys) request.add_keys(k);
    hll::BulkKeysResponse response;
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    Status status = stub_->BulkInsert(&context, request, &response);
    if (RecordRpcStatus(status, outcome)) {
      inserted = response.count();
      return true;
    }
    return false;
  }

  bool bulkRemove(const std::vector<int64_t>& keys, int64_t& removed,
                  RpcOutcome* outcome = nullptr) {
    hll::BulkKeysRequest request;
    for (int64_t k : keys) request.add_keys(k);
    hll::BulkKeysResponse response;
    ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout_);

    Status status = stub_->BulkRemove(&context, request, &response);
    if (RecordRpcStatus(status, outcome)) {
      removed = response.count();
      return true;
    }
    return false;
  }

 private:
  std::chrono::milliseconds timeout_;
  std::unique_ptr<HLL::Stub> stub_;
};

#endif