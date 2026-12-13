#ifndef DLL_AM_CALL_DATA_CLIENT
#define DLL_AM_CALL_DATA_CLIENT

#ifdef DILI_TEST_BARRIER
#include "../../sol-libcds/tests/rpc_test_barrier.hpp"
#endif

#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "dll_am.grpc.pb.h"

using grpc::ServerAsyncResponseWriter;
using grpc::ServerCompletionQueue;
using grpc::ServerContext;
using grpc::Status;

using dll_am::DLL_AM;
using dll_am::InsertRequest;
using dll_am::InsertResponse;
using dll_am::LookupRequest;
using dll_am::LookupResponse;
using dll_am::RemoveRequest;
using dll_am::RemoveResponse;
using dll_am::NextRequest;
using dll_am::NextResponse;

using std::cout;
using std::endl;
using std::vector;

/// @param num number to convert to hex
/// @return A string in hex
std::string to_dll_string(int64_t num)
{
  std::ostringstream oss;
  oss << "0x" << std::hex << num;
  return oss.str();
}


class CallDataBase
{
protected:
    virtual void WaitForRequest() = 0;
    virtual void HandleRequest() = 0;
public:
    virtual void Proceed() = 0;
    virtual ~CallDataBase() = default;
    virtual std::string Peer() const = 0;
    virtual const char* RpcName() const = 0;
};

template < class RequestType, class ResponseType, class AsyncServiceType>
class CallDataT : public CallDataBase
{
protected:
    enum CallStatus { CREATE, PROCESS, FINISH };
    CallStatus status_;
    const char* rpcName_;

    AsyncServiceType* service_;
    ServerCompletionQueue* completionQueue_;
    RequestType request_;
    ResponseType response_;
    ServerAsyncResponseWriter<ResponseType> responder_;
    ServerContext serverContext_;
    DistributedServer* distributedServer_;

    // When we handle a request of this type, we need to tell
    // the completion queue to wait for new requests of the same type.
    virtual void AddNextToCompletionQueue() = 0;
    public:
    CallDataT(AsyncServiceType* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer, const char* rpcName) :
        status_(CREATE),
        rpcName_(rpcName),
        service_(service),
        completionQueue_(completionQueue),
        responder_(&serverContext_),
        distributedServer_(distributedServer) {
    }
public:
    std::string Peer() const override { return serverContext_.peer(); }
    const char* RpcName() const override { return rpcName_; }

    void Proceed() override
    {
        if (status_ == CREATE)
        {
            status_ = PROCESS;
            WaitForRequest();
        }
        else if (status_ == PROCESS)
        {
            AddNextToCompletionQueue();
            // cout << "Operation is from this URI: " << serverContext_.peer() << endl;
            HandleRequest();
            status_ = FINISH;
#ifdef DILI_TEST_BARRIER
            RpcTestBarrier();
#endif
            responder_.Finish(response_, Status::OK, static_cast<CallDataBase*>(this));
        }
        else
        {
            delete this;
        }
    }
};

class CallDataInsert : CallDataT<InsertRequest, InsertResponse, DLL_AM::AsyncService>
{
public:
    CallDataInsert(DLL_AM::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "Insert")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataInsert(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestInsert(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int64_t key = request_.key();

        // library call
        OPN_RESPONSE result = (distributedServer_->GetDistributedList()->Insert(so(key))); // D4

        #ifdef DLL_DEBUG
            cout << "Operation is Insert(" << key << ") result: " 
                << to_dll_string(result) << endl;
        #endif
        response_.set_result(result);
    }
};

class CallDataNext : CallDataT<NextRequest, NextResponse, DLL_AM::AsyncService>
{
public:
    CallDataNext(DLL_AM::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "Next")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataNext(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestNext(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int64_t prev = request_.prev();

        // call library here
        // TODO: *sigh* optimisation point
        int64_t node = distributedServer_->GetDistributedList()->Next(prev);
        // uint64_t node = prev*10;

        #ifdef DLL_DEBUG
            cout << "Operation is Next(" << to_dll_string(prev) << ") node is : " 
                << to_dll_string(node) << endl; 
        #endif
        
        response_.set_node(node);
    }
};

class CallDataRemove : CallDataT<RemoveRequest, RemoveResponse, DLL_AM::AsyncService>
{
public:
    CallDataRemove(DLL_AM::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "Remove")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataRemove(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestRemove(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int64_t key = request_.key();

        // call library here
        OPN_RESPONSE result = distributedServer_->GetDistributedList()->Remove(so(key)); // D4
        #ifdef DLL_DEBUG
            cout << "Operation is Remove(" << to_dll_string(key) << ") result: " << result << endl;
        #endif
        response_.set_result(result);
    }
};

class CallDataLookup : CallDataT<LookupRequest, LookupResponse, DLL_AM::AsyncService>
{
public:
    CallDataLookup(DLL_AM::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "Lookup")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataLookup(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestLookup(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int64_t key = request_.key();

        // call library here
        OPN_RESPONSE result = distributedServer_->GetDistributedList()->Lookup(so(key)); // D4
        #ifdef DLL_DEBUG
            cout << "Operation is Lookup(" << key << ") result is : " << result;
        #endif
        response_.set_result(result);
    }
};

#endif
