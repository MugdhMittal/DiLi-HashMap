#ifndef HLL_CALL_DATA
#define HLL_CALL_DATA

#ifdef DILI_TEST_BARRIER
#include "../../../sol-libcds/tests/rpc_test_barrier.hpp"
#endif

#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>

#include "../../SkipList.hpp"

#include "hll.grpc.pb.h"

using grpc::ServerAsyncResponseWriter;
using grpc::ServerCompletionQueue;
using grpc::ServerContext;
using grpc::Status;

using hll::HLL;
using hll::InsertRequest;
using hll::InsertResponse;
using hll::FindRequest;
using hll::FindResponse;
using hll::RemoveRequest;
using hll::RemoveResponse;

using std::cout;
using std::endl;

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

template < class RequestType, class ResponseType>
class CallDataT : public CallDataBase
{
protected:
    enum CallStatus { CREATE, PROCESS, FINISH };
    CallStatus status_;
    const char* rpcName_;

    HLL::AsyncService* service_;
    HarrisList<int64_t>* harrisList_;
    ServerCompletionQueue* completionQueue_;
    RequestType request_;
    ResponseType response_;
    ServerAsyncResponseWriter<ResponseType> responder_;
    ServerContext serverContext_;

    // When we handle a request of this type, we need to tell
    // the completion queue to wait for new requests of the same type.
    virtual void AddNextToCompletionQueue() = 0;
    public:
    CallDataT(HLL::AsyncService* service, ServerCompletionQueue* completionQueue, HarrisList<int64_t>* harrisList, const char* rpcName) :
        status_(CREATE),
        rpcName_(rpcName),
        service_(service),
        completionQueue_(completionQueue),
        responder_(&serverContext_),
        harrisList_(harrisList) {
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

class CallDataInsert : CallDataT<InsertRequest, InsertResponse>
{
public:
    CallDataInsert(HLL::AsyncService* service, ServerCompletionQueue* completionQueue, HarrisList<int64_t>* harrisList) : 
    CallDataT(service, completionQueue, harrisList, "Insert")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataInsert(service_, completionQueue_, harrisList_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestInsert(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int key = request_.key();
        bool success = harrisList_->insert(key);
        #ifdef DLL_DEBUG
            cout << "Operation is Insert(" << key << ") success: " << success << endl;
        #endif
        response_.set_success(success);
    }
};

class CallDataFind : CallDataT<FindRequest, FindResponse>
{
public:
    CallDataFind(HLL::AsyncService* service, ServerCompletionQueue* completionQueue, HarrisList<int64_t>* harrisList) : 
        CallDataT(service, completionQueue, harrisList, "Find")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataFind(service_, completionQueue_, harrisList_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestFind(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int key = request_.key();
        bool success = harrisList_->find(key);
        #ifdef DLL_DEBUG
            cout << "Operation is Find(" << key << ") success: " << success << endl;
        #endif
        
        response_.set_success(success);
    }
};

class CallDataRemove : CallDataT<RemoveRequest, RemoveResponse>
{
public:
    CallDataRemove(HLL::AsyncService* service, ServerCompletionQueue* completionQueue, HarrisList<int64_t>* harrisList) : 
        CallDataT(service, completionQueue, harrisList, "Remove")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataRemove(service_, completionQueue_, harrisList_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestRemove(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int key = request_.key();
        bool success = harrisList_->remove(key);
        #ifdef DLL_DEBUG
            cout << "Operation is Remove(" << key << ") success: " << success << endl;
        #endif

        response_.set_success(success);
    }
};

#endif
