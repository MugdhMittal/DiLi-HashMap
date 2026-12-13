#ifndef DLL_AM_CALL_DATA_SERVER
#define DLL_AM_CALL_DATA_SERVER

#include <grpc/support/log.h>
#include <grpcpp/grpcpp.h>

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "dll_am.grpc.pb.h"

#include "ClientService.hpp"
using grpc::ServerAsyncResponseWriter;
using grpc::ServerCompletionQueue;
using grpc::ServerContext;
using grpc::Status;

using dll_am::DLL_AM_SERVER;
using dll_am::DelegateInsertRequest;
using dll_am::InsertResponse;
using dll_am::DelegateLookupRequest;
using dll_am::LookupResponse;
using dll_am::DelegateRemoveRequest;
using dll_am::RemoveResponse;
using dll_am::DelegateDeleteRequest;
using dll_am::DelegateNextRequest;
using dll_am::NextResponse;
using dll_am::MoveItemRequest;
using dll_am::MoveItemResponse;
using dll_am::MoveSHRequest;
using dll_am::MoveSHResponse;
using dll_am::MoveSTRequest;
using dll_am::MoveSTResponse;
using dll_am::SwitchRequest;
using dll_am::SwitchResponse;
using dll_am::SwitchPrevSubtailLeftRequest;
using dll_am::SwitchPrevSubtailLeftResponse;
using dll_am::GetSizeRequest;
using dll_am::GetSizeResponse;
using dll_am::RegisterRequest;
using dll_am::RegisterResponse;
using dll_am::RegisterMergedRequest;
using dll_am::RegisterMergedResponse;

using std::cout;
using std::endl;
using std::vector;

using ItemRef = Item<uint64_t>*;
// DiLi-SO: every key field carries the so-key, bit-cast with (int64_t)k and (uint64_t)v (Section 8)


class CallDataDelegateInsert : CallDataT<DelegateInsertRequest, InsertResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataDelegateInsert(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "DelegateInsert")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataDelegateInsert(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestDelegateInsert(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t key = (uint64_t) request_.key();
        uint64_t subhead = request_.subhead();
        // call insert(key) here
        OPN_RESPONSE result = distributedServer_->GetDistributedList()->Insert(
            key, (ItemRef) subhead);

        // uint64_t node = key*10;
        #ifdef DLL_DEBUG
            cout << "Operation is DelegateInsert(" << key << ") result: "
                << to_dll_string(result) << endl;
        #endif
        response_.set_result(result);
    }
};

class CallDataDelegateNext : CallDataT<DelegateNextRequest, NextResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataDelegateNext(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "DelegateNext")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataDelegateNext(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestDelegateNext(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t prev = (uint64_t) request_.prev();
        uint64_t subhead = request_.subhead();
        // call library here
        int64_t node = distributedServer_->GetDistributedList()->Next(prev, (ItemRef) subhead);
        // uint64_t node = prev*10;

        #ifdef DLL_DEBUG
            cout << "Operation is DelegateNext(" << to_dll_string(prev) << ") node is : " << to_dll_string(node) << endl; 
        #endif

        response_.set_node(node);
    }
};

class CallDataDelegateRemove : CallDataT<DelegateRemoveRequest, RemoveResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataDelegateRemove(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "DelegateRemove")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataDelegateRemove(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestDelegateRemove(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t key = (uint64_t) request_.key();
        uint64_t subhead = request_.subhead();

        // call library here
        OPN_RESPONSE result = distributedServer_->GetDistributedList()->Remove(
            key, (ItemRef) subhead);
        #ifdef DLL_DEBUG
            cout << "Operation is DelegateRemove(" << to_dll_string(key) << ") result: " << result << endl;
        #endif

        response_.set_result(result);
    }
};

class CallDataDelegateDelete : CallDataT<DelegateDeleteRequest, RemoveResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataDelegateDelete(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "DelegateDelete")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataDelegateDelete(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestDelegateDelete(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t key = (uint64_t) request_.key();
        uint64_t node = request_.node();

        // call library here
        OPN_RESPONSE result = distributedServer_->GetDistributedList()->Delete(
            (ItemRef) node, key);
        #ifdef DLL_DEBUG
            cout << "Operation is DelegateRemove(" << to_dll_string(key) << ") result: " << result << endl;
        #endif

        response_.set_result(result);
    }
};

class CallDataDelegateLookup : CallDataT<DelegateLookupRequest, LookupResponse, DLL_AM_SERVER::AsyncService>
{
private:
    // std::unordered_map<Item<uint64_t>*, RegistryValues<uint64_t>>* registry_;

public:
    CallDataDelegateLookup(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "DelegateLookup")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataDelegateLookup(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestDelegateLookup(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t key = (uint64_t) request_.key();
        uint64_t subhead = request_.subhead();

        // call library here
        // vector<uint64_t> nodes = {key*10, subhead*10};
        OPN_RESPONSE result = distributedServer_->GetDistributedList()->Lookup(
            key, (ItemRef) subhead);

        #ifdef DLL_DEBUG
            cout << "Operation is DelegateLookup(" << to_dll_string(key) << ") result: "
                << result << endl;
        #endif

        response_.set_result(result);
    }
};

class CallDataMoveItem : CallDataT<MoveItemRequest, MoveItemResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataMoveItem(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "MoveItem")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataMoveItem(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestMoveItem(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t key = (uint64_t) request_.key();
        uint64_t remotePrev = request_.prevnewlocation();
        int itemSid = request_.itemsid();
        uint64_t itemTs = request_.itemts();
        bool isMarked = request_.ismarked();
        Kind kind = (Kind) request_.kind(); // D8

        uint64_t newLocation = (uint64_t)(distributedServer_->GetDistributedList()->MoveReceive(
            (ItemRef) remotePrev, key, isMarked, itemSid, itemTs, kind));
 
        #ifdef DLL_DEBUG
            cout << "Operation is MoveItem(" << key << ", " << to_dll_string(remotePrev) << ","
                << itemSid << ", " << itemTs << ", " << isMarked
                << ") and new location is: " <<std::boolalpha << to_dll_string(newLocation) << endl; 
        #endif
        
        response_.set_newlocation(newLocation);
    }
};

class CallDataMoveSH : CallDataT<MoveSHRequest, MoveSHResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataMoveSH(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "MoveSH")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataMoveSH(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestMoveSH(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        int itemSid = request_.itemsid();
        uint64_t itemTs = request_.itemts();
        uint64_t keyMax = (uint64_t) request_.keymax();
        uint64_t listSize = request_.listsize();

        uint64_t newLocation = (uint64_t)(distributedServer_->GetDistributedList()->MoveSHReceive(
            itemSid, itemTs, keyMax, listSize));

        #if DLL_DEBUG
            cout << "Operation is MoveSH(" << itemSid << ", " << itemTs 
            << ", " << keyMax << ", " << listSize 
                << ") and new location is: " << to_dll_string(newLocation) << endl; 
        #endif
        
        response_.set_newlocation(newLocation);
    }
};

class CallDataMoveST : CallDataT<MoveSTRequest, MoveSTResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataMoveST(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "MoveST")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataMoveST(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestMoveST(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t key = (uint64_t) request_.key();
        uint64_t remotePrev = request_.prevnewlocation();
        int itemSid = request_.itemsid();
        uint64_t itemTs = request_.itemts();
        bool isMarked = request_.ismarked();
        uint64_t STNext = request_.stnext();

        uint64_t newLocation = (uint64_t)(distributedServer_->GetDistributedList()->MoveSubTailReceive(
            (ItemRef) remotePrev, key, isMarked, itemSid, itemTs, (ItemRef) STNext));

        #if DLL_DEBUG
            cout << "Operation is MoveST(" << key << ", " << to_dll_string(remotePrev) 
                << ", " << isMarked << ", " << to_dll_string(STNext) 
                << ") and new location is: " << to_dll_string(newLocation) << endl; 
        #endif
        
        response_.set_newlocation(newLocation);
    }
};


class CallDataSwitchServer : CallDataT<SwitchRequest, SwitchResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataSwitchServer(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "SwitchServer")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataSwitchServer(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestSwitchServer(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t newSH = request_.newsh();
        uint64_t key_max = (uint64_t) request_.key_max();
        // call library here
        bool success = distributedServer_->GetDistributedList()->SwitchReceive(key_max, (ItemRef) newSH);
        // bool success = true;
        #ifdef DLL_DEBUG
            cout << "Operation is SwitchServer(" << key_max << "," << to_dll_string(newSH)
                <<  ") and success is : " 
                << to_dll_string(success) << std::boolalpha << endl;
        #endif
        
        response_.set_success(success);
    }
};

class CallDataSwitchPrevSubtailLeft : CallDataT<SwitchPrevSubtailLeftRequest, SwitchPrevSubtailLeftResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataSwitchPrevSubtailLeft(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue, DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "SwitchPrevSubtailLeft")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataSwitchPrevSubtailLeft(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestSwitchPrevSubtailLeft(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t newSH = request_.newsh();
        uint64_t key_min = (uint64_t) request_.key_min();

        // call library here
        // prevST.next = newSubhead
        uint64_t latestSH = (uint64_t)distributedServer_->GetDistributedList()->switchPrevSTNext(key_min, (ItemRef) newSH);
        // bool success = true;
        #ifdef DLL_DEBUG
            cout << "Operation is SwitchPrevSubtailLeft(" << key_min << ", "
                << to_dll_string(newSH) <<  ") and newSH is : " <<  to_dll_string(newSH) << endl;
        #endif
        
        response_.set_latestsh(latestSH);
    }
};


class CallDataRepInsertAfter : CallDataT<RepInsertAfterRequest, RepInsertAfterResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataRepInsertAfter(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue, DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "RepInsertAfter")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataRepInsertAfter(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestRepInsertAfter(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t prevTs = request_.prevts();
        int prevSid = request_.prevsid();
        uint64_t prevNewLocation = request_.prevnewlocation();
        uint64_t itemTs = request_.itemts();
        int itemSid = request_.itemsid();
        uint64_t itemOldLocation = request_.itemoldlocation();
        uint64_t key = (uint64_t) request_.key();
        Kind kind = (Kind) request_.kind(); // D8
        
        // #ifdef DLL_DEBUG
        //     cout << "Received Operation ReplicateInsertAfter(" << prevTs << ", " << prevSid << ", "
        //         << to_dll_string(prevNewLocation) << ", " << itemTs << ", " << itemSid << ", "
        //         << to_dll_string(itemOldLocation) << ", " << key <<  ") " << endl;
        // #endif

        uint64_t newLocation = (uint64_t) distributedServer_->GetDistributedList()->ReplicateInsertAfterReceive(
            (ItemRef) prevNewLocation, key, prevSid, prevTs, itemSid, itemTs, kind);
        #ifdef DLL_DEBUG
            cout << "Operation is ReplicateInsertAfter(" << prevTs << ", " << prevSid << ", "
                << to_dll_string(prevNewLocation) << ", " << itemTs << ", " << itemSid << ", "
                << to_dll_string(itemOldLocation) << ", " << key <<  ") and oldLoc, Newloc is : "
                << itemOldLocation << ", " << newLocation << endl;
        #endif
        
        response_.set_oldlocation(itemOldLocation); // C8: the source needs the ITEM's old location
        response_.set_newlocation(newLocation);
    }
};

class CallDataRepDelete : CallDataT<RepDeleteRequest, RepDeleteResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataRepDelete(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue, DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "RepDelete")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataRepDelete(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestRepDelete(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        uint64_t prevNewLocation = request_.prevnewlocation();
        uint64_t itemTs = request_.itemts();
        int itemSid = request_.itemsid();
        uint64_t itemOldLocation = request_.itemoldlocation();

        // #ifdef DLL_DEBUG
        // cout << "Received Operation ReplicateDelete("
        //     << to_dll_string(prevNewLocation) << ", " << itemTs << ", " << itemSid << ", "
        //     << to_dll_string(itemOldLocation) <<  ") " << endl;
        // #endif
        
        distributedServer_->GetDistributedList()->ReplicateDeleteReceive(
            (ItemRef) prevNewLocation, itemSid, itemTs);
        
        #ifdef DLL_DEBUG
            cout << "Operation is ReplicateDelete(" << to_dll_string(prevNewLocation) << ", "
                << itemTs << ", " << itemSid << ", " << to_dll_string(itemOldLocation) 
                << ") and oldLocation is : " << itemOldLocation << endl;
        #endif
        
        response_.set_oldlocation(itemOldLocation); // C8
        response_.set_frommove(request_.frommove()); // FIX-R3: echoed so the source's reply handler can tell MoveNext's RepDelete
    }
};


class CallDataGetSize : CallDataT<GetSizeRequest, GetSizeResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataGetSize(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "GetSize")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataGetSize(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestGetSize(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        //  #if DLL_DEBUG
        //  cout << "Received Operation is GetSize(" 
        //  << ") " << endl;
        // #endif
        // call library here
        uint64_t listSize = distributedServer_->GetDistributedList()->GetSize();

        #if DLL_DEBUG
            cout << "Operation is GetSize(" 
                << ") and list size is : " << listSize<< endl;
        #endif
        
        response_.set_listsize(listSize);
    }
};

class CallDataRegisterSublist : CallDataT<RegisterRequest, RegisterResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataRegisterSublist(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "RegisterSublist")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataRegisterSublist(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestRegisterSublist(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        // call library here
        uint64_t key_min = (uint64_t) request_.keymin();
        uint64_t subhead = request_.subhead();
        int depth = request_.depth();
        bool isInit = request_.isinit();

        bool success = distributedServer_->GetDistributedList()->RegisterSublist(
            key_min, (ItemRef) subhead, depth, isInit);

        #if DLL_DEBUG
            cout << "Operation is RegisterSublist(" << key_min << ", " 
                << to_dll_string(subhead) << ") and success is : " << success << endl;
        #endif

        response_.set_success(success);
    }
};
class CallDataRegisterMergedSublist : CallDataT<RegisterMergedRequest, RegisterMergedResponse, DLL_AM_SERVER::AsyncService>
{
public:
    CallDataRegisterMergedSublist(DLL_AM_SERVER::AsyncService* service, ServerCompletionQueue* completionQueue,
        DistributedServer* distributedServer) : 
        CallDataT(service, completionQueue, distributedServer, "RegisterMergedSublist")
    {
        Proceed();
    }
protected:
    virtual void AddNextToCompletionQueue() override
    {
        new CallDataRegisterMergedSublist(service_, completionQueue_, distributedServer_);
    }
    virtual void WaitForRequest() override
    {
        service_->RequestRegisterMergedSublist(&serverContext_, &request_,
            &responder_, completionQueue_, completionQueue_, static_cast<CallDataBase*>(this));
    }
    virtual void HandleRequest() override
    {
        // call library here
        uint64_t boundary = (uint64_t) request_.boundary();
        uint64_t mergedMax = (uint64_t) request_.mergedmax();

        bool success = distributedServer_->GetDistributedList()->RegisterMergedSublist(
            boundary, mergedMax);

        #if DLL_DEBUG
            cout << "Operation is RegisterMergedSublist(" << boundary << ", "
                << mergedMax << ") and success is : " << success << endl;
        #endif

        response_.set_success(success);
    }
};
#endif
