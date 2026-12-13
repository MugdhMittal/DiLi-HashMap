#ifndef DLL_AM_SERVER_AS_CLIENT_HPP
#define DLL_AM_SERVER_AS_CLIENT_HPP

#include <grpcpp/grpcpp.h>
#include "absl/log/log.h"
#include "dll_am.grpc.pb.h"
#include <iostream>
#include <functional>
#include <vector>
#include "../ItemsSorted.hpp"
#include "../../rpc/CompletionFailure.hpp"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;

using dll_am::DLL_AM_SERVER;
using dll_am::DelegateInsertRequest;
using dll_am::InsertResponse;
using dll_am::DelegateLookupRequest;
using dll_am::LookupResponse;
using dll_am::MoveItemRequest;
using dll_am::MoveItemResponse;
using dll_am::DelegateNextRequest;
using dll_am::NextResponse;
using dll_am::DelegateRemoveRequest;
using dll_am::RemoveResponse;
using dll_am::DelegateDeleteRequest;
using dll_am::SwitchRequest;
using dll_am::SwitchResponse;
using dll_am::SwitchPrevSubtailLeftRequest;
using dll_am::SwitchPrevSubtailLeftResponse;
using dll_am::MoveSHRequest;
using dll_am::MoveSHResponse;
using dll_am::MoveSTRequest;
using dll_am::MoveSTResponse;
using dll_am::RepInsertAfterRequest;
using dll_am::RepInsertAfterResponse;
using dll_am::RepDeleteRequest;
using dll_am::RepDeleteResponse;
using dll_am::GetSizeRequest;
using dll_am::GetSizeResponse;
using dll_am::RegisterRequest;
using dll_am::RegisterResponse;
using dll_am::RegisterMergedRequest;
using dll_am::RegisterMergedResponse;
using dll_am::OPN_RESPONSE;
using dll_am::OPN_RESPONSE;
using dll_am::OPN_RESPONSE_UNSPECIFIED;
using dll_am::OPN_RESPONSE_SUCCESS;
using dll_am::OPN_RESPONSE_FAILED;
using dll_am::OPN_RESPONSE_NOT_APPLICABLE;

using google::protobuf::RepeatedField;
using std::cout;
using std::endl;
using std::vector;

std::atomic<uint64_t> replicationCount = 0;


/// @brief InsertReplayResponseRecv: source server, async reply. Alg. 2 lines 269-271
static void ReplayReceiveInsertAfter(uint64_t oldLoc, uint64_t newLoc)
{
    Item<uint64_t>* item = getProperItemAddress((Item<uint64_t>*) oldLoc);
    item->newLocation.store((Item<uint64_t>*) newLoc);
    // cout << "Replay is on location " << (uint64_t)item << endl;
    replicationCount.fetch_add(1);
    item->endCount.load()->fetch_add(1);
}

/// @brief RemoveReplayResponseRecv: source server, async reply. Alg. 2 lines 272-273
static void ReplayReceiveDelete(uint64_t oldLoc, bool fromMove)
{
    Item<uint64_t>* item = getProperItemAddress((Item<uint64_t>*) oldLoc);
    // cout << "Replay is on location " << (uint64_t)item << endl;
    replicationCount.fetch_add(1);
    if (!fromMove) // FIX-R3: MoveNext's RepDelete has no matching start count; the Delete already balanced its own pair
        item->endCount.load()->fetch_add(1);
}

/// @param num number to convert to hex
/// @return A string in hex
std::string to_dll_string_temp(int64_t num)
{
  std::ostringstream oss;
  oss << "0x" << std::hex << num;
  return oss.str();
}

class DLL_AM_SERVERClient
{
public:
    DLL_AM_SERVERClient(std::string target_address)
        : targetAddress_(target_address), stub_(DLL_AM_SERVER::NewStub(
              grpc::CreateChannel(target_address,
                                  // Indicate when channel is not authenticated
                                  grpc::InsecureChannelCredentials())))
    {
    }

    // Assembles client payload, sends it to the server, and returns its response
    enum OPN_RESPONSE delegateInsert(int64_t key, uint64_t subhead)
    {
        // Data to be sent to server
        DelegateInsertRequest request;
        request.set_key(key);
        request.set_subhead(subhead);

        // Container for server response
        InsertResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->DelegateInsert(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            delegationCount++;
            return response.result();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC DelegateInsert peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return OPN_RESPONSE_NOT_APPLICABLE;
        }
    }

    enum OPN_RESPONSE delegateRemove(int64_t node, uint64_t subhead)
    {
        // Data to be sent to server
        DelegateRemoveRequest request;
        request.set_key(node);
        request.set_subhead(subhead);

        // Container for server response
        RemoveResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->DelegateRemove(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            delegationCount++;
            return response.result();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC DelegateRemove peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return OPN_RESPONSE_NOT_APPLICABLE;
        }
    }

    enum OPN_RESPONSE delegateDelete(int64_t key, uint64_t node)
    {
        // Data to be sent to server
        DelegateDeleteRequest request;
        request.set_key(key);
        request.set_node(node);

        // Container for server response
        RemoveResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->DelegateDelete(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            delegationCount++;
            return response.result();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC DelegateDelete peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return OPN_RESPONSE_NOT_APPLICABLE;
        }
    }

    uint64_t delegateNext(int64_t prev, uint64_t subhead)
    {
        // Data to be sent to server
        DelegateNextRequest request;
        request.set_prev(prev);
        request.set_subhead(subhead);

        // Container for server response
        NextResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->DelegateNext(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            delegationCount++;
            return response.node();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC DelegateNext peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return 0;
        }
    }

    enum OPN_RESPONSE delegateLookup(int64_t key, uint64_t subhead)
    {
        // Data to be sent to server
        DelegateLookupRequest request;
        request.set_key(key);
        request.set_subhead(subhead);

        // Container for server response
        LookupResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->DelegateLookup(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            delegationCount++;
            return response.result();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC DelegateLookup peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return OPN_RESPONSE_NOT_APPLICABLE;
        }
    }

    uint64_t moveSH(int itemSid, uint64_t itemTs, int64_t keyMax, uint64_t listSize) {

        MoveSHRequest request;
        
        request.set_itemsid(itemSid);
        request.set_itemts(itemTs);
        request.set_keymax(keyMax);
        request.set_listsize(listSize);

        MoveSHResponse response;

        ClientContext context;

        Status status = stub_->MoveSH(&context, request, &response);

        if(status.ok())
        {
            return response.newlocation();
        }
        else
        {
            static CompletionFailureLimiter moveShLimiter;
            if (moveShLimiter.ShouldLog()) {
                LOG(ERROR) << "Inter-server RPC MoveSH peer=" << targetAddress_
                    << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            }
            return 0;
        }
    }

    uint64_t moveItem(int64_t key, uint64_t remotePrev, bool isMarked,
        int itemSid, uint64_t itemTs, int kind) { // D8: kind

        MoveItemRequest request;
        
        request.set_key(key);
        request.set_prevnewlocation(remotePrev);
        request.set_itemsid(itemSid);
        request.set_itemts(itemTs);
        request.set_ismarked(isMarked);
        request.set_kind(kind); // D8

        MoveItemResponse response;

        ClientContext context;

        Status status = stub_->MoveItem(&context, request, &response);

        if(status.ok())
        {
            return response.newlocation();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC MoveItem peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return 0;
        }
    }

    uint64_t moveST(int key, uint64_t remotePrev, bool isMarked, uint64_t STNext,
        int itemSid, uint64_t itemTs) {

        MoveSTRequest request;
        
        request.set_key(key);
        request.set_prevnewlocation(remotePrev);
        request.set_itemsid(itemSid);
        request.set_itemts(itemTs);
        request.set_ismarked(isMarked);
        request.set_stnext(STNext);
        

        MoveSTResponse response;

        ClientContext context;

        Status status = stub_->MoveST(&context, request, &response);

        if(status.ok())
        {
            return response.newlocation();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC MoveST peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return 0;
        }
    }


    bool switchServer(int64_t key_max, uint64_t newSubhead)
    {
        // Data to be sent to server
        SwitchRequest request;
        request.set_newsh(newSubhead);
        request.set_key_max(key_max);
        // Container for server response
        SwitchResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->SwitchServer(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            return response.success();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC SwitchServer peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            std::_Exit(EXIT_FAILURE);
        }
    }

    uint64_t switchPrevSubtailLeft(int64_t key_min, uint64_t newSH)
    {
        // Data to be sent to server
        SwitchPrevSubtailLeftRequest request;
        request.set_newsh(newSH);
        request.set_key_min(key_min);

        // Container for server response
        SwitchPrevSubtailLeftResponse response;

        // Context can be used to send meta data to server or modify RPC behaviour
        ClientContext context;

        // Actual Remote Procedure Call
        Status status = stub_->SwitchPrevSubtailLeft(&context, request, &response);

        // Returns results based on RPC status
        if (status.ok())
        {
            return response.latestsh();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC SwitchPrevSubtailLeft peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            std::_Exit(EXIT_FAILURE);
        }
    }

    void repInsertAfter(uint64_t prevTs, int32_t prevSid, uint64_t prevNewLoc, uint64_t itemTs,
        uint64_t itemSid, uint64_t itemOldLoc, int64_t key, int kind)  { // D8: kind
        RepInsertAfterRequest* request = new RepInsertAfterRequest(); 
        request->set_prevts(prevTs);
        request->set_prevsid(prevSid);
        request->set_prevnewlocation(prevNewLoc);
        request->set_itemts(itemTs);
        request->set_itemsid(itemSid);
        request->set_itemoldlocation(itemOldLoc);
        request->set_key(key);
        request->set_kind(kind); // D8
        
        #ifdef DLL_DEBUG
        // Checking to make sure this optimisation is valid
            cout << "Sending ReplicateInsertAfter("
                << (prevTs) << ", "
                << (prevSid) << ", "
                << to_dll_string_temp(prevNewLoc) << ", "
                << (itemTs) << ", "
                << (itemSid) << ", "
                << to_dll_string_temp(itemOldLoc) << ", "
                << (key) << ")" << endl;
        #endif
        
        RepInsertAfterResponse* response = new RepInsertAfterResponse();

        ClientContext* context = new ClientContext();

        stub_->async()->RepInsertAfter(context, request, response,
            [context, request, response, peer = targetAddress_](Status status) {
                #ifdef DLL_DEBUG
                // Checking to make sure this optimisation is valid
                    cout << "Received ReplayInsertAfter("
                        << to_dll_string_temp(response->oldlocation()) << ", "
                        << to_dll_string_temp(response->newlocation()) << endl;
                #endif
                if(status.ok())
                    ReplayReceiveInsertAfter(response->oldlocation(), response->newlocation());
                else {
                    LOG(ERROR) << "Inter-server RPC RepInsertAfter peer=" << peer
                        << " grpc_status=" << status.error_code() << " message=" << status.error_message();
                    std::_Exit(EXIT_FAILURE);
                }
                    #ifdef DLL_DEBUG
                    // Checking to make sure this optimisation is valid
                        cout << "Finished ReplayInsertAfter("
                            << to_dll_string_temp(response->oldlocation()) << ", "
                            << to_dll_string_temp(response->newlocation()) << endl;
                    #endif
                delete request;
                delete response;
                delete context;
            });
    } 

    void repDelete(uint64_t prevNewLoc,uint64_t itemOldLoc, uint64_t itemTs, uint64_t itemSid, bool fromMove = false)  {
        RepDeleteRequest* request = new RepDeleteRequest(); 
        request->set_prevnewlocation(prevNewLoc);
        request->set_itemoldlocation(itemOldLoc);
        request->set_itemts(itemTs);
        request->set_itemsid(itemSid);
        request->set_frommove(fromMove); // FIX-R3

        RepDeleteResponse* response = new RepDeleteResponse();

        #ifdef DLL_DEBUG
        // Checking to make sure this optimisation is valid
            cout << "Sending ReplicateDelete("
                << to_dll_string_temp(prevNewLoc) << ", "
                << (itemTs) << ", "
                << (itemSid) << ", "
                << to_dll_string_temp(itemOldLoc) << endl;
        #endif
        ClientContext* context = new ClientContext();

        stub_->async()->RepDelete(context, request, response,
            [context, request, response, peer = targetAddress_](Status status) {
                #ifdef DLL_DEBUG
                // Checking to make sure this optimisation is valid
                    cout <<  "Received ReplayDelete("
                        << to_dll_string_temp(response->oldlocation()) << ")" << endl;
                #endif
                if (status.ok())
                    ReplayReceiveDelete(response->oldlocation(), response->frommove()); // FIX-R3
                else {
                    LOG(ERROR) << "Inter-server RPC RepDelete peer=" << peer
                        << " grpc_status=" << status.error_code() << " message=" << status.error_message();
                    std::_Exit(EXIT_FAILURE);
                }
                    #ifdef DLL_DEBUG
                    // Checking to make sure this optimisation is valid
                        cout << "Finished ReplayDelete("
                            << to_dll_string_temp(response->oldlocation()) << ")" << endl;
                    #endif
                delete request;
                delete response;
                delete context;
            });
    }
    
    uint64_t getSize()
    {
        GetSizeRequest request;
        request.set_noparam(true);

        GetSizeResponse response;

        ClientContext context;

        Status status = stub_->GetSize(&context, request, &response);

        if (status.ok())
        {
            return response.listsize();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC GetSize peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return false;
        }
    }

    bool registerSublist(int64_t keyMin, uint64_t subhead, int depth, bool isInit)
    {
        RegisterRequest request;

        request.set_keymin(keyMin);
        request.set_subhead(subhead);
        request.set_depth(depth);
        request.set_isinit(isInit);

        RegisterResponse response;

        ClientContext context;

        Status status = stub_->RegisterSublist(&context, request, &response);

        if (status.ok())
        {
            return response.success();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC RegisterSublist peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return false;
        }
    }

    bool registerMergedSublist(int64_t boundary, int64_t mergedMax)
    {
        RegisterMergedRequest request;

        request.set_boundary(boundary);
        request.set_mergedmax(mergedMax);

        RegisterMergedResponse response;

        ClientContext context;

        Status status = stub_->RegisterMergedSublist(&context, request, &response);

        if (status.ok())
        {
            return response.success();
        }
        else
        {
            LOG(ERROR) << "Inter-server RPC RegisterMergedSublist peer=" << targetAddress_
                << " grpc_status=" << status.error_code() << " message=" << status.error_message();
            return false;
        }
    }

private:
    std::string targetAddress_;
    std::unique_ptr<DLL_AM_SERVER::Stub> stub_;
public:
    uint64_t delegationCount = 0;
};

#endif
