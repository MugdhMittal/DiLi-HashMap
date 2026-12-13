#include "Client.hpp"
#include "../ShardHash.hpp"
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <fstream>
#include <random>
#include <map>
#include <memory>
#include <sstream>
#include <unistd.h>
#include "../Config.hpp"

using std::string;
using std::vector;
using std::endl;  
using std::cout;
using std::ifstream;
using std::thread;
using std::ofstream;
using google::protobuf::RepeatedField;

typedef std::chrono::_V2::system_clock::time_point TimeType;

const char* opNames[3] = {"Lookup", "InsertAfter", "Remove"};

const int LOOKUP = 0;
const int INSERT = 1;
const int REMOVE = 2;
#ifdef DLL_DEBUG
int operationCount = 0;
#endif
/// @param num number to convert to hex
/// @return A string in hex
std::string to_dll_string(int64_t num)
{
  std::ostringstream oss;
  oss << "0x" << std::hex << num;
  return oss.str();
}


HLLClient* client;
std::vector<std::string> shardAddrs;
std::vector<std::unique_ptr<HLLClient>> shardClients;
std::string controlFilePath;
int s;
uint64_t clientId;
ofstream results;
std::chrono::milliseconds rpcTimeout = defaultRpcTimeout;
uint64_t rpcErrors = 0;

static std::vector<std::string> splitCsv(const std::string& csv)
{
    std::vector<std::string> out;
    std::stringstream ss(csv);
    std::string item;
    while (std::getline(ss, item, ',')) {
        if (!item.empty()) {
            out.push_back(item);
        }
    }
    return out;
}

static void initShardClients(const std::vector<std::string>& addrs)
{
    shardAddrs = addrs;
    shardClients.clear();
    shardClients.reserve(addrs.size());
    for (const auto& addr : addrs) {
        shardClients.push_back(std::make_unique<HLLClient>(addr, rpcTimeout));
    }
    client = shardClients.empty() ? nullptr : shardClients[0].get();
}

static void checkControlFile()
{
    if (controlFilePath.empty()) {
        return;
    }
    thread_local auto lastCheck = std::chrono::steady_clock::time_point{};
    auto now = std::chrono::steady_clock::now();
    if (lastCheck != std::chrono::steady_clock::time_point{} &&
        (now - lastCheck) < std::chrono::milliseconds(2)) {
        return;
    }
    lastCheck = now;

    auto readControl = [&](std::string& state, std::string& shardsLine) -> bool {
        std::ifstream cf(controlFilePath);
        if (!cf.is_open()) {
            return false;
        }
        std::getline(cf, state);
        if (!std::getline(cf, shardsLine)) {
            shardsLine.clear();
        }
        return true;
    };

    std::string state, shardsLine;
    if (!readControl(state, shardsLine)) {
        return;
    }
    if (state == "PAUSE") {
        std::string ackPath = controlFilePath + ".ack." + std::to_string(getpid());
        {
            std::string tmpPath = ackPath + ".tmp";
            std::ofstream af(tmpPath);
            af << "1\n";
            af.close();
            std::rename(tmpPath.c_str(), ackPath.c_str());
        }
        while (readControl(state, shardsLine) && state == "PAUSE") {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        if (!shardsLine.empty()) {
            auto newAddrs = splitCsv(shardsLine);
            if (!newAddrs.empty() && newAddrs != shardAddrs) {
                initShardClients(newAddrs);
            }
        }
        std::remove(ackPath.c_str());
        lastCheck = std::chrono::steady_clock::now();
    } else if (!shardsLine.empty()) {
        auto newAddrs = splitCsv(shardsLine);
        if (!newAddrs.empty() && newAddrs != shardAddrs) {
            initShardClients(newAddrs);
        }
    }
}

void doOpn(int64_t key, int op )
{
    checkControlFile();
    HLLClient* target = shardClients.size() <= 1
        ? client
        : shardClients[shardForKey(key, shardClients.size())].get();
    #ifdef DLL_DEBUG
        cout << std::hex << "\33[34m Operations is "<< opNames[op] << "(" << key << 
        ")]\33[0m" << endl;
    #endif
    bool response = false;

    TimeType startTime = std::chrono::high_resolution_clock::now();

    RpcOutcome outcome = RpcOutcome::Failed;
    switch(op) {
        case INSERT: response = target->insert(key, &outcome); break;
        case REMOVE: response = target->remove(key, &outcome); break;
        default: response = target->find(key, &outcome); break;
    }

    TimeType finishTime = std::chrono::high_resolution_clock::now();

    #ifdef DLL_DEBUG
        cout << std::hex << "\33[34m"<< opNames[op] << "(" << key << ") returned: [" ;
        cout << response << ", ";
        cout << "]\33[0m" << endl;
    operationCount++;
    #endif
    
    rpcErrors += outcome != RpcOutcome::Ok;
    if (results.is_open()) {
        results << opNames[op] << " " << std::chrono::duration<double, std::milli>(finishTime-startTime).count()
            << " " << finishTime.time_since_epoch().count() << " " << 0
            << " " << RpcOutcomeName(outcome) << endl;
    }
}

int64_t ycsbKeyToInt(string key) {
    //remove user keyword from the key string
    string trimmedKey = key.substr(4);
    //convert string to uint64_t
    uint64_t uint64tValue = std::stoull(trimmedKey);
    // ycsb keys are uint64_t, convert its range to int64_t
    int64_t convertedValue = uint64tValue + std::numeric_limits<int64_t>::min();
    // If the key is reserved, then set it to 0 by default
    if(convertedValue == -1 || convertedValue == -2 || convertedValue == -3 ||
        convertedValue == -4 || convertedValue == -5)
        convertedValue = 0;
    return convertedValue;
}

void runClient(int clientId, int mode = 2)
{  
    if (shardAddrs.empty()) {
        ifstream configFile("../../server_config");

        int currId;
        string hostname, cPort, sPort;
        configFile >> s;

        configFile >> currId;
        configFile >> hostname;
        configFile >> cPort;
        configFile >> sPort;

        string target_address(hostname + ":" + cPort);    
        initShardClients({target_address});
        configFile.close();
    } else {
        s = static_cast<int>(shardAddrs.size());
        initShardClients(shardAddrs);
    }


    Parameters params = getParameters(); 
    params.printParams();

    cout << "MODE: " << mode << endl;
    // 0 - InsertAfter, 1 - Remove, 2 - Lookup, 3 - Next
    // test case
    if(mode == 3) {
        int64_t randomKey = std::rand();
        doOpn(randomKey, LOOKUP);
        doOpn(randomKey, INSERT);
        doOpn(randomKey, LOOKUP);
        doOpn(randomKey, INSERT);
        doOpn(randomKey, LOOKUP);
        doOpn(randomKey, REMOVE);
        doOpn(randomKey, LOOKUP);
        doOpn(randomKey, REMOVE);
        doOpn(randomKey, LOOKUP);
        doOpn(randomKey, INSERT);
        doOpn(randomKey, LOOKUP);
        doOpn(randomKey, REMOVE);
        doOpn(randomKey, LOOKUP);
        for (int i=0; i<5; i++) {
            doOpn(randomKey, INSERT);
            doOpn(randomKey, REMOVE);
        }
        doOpn(randomKey, LOOKUP);
        return;
    }
    // results file
    std::ostringstream oss;
    std::string folder = (mode == 1) ? "load" : "experiment"; 
    oss << "results/" << folder << "/results_" << std::chrono::system_clock::now().time_since_epoch().count()
        << "client_"<<clientId<<".txt";
    
    results.open(oss.str());
    results << "Operation " << "TimeTaken(ms) " << "Epochs(ns) " << "Retries status" <<  endl;

    // Get expt file name
    ifstream exptFile;
    if (mode == 1)
        exptFile.open("ycsb_load.txt");
    else
    exptFile.open("ycsb_run.txt");
    string operation;
    string ycsbKey;
    int64_t convertedKey;
    int64_t lineNo =0;
    // Find the first line of operation
    // Skip amount is number of clients
    // Execute until finished
    cout << "Started" << endl;
    for(int i=0; exptFile >> operation >> ycsbKey; i++) {
        convertedKey = ycsbKeyToInt(ycsbKey);
        // cout << operation << " " << ycsbKey << " " << convertedKey << endl;

        if (lineNo % params.number_of_clients == clientId) {
            if(operation == "INSERT")
                doOpn(convertedKey, INSERT);
            else if(operation == "UPDATE")
                doOpn(convertedKey, REMOVE);
            else
                doOpn(convertedKey, LOOKUP);
            // cout << operation << " " << ycsbKey << " " << convertedKey << endl;
            i++;
        }
        lineNo++;
    }

    cout << "\n Finished!" << endl;
    #ifdef DLL_DEBUG
        cout << "Total of " <<operationCount << " operations" << endl;
    #endif
    results.close();
    
}


static bool parseClientArgs(int argc, char* argv[])
{
    if (argc < 3) {
        return false;
    }
    for (int i = 3; i < argc; ++i) {
        std::string_view arg(argv[i]);
        if (arg == "--rpc-timeout-ms") {
            if (i + 1 >= argc) return false;
            std::string_view value(argv[++i]);
            int ms = 0;
            const auto [end, err] = std::from_chars(value.data(), value.data() + value.size(), ms);
            if (err != std::errc{} || end != value.data() + value.size() || ms <= 0) return false;
            rpcTimeout = std::chrono::milliseconds(ms);
        } else if (arg == "--shards") {
            if (i + 1 >= argc) return false;
            shardAddrs = splitCsv(argv[++i]);
            if (shardAddrs.empty()) return false;
        } else if (arg == "--control-file") {
            if (i + 1 >= argc) return false;
            controlFilePath = argv[++i];
        } else {
            return false;
        }
    }
    return true;
}

int main(int argc, char* argv[])
{
    if (!parseClientArgs(argc, argv))
    {
        cout << "Pass Client ID and operational mode in command line" << endl;
        cout << "Operational mode 1 : LOAD" << endl;
        cout << "Operational mode 2 (not 1) : RUN EXPERIMENT" << endl; 
        cout << "Optional: --rpc-timeout-ms <positive integer> (default 5000)" << endl;
        cout << "Optional: --shards <host:port,host:port,...>" << endl;
        cout << "Optional: --control-file <path>" << endl;
        return 2;
    }
    
    // std::cout << std::boolalpha << std::hex;
    
    clientId =  atoi(argv[1]);
    srand(1+clientId);
    // if(atoi(argv[2]) == 1)
    runClient(clientId, atoi(argv[2]));
    // else
        // runClient(clientId, 2);
    
    return atoi(argv[2]) == 3 && rpcErrors != 0 ? 1 : 0;
}