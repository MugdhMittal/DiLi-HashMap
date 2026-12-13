/* 
1.  lookedupKeys with expiry time 
2. Check for expired keys 
*/
#include "Client.hpp"
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <fstream>
#include <random>
#include <map>
#include <sstream>

#include "../Utility.hpp" // I really hope we don't have cycles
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

/// @param num number to convert to hex
/// @return A string in hex
std::string to_dll_string(int64_t num)
{
  std::ostringstream oss;
  oss << "0x" << std::hex << num;
  return oss.str();
}


DLL_AMClient* client;
int s, sId;

uint64_t clientId;
uint64_t opnCount = 0;
ofstream results;
std::chrono::milliseconds rpcTimeout = defaultRpcTimeout;
uint64_t rpcErrors = 0;


void doOpn(int64_t key, int op )
{
    opnCount++;
    #ifdef DLL_DEBUG
        cout << std::hex << "\33[34m Operations is "<< opNames[op] << "(" << key << 
        ", " << opnCount << ")]\33[0m" << endl;
    #endif
    int retries = 0;
    enum OPN_RESPONSE response = OPN_RESPONSE_NOT_APPLICABLE;

    TimeType startTime = std::chrono::high_resolution_clock::now();

    RpcOutcome outcome = RpcOutcome::Failed;
    switch(op) {
        case INSERT: response = client->insert(key, &outcome); break;
        case REMOVE: response = client->remove(key, &outcome); break;
        default: response = client->lookup(key, &outcome); break;
    }

    TimeType finishTime = std::chrono::high_resolution_clock::now();

    #ifdef DLL_DEBUG
        cout << std::hex << "\33[34m"<< opNames[op] << "(" << key << ") returned: [" ;
        cout << response;
        cout << "]\33[0m" << endl;
    #endif
    
    rpcErrors += outcome != RpcOutcome::Ok;
    if (results.is_open()) {
        results << opNames[op] << " " << std::chrono::duration<double, std::milli>(finishTime-startTime).count()
            << " " << finishTime.time_since_epoch().count() << " " << (retries - 1)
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
    // ifstream constantsFile("constants.txt");
    // if (!constantsFile.is_open())
    // {
    //   std::cout << "Unable to open constants file" << std::endl;
    //   exit(1);
    // }
    // constantsFile >> CLIENT_HEAD_KEY >> CLIENT_HEAD_KEY >> CLIENT_HEAD_KEY >> CLIENT_TAIL_KEY;
    // constantsFile.close();
  
    ifstream configFile("../../server_config");

    int currId;
    string hostname, cPort, sPort;
    configFile >> s;

    sId = clientId % s;
    for(int i=0; i < s; i++)
    {
        configFile >> currId;
        configFile >> hostname;
        configFile >> cPort;
        configFile >> sPort;

        string target_address(hostname + ":" + cPort); 
        
        if (i == sId) {
            client = new DLL_AMClient(target_address, rpcTimeout);
            break;
        }
        
    }
    configFile.close();

    // Crash if server config is invalid
    Setup<int64_t>(s, -1);

    std::default_random_engine generator;

    Parameters params = getParameters(); 
    params.printParams();

    cout << "MODE: " << mode << endl;
    // 0 - InsertAfter, 1 - Remove, 2 - Lookup, 3 - Next
    std::discrete_distribution<int> distribution {10 * params.insert_proportion
        , 10 * params.delete_proportion, 10 * params.lookup_proportion, 10 * params.next_proportion};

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
    if (s == 1 ) {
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
    }
    else {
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
    }

    cout << "\n Finished!" << endl;

    results.close();
    
}


int main(int argc, char* argv[])
{
    if (!ParseRpcTimeout(argc, argv, rpcTimeout))
    {
        cout << "Pass Client ID and operational mode in command line" << endl;
        cout << "Operational mode 1 : LOAD" << endl;
        cout << "Operational mode 2 (not 1) : RUN EXPERIMENT" << endl; 
        cout << "Optional: --rpc-timeout-ms <positive integer> (default 5000)" << endl;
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