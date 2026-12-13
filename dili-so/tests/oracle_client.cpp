// Section 11 test 5: Move under load, checked against a sequential oracle.
//
//   oracle_client run <clientId> <numClients> <workloadFile> <logFile>
//       Runs the workload lines `OP user<digits>` (INSERT, UPDATE = remove as in v1's
//       client, anything else = lookup) whose converted key k has k mod numClients ==
//       clientId, against server clientId mod s, and logs `OP key result` per line.
//       Partitioning by key means each key is used by exactly one client, so the
//       per-key order in that client's log is the real order.
//   oracle_client verify <logFile>...
//       Replays the logs sequentially, checks every logged result against the oracle,
//       then looks up every touched key and compares with the oracle's final state.
//
// Run from a directory where ../../server_config exists (like the v1 client).
#include "../client/Client.hpp"

#include <fstream>
#include <map>
#include <string>
#include <vector>
#include <limits>

using std::string;

static int64_t ycsbKeyToInt(const string& key) // same mapping as client/client_exp2.cpp
{
  string trimmedKey = key.substr(4);
  uint64_t uint64tValue = std::stoull(trimmedKey);
  int64_t convertedValue = uint64tValue + std::numeric_limits<int64_t>::min();
  if (convertedValue == -1 || convertedValue == -2 || convertedValue == -3 ||
      convertedValue == -4 || convertedValue == -5)
    convertedValue = 0;
  return convertedValue;
}

static std::vector<string> serverAddresses()
{
  std::ifstream configFile("../../server_config");
  int s, id;
  string host, cPort, sPort;
  configFile >> s;
  std::vector<string> out;
  for (int i = 0; i < s; i++) {
    configFile >> id >> host >> cPort >> sPort;
    out.push_back(host + ":" + cPort);
  }
  return out;
}

static int run(int clientId, int numClients, const string& workload, const string& logFile)
{
  std::vector<string> servers = serverAddresses();
  DLL_AMClient client(servers[clientId % servers.size()]);
  std::ifstream in(workload);
  std::ofstream log(logFile);
  string op, ycsbKey;
  long done = 0, rpcErrors = 0;
  while (in >> op >> ycsbKey) {
    int64_t key = ycsbKeyToInt(ycsbKey);
    if ((uint64_t)key % (uint64_t)numClients != (uint64_t)clientId)
      continue;
    OPN_RESPONSE r;
    string name;
    if (op == "INSERT")      { r = client.insert(key); name = "INSERT"; }
    else if (op == "UPDATE") { r = client.remove(key); name = "REMOVE"; }
    else                     { r = client.lookup(key); name = "LOOKUP"; }
    if (r == OPN_RESPONSE_NOT_APPLICABLE) rpcErrors++;
    log << name << " " << key << " " << (int)r << "\n";
    done++;
  }
  cout << "client " << clientId << ": " << done << " operations, " << rpcErrors << " with result 3" << endl;
  return 0;
}

static int verify(int argc, char** argv)
{
  std::map<int64_t, bool> present; // sequential oracle
  long ops = 0, resultMismatches = 0, notApplicable = 0;
  for (int i = 2; i < argc; i++) {
    std::ifstream in(argv[i]);
    string op;
    int64_t key;
    int result;
    while (in >> op >> key >> result) {
      ops++;
      bool had = present.count(key) ? present[key] : false;
      bool expectOk;
      if (op == "INSERT")      { expectOk = !had; present[key] = true; }
      else if (op == "REMOVE") { expectOk = had;  present[key] = false; }
      else                     { expectOk = had; }
      if (result == OPN_RESPONSE_NOT_APPLICABLE) notApplicable++;
      bool ok = (result == OPN_RESPONSE_SUCCESS);
      if (ok != expectOk) {
        if (resultMismatches < 20)
          cout << "  result mismatch: " << op << " " << key << " returned " << result
               << ", oracle expected " << (expectOk ? 1 : 2) << " (" << argv[i] << ")" << endl;
        resultMismatches++;
      }
    }
  }
  std::vector<string> servers = serverAddresses();
  std::vector<DLL_AMClient*> clients;
  for (auto& a : servers) clients.push_back(new DLL_AMClient(a));
  long liveExpected = 0, missing = 0, extra = 0, idx = 0;
  for (auto& [key, live] : present) {
    if (live) liveExpected++;
    OPN_RESPONSE r = clients[idx++ % clients.size()]->lookup(key);
    bool found = (r == OPN_RESPONSE_SUCCESS);
    if (found != live) {
      if (missing + extra < 20)
        cout << "  final state mismatch: key " << key << " oracle " << (live ? "live" : "absent")
             << ", lookup returned " << r << endl;
      if (live) missing++; else extra++;
    }
  }
  cout << "verify: " << ops << " logged operations, " << present.size() << " keys touched, "
       << liveExpected << " live in the oracle" << endl;
  cout << "verify: result mismatches " << resultMismatches << ", result 3 (RPC failure) " << notApplicable
       << ", final state: missing " << missing << ", extra " << extra << endl;
  bool pass = resultMismatches == 0 && missing == 0 && extra == 0;
  cout << (pass ? "ORACLE MATCH" : "ORACLE MISMATCH") << endl;
  return pass ? 0 : 1;
}

int main(int argc, char** argv)
{
  if (argc >= 6 && string(argv[1]) == "run")
    return run(atoi(argv[2]), atoi(argv[3]), argv[4], argv[5]);
  if (argc >= 3 && string(argv[1]) == "verify")
    return verify(argc, argv);
  cout << "usage: oracle_client run <clientId> <numClients> <workload> <log> | verify <log>..." << endl;
  return 2;
}
