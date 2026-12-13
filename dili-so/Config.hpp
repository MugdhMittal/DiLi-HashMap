#ifndef CONFIG_FROM_FILE
#define CONFIG_FROM_FILE

#include<sstream>
#include<fstream>

using std::ifstream;
using std::string;
using std::stringstream;
using std::cout;
using std::endl;

struct Parameters
{
    // Theta 
    int max_network_delay_ms = 1000;
    int max_clock_skew_ms = 2000;
    int result_expiry_time_ms = 7000;
    //Client operation weightage
    float insert_proportion = 0.3;
    float delete_proportion = 0.1;
    float lookup_proportion = 0.6;
    float next_proportion = 0;
    uint64_t operation_count = 10000;

    // pre-population help
    int prepopulate_per_server_count = 100;
    int number_of_clients = 4;

    // server load balance parameters
    int sublist_split_threshold = 768; // L * B with the default B = 256 (final round)
    int threshold_for_move = 100;
    int load_diff_percent_for_move = 50;
    int load_balance_periodicity_ms = 5000;
    bool load_balance = 1;
    int wait_time_for_others = 60000;
    // Merge phase (spec Section 9). 0 turns Merge off
    int sublist_merge_threshold = 0;
    // D8: buckets inside a sublist. B = 2^bucket_bits, L = bucket_load; sublist_split_threshold should be L * B
    int bucket_bits = 8; // default B = 256 (final round)
    int bucket_load = 3;

    Parameters(ifstream &config)
    {
        config >> max_network_delay_ms
            >> max_clock_skew_ms
            >> result_expiry_time_ms
            >> insert_proportion
            >> delete_proportion
            >> lookup_proportion
            >> next_proportion
            >> operation_count
            >> prepopulate_per_server_count
            >> number_of_clients
            >> sublist_split_threshold
            >> threshold_for_move
            >> load_diff_percent_for_move
            >> load_balance_periodicity_ms
            >> load_balance
            >> wait_time_for_others
            >> sublist_merge_threshold
            >> bucket_bits
            >> bucket_load;
    }

    void printParams() {
        cout << "max_network_delay_ms: " << max_network_delay_ms << endl
        << "max_clock_skew_ms: " << max_clock_skew_ms << endl
        << "result_expiry_time_ms: " << result_expiry_time_ms << endl
        << "insert_proportion: " << insert_proportion << endl
        << "delete_proportion: " << delete_proportion << endl
        << "lookup_proportion: " << lookup_proportion << endl
        << "next_proportion: " << next_proportion << endl
        << "operation_count: " << operation_count << endl
        << "prepopulate_per_server_count: " << prepopulate_per_server_count << endl
        << "number_of_clients: " << number_of_clients << endl
        << "sublist_split_threshold: " << sublist_split_threshold << endl
        << "threshold_for_move: " << threshold_for_move << endl
        << "load_diff_percent_for_move: " << load_diff_percent_for_move << endl
        << "load_balance_periodicity_ms: " << load_balance_periodicity_ms << endl
        << "load_balance: " << load_balance << endl
        << "wait_time_for_others" << wait_time_for_others << endl
        << "sublist_merge_threshold: " << sublist_merge_threshold << endl
        << "bucket_bits: " << bucket_bits << endl
        << "bucket_load: " << bucket_load << endl
        << endl;
    }
};

stringstream getConfig(int serverId) {
    ifstream configFile("../../server_config");
    int s, currId;
    string hostname, cPort, sPort;
    configFile >> s;
    configFile >> currId;
    while (serverId != currId) {
        if(configFile.peek() == EOF) {
            cout << "ID is not in the config file" << endl;
            configFile.close();
            stringstream config;
            config << s << " -1" <<" "<< "-1";
            return config;
        }
        configFile >> hostname;
        configFile >> cPort;
        configFile >> sPort;
        configFile >> currId;
    }
    configFile >> hostname;
    configFile >> cPort;
    configFile >> sPort;
    configFile.close();

    stringstream config;
    config << s << " " << hostname << " " << cPort << " " << sPort;
    return config;

}

Parameters getParameters()
{
    ifstream configFile("../../parameters");
    Parameters params(configFile);
    configFile.close();

    return params;
}
#endif
