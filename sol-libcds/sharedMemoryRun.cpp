// Put the shared memory version (where there are just n threads running like HLL paper runs it)
#include <iostream>
#include <string>
#include <thread>
#include <vector> // Or a set or something. Doesn't really matter for now
#include <fstream>
#include <cstdlib>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>

#include "SplitOrderedSet.hpp"

const std::string FILEPATH = "./tests/files/";
HarrisList<int64_t>* HLL; // The global Harris LL; constructed in main after the libcds GC

void threadFunction(int id)
{
  std::ifstream ifp; // readfile
  std::string filename = "testfile" + std::to_string(id) + ".txt";
  ifp.open(FILEPATH + filename, std::ios::in);
  std::ofstream ofp; //output file
  ofp.open(FILEPATH + "/output/" + filename, std::ios::out);
  ofp << std::boolalpha;

  // Error check
  if (!ifp || !ifp.is_open()) 
  {
    std::cerr << "Thread " << id << " failed to open file: " << FILEPATH + filename << std::endl;
    return;
  }
  if (!ofp || !ofp.is_open())
  {
    std::cerr << "Thread " << id << " failed to open output file: " << FILEPATH + "/output/" + filename << std::endl;
    return;
  }

  // Read the file
  std::string line;
  while (std::getline(ifp, line))
  {
    // ofp << "Thread " << id << " read: " << line << std::endl;

    std::string instr, value_str;
    int value;
    size_t sep = line.find(' ');
    instr = line.substr(0, sep);
    value_str = line.substr(sep+1, line.size() - instr.size() - 1);
    value = std::stoi(value_str);

    // prefix string for the performed instruction
    ofp << instr << ' ' << value << ':';
    bool instruction_success = false;
    if (instr == "add")
    {
      instruction_success = HLL->insert(value);
    }
    else if (instr == "find")
    {
      instruction_success = HLL->find(value);
    }
    // TODO: Add more as necessary

    ofp << ' ' << instruction_success << std::endl;
  }

  ifp.close();
  ofp.close();
  #ifdef DLL_DEBUG
  std::cout << "Thread " << id << " is done reading "<< filename << std::endl;
  #endif
}


int main(int argc, char** argv)
{

  // Get the max number of concurrent threads supported by the hardware

  // max number of threads
  int maxThreads = std::thread::hardware_concurrency();
  if (argc < 2)
  {
    std::cout << "Usage (Order matters): " << argv[0] << " <number_of_threads_to_spawn> [options]" << std::endl;
    std::cout << "Options:\n\t-v\t\tRun program with valgrind (optional)" << std::endl;
    std::cout << maxThreads << " concurrent threads are supported by your hardware." << std::endl;
    return 1;
  }

  // Optional valgrind
  int numThreads = 0;
  try 
  {
    numThreads = std::stoi(argv[1]);
  } 
  catch (const std::exception& e)
    {
      std::cerr << "Invalid argument" << argv[1] << std::endl;
      return 2;
    }

  // Error check to make sure the user is not trying to spawn more threads than the hardware supports
  // TODO: This is where we queue if we have more threads than the hardware supports
  if (numThreads < 1 || numThreads > maxThreads) 
  {
    std::cerr << "You are trying to spawn more threads than your hardware supports. Max threads: " << maxThreads << std::endl;
    return 2;
  }

  if (argc == 3 && std::string(argv[2]) == "-v")
  {
    std::cout << "Running with Valgrind..." << std::endl;

    // Fork a new process
    pid_t pid = fork();
    if (pid < 0) 
    {
      std::cerr << "Fork failed." << std::endl;
      return 3;
    }

    if (pid == 0) 
    {
      // Child process: prepare to run Valgrind
      const char* valgrindArgs[] = 
      {
        "valgrind",
        "--leak-check=full",
        "--track-origins=yes",
        argv[0], // The original program
        std::to_string(numThreads).c_str(),
        nullptr // NULL-terminated array
      };

      // Replace the child process with Valgrind
      execvp(valgrindArgs[0], const_cast<char* const*>(valgrindArgs));
      // If execvp returns, there was an error
      std::cerr << "Exec failed." << std::endl;
      return 4;
    } 
    else 
    {
      // Parent process
      int status;
      waitpid(pid, &status, 0); // Wait for child to finish

      // Check if Valgrind ran successfully
      if (WIFEXITED(status)) 
      {
        #ifdef DLL_DEBUG
        std::cout << "Valgrind exited with status " << WEXITSTATUS(status) << std::endl;
        #endif
      } 
      else 
      {
        std::cerr << "Valgrind did not exit normally." << std::endl;
      }

      return 0; // Exit after Valgrind completes
    }
  }

  // Begin program
  // libcds start-up, before the set is constructed (SOL baseline spec 2.2)
  cds::Initialize();
  cds::gc::HP hpGC(/*nHazardPtrCount*/ 0, /*nMaxThreadCount*/ 256);
  cds::threading::Manager::attachThread();
  HLL = new HarrisList<int64_t>();

  // list of all the threads
  std::vector<std::thread> threads(numThreads); 
  for (uint i = 0; i < numThreads; i++) 
  {
    threads[i] = std::thread(threadFunction, i);
  }

  // Join the threasds and then complete the program
  for (size_t i = 0; i < threads.size(); ++i)
  {
    threads[i].join();
    #ifdef DLL_DEBUG
    std::cout << "joining thread" << i << std::endl;
    #endif
  }

  #ifdef DLL_DEBUG
  std::cout << "Main thread shutting down" << std::endl;
  #endif
  delete HLL;
  cds::threading::Manager::detachThread();
  cds::Terminate();
}
