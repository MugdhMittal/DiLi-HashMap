#include "SkipList.hpp"
#include <atomic>
#include <assert.h>
#include <cstdlib>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>

class HLLTest : HarrisList<int64_t>
{
  void TestInsert()
  {
    assert (insert(1) == true);
    assert(Size() == 1);
    assert(false == insert(1)); // Insert a duplicate key
    assert(Size() == 1);
    insert(2);
    insert(5);
    assert(remove(40) == false);
    assert(Size() == 3);
    assert(insert(3) == true); // Insert a key in the middle
    assert(Size() == 4);
    assert(insert(-35) == true); // Insert negative number
    assert(insert(-3) == true);
    assert(remove(-98) == false);
    assert(Size() == 6);
    assert(remove(-35) == true);
    assert(Size() == 5);
    assert(insert(-10) == true); // Test inserting negative value in between
    assert(Size() == 6);

  }

  void TestFind()
  {
    assert(find(1) == true);
    assert(find(0) == false);
    assert(Size() == 6);
    assert(insert(0) == true); // size = 7
    assert(find(0) == true);
    assert(find(-64) == false);
    assert(find(-10) == true);
    assert(remove(0) == true); // size = 6
    assert(Size() == 6);
  }

  void TestDelete()
  {
    remove(-35);
    remove(-10);
    assert(remove(0) == false);
    assert(remove(1) == true);
    assert(insert(1) == true); // Add something that was deleted before
    assert(Size() == 5);
    assert(remove(-35) == false);
    assert(Size() == 5);
    assert(find(-35) == false);
  }

public:
  void main()
  {
    TestInsert();
    TestFind();
    TestDelete();
  }
};

#include <iostream>
#include <cstdlib> // Running valgrind report
int main(int argc, char** argv)
{

  // Maybe run valgrind
  if (argc == 2 && std::string(argv[1]) == "-v")
  {
    #ifdef DLL_DEBUG
      std::cout << "Running with Valgrind..." << std::endl;
    #endif
    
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
        #ifdef DLL_DEBUG          
        std::cerr << "Valgrind did not exit normally." << std::endl;
        #endif
      }

      return 0; // Exit after Valgrind completes
    }
  }

  std::cout << std::boolalpha;
  HLLTest list;
  list.main();
}
