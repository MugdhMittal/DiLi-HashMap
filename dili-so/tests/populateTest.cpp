#include<iostream>
#include<fstream>
#include <string>
#include <vector>
#include <random>
#include <algorithm>
#include <ctime>

using std::cout; using std::endl; using std::stoull;

int main(int argc, char* argv[])
{
    // Did not provide maxIndex
    if (argc != 5)
    {
        cout << "Usage " << argv[1] 
            <<" <amount_of_files_to_populate> <max_value> <max_index> <max_instructions>"
            << endl;
        return 1;
    }

    // Comment this to remove seed
    std::srand(std::time(0));

    unsigned long long maxIndex = stoull(argv[1]), files = stoull(argv[3]), maxInstructions = stoull(argv[4]);
    unsigned long long maxValue = std::stoull(argv[2]);
    std::vector<int> availableValues(maxIndex);

    // srand(std::time_t(0));
    std::generate(availableValues.begin(), availableValues.end(), rand);
    
    for (size_t i = 0; i < files; i++)
    {
        std::ofstream fp("files/testfile"+std::to_string(i)+".txt");
        if (!fp.is_open())
        {
            std::cout << "Failed to open file" << i << '\n';
            continue;
        }

        // Generated instructions is <= maxInstructions
        int maxLoop;
        do
            maxLoop = rand()%maxInstructions;   // Guarantee an instruction
        while(maxLoop == 0);
        
        for (size_t j = 0; j < maxLoop; j++)
        {
            int op = rand();  // Get a random value to do operation
            int index = rand()%(maxIndex);  // Generated index into our array
            int value = rand()%maxValue; // Used differently per instruction
            bool atHead = rand()%11; // Higher chance to do at head since adding can fail a lot otherwise
            switch (op%4)
            {
                case 0: // add instruction. Stores value
                {
                    fp << "add ";

                    if (rand()%2)   // Should we attempt storing a duplicate?
                        value = value%3; // Store either 0,1, or 2
                    
                    if (value%2)
                        value*=-1;  // We will store a negative number instead

                    if (atHead < 7) // InsertAfter(head, value) 7/10 chance to happen
                        fp << "head";
                    else
                        fp << index;
                    // Looks like: add index value -> other_index
                    fp << ' ' << value << " -> " << (rand()%maxIndex) << '\n';

                    availableValues[index] = value;
                }
                case 1: // next instruction. Finds Next() of item at `index` and then stores it in `value`
                {
                    fp << "next ";
                    if (atHead < 6) // 6/10 chance
                        fp << "head";   // Find next of head 
                    else
                        fp << index;    // Or find next of index
                    fp << ' ';

                    if (value%2)    // Store the value or discard it
                        fp << "-> " << (value%maxIndex);
                    
                    fp << '\n';
                }
                case 2: // remove instruction
                {
                    fp << "remove " << index << '\n';
                }
                case 3:
                {
                    fp << "lookup ";
                    if (atHead < 7) // 7/10 chance to search for value we *do* have
                        fp << availableValues[index];
                    else    // 3/10 chance to search for value we don't* have
                        fp << value;


                    if (atHead < 4) // 4/10 chance
                    {
                        // Not going to implement the unpacking
                        fp << " -> {" <<'}';
                    }
                    fp << '\n';
                }

            }
        }

        fp.close();
        
    }
    

    return 0;
}
