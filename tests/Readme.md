## Notes
- You can have more than max_index amount of items in the list. The index is simply to allow you to get references to items you have created. The list is not exhaustive.
- Special variables: `head` (head of the list)<br>

## Usage
populateTest.cpp is used to generate test files in `tests/files/`. These text files are used by sharedMemoryRun to read from file and output
the results to `tests/file/output/`. 
- Compile the program as you would for any regular c++ file. i.e. `g++ -std=c++20 populateTest.cpp -o a.out`
- Assuming the file name is `a.out`, run `a.out` with the arguments (All of these are type unsigned long long)
  - `amount_of_files_to_populate`: The amount of testfile.txt to create
  - `max_value`: This is the maximum item value. 
  - `max_index`: This is the size of the items in the list. Again, see [Notes](#notes).
  - `max_instructions`: This is the possible max size of instructions in a single file
  - `-g (optional)`: Adding this enables a debug feature that ensures index 0 - 3 are populated with values 222, 333, and 444 respectively.

## Glossary
- item_index
  - The index corresponding to this item
- key
  - An integer
- `->`
  - Indicates saving the returned value
- `{x y z}`
  - Indicates unpacking all values to replace the indices listed. Space separated

operations:
- add item_index key item_index -> item_index
- remove item_index
- next item_index -> item_index
- lookup key -> {x y z}

## Example
- add head 5 -> 0 // InsertAfter(head, 5) and save the value to index 0 for reference later 
- add 0 -2 -> 3   // InsertAfter(index0, -2) and save the value to index 3
- next 0  // This would return the itemRef for index3
- add head -2 -> 1 
- lookup -2 -> {2 4} // This looksup and stores the first N items in the indices listed if any
- remove 1    // Removes item at index 1


