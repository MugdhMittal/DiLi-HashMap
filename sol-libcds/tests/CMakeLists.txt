# SOL baseline spec 2.3 test 2. Build from <project>/tests:
#   mkdir -p build && cd build && cmake -DCMAKE_BUILD_TYPE=Debug .. && make
cmake_minimum_required(VERSION 3.15)
set(CMAKE_CXX_STANDARD 20)
project(sol-libcds-tests)
find_library(CDS_LIB cds REQUIRED)
add_executable(library_test library_test.cpp)
target_link_libraries(library_test ${CDS_LIB} pthread)
