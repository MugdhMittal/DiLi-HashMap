# Section 11 test programs. Build from <project>/tests:
#   mkdir -p build && cd build
#   cmake -DCMAKE_BUILD_TYPE=Debug -DCMAKE_PREFIX_PATH=$HOME/.local/grpc .. && make -j$(nproc)
# The project's own build (server, client) is unchanged and lives in <project>/cmake/build.
cmake_minimum_required(VERSION 3.15)
set(CMAKE_CXX_FLAGS_DEBUG "-g")
set(CMAKE_CXX_STANDARD 20)
project(dili-tests)

set(protobuf_MODULE_COMPATIBLE TRUE)
find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)
set(_PROTOBUF_PROTOC $<TARGET_FILE:protobuf::protoc>)
set(_GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:gRPC::grpc_cpp_plugin>)

get_filename_component(dll_am_proto "../dll_am.proto" ABSOLUTE)
get_filename_component(dll_am_proto_path "${dll_am_proto}" PATH)
set(dll_am_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/dll_am.pb.cc")
set(dll_am_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/dll_am.pb.h")
set(dll_am_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/dll_am.grpc.pb.cc")
set(dll_am_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/dll_am.grpc.pb.h")
add_custom_command(
      OUTPUT "${dll_am_proto_srcs}" "${dll_am_proto_hdrs}" "${dll_am_grpc_srcs}" "${dll_am_grpc_hdrs}"
      COMMAND ${_PROTOBUF_PROTOC}
      ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
        --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
        -I "${dll_am_proto_path}"
        --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
        "${dll_am_proto}"
      DEPENDS "${dll_am_proto}")
include_directories("${CMAKE_CURRENT_BINARY_DIR}")

# Tests 2, 3, 4, 6 (and the DiLi-SO additions): in-process, one server, fault-injection hooks on
add_executable(unit_tests unit_tests.cpp ${dll_am_proto_srcs} ${dll_am_grpc_srcs})
target_compile_definitions(unit_tests PRIVATE DLL_FAULT_INJECTION)
target_link_libraries(unit_tests gRPC::grpc++)

# Test 5: YCSB-format client that logs every result, plus the sequential-oracle check
add_executable(oracle_client oracle_client.cpp ${dll_am_proto_srcs} ${dll_am_grpc_srcs})
target_link_libraries(oracle_client gRPC::grpc++)

file(COPY ${CMAKE_CURRENT_SOURCE_DIR}/../constants.txt DESTINATION ${CMAKE_CURRENT_BINARY_DIR})
