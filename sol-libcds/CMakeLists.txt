# Minimum CMake required
cmake_minimum_required(VERSION 3.15)

# Debug option
set(CMAKE_CXX_FLAGS_DEBUG "-g -DDLL_DEBUG")

# set(CMAKE_CXX_CPPLINT "cpplint")

# C++20; libcds headers need C++11 or later
set(CMAKE_CXX_STANDARD 20)

# Project
project(harris-list)

# libcds (SOL baseline spec 2.2)
find_library(CDS_LIB cds REQUIRED)
message(STATUS "Using libcds ${CDS_LIB}")

# Protobuf
set(protobuf_MODULE_COMPATIBLE TRUE)
find_package(Protobuf CONFIG REQUIRED)
message(STATUS "Using protobuf ${protobuf_VERSION}")

# Protobuf-compiler
set(_PROTOBUF_PROTOC $<TARGET_FILE:protobuf::protoc>)

# gRPC
find_package(gRPC CONFIG REQUIRED)
message(STATUS "Using gRPC ${gRPC_VERSION}")
set(_GRPC_GRPCPP gRPC::grpc++)
set(_GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:gRPC::grpc_cpp_plugin>)

# Proto file
get_filename_component(hll_proto "hll.proto" ABSOLUTE)
get_filename_component(hll_proto_path "${hll_proto}" PATH)

# Generated sources
set(hll_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/hll.pb.cc")
set(hll_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/hll.pb.h")
set(hll_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/hll.grpc.pb.cc")
set(hll_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/hll.grpc.pb.h")
add_custom_command(
      OUTPUT "${hll_proto_srcs}" "${hll_proto_hdrs}" "${hll_grpc_srcs}" "${hll_grpc_hdrs}"
      COMMAND ${_PROTOBUF_PROTOC}
      ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
        --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
        -I "${hll_proto_path}"
        --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN_EXECUTABLE}"
        "${hll_proto}"
      DEPENDS "${hll_proto}")

# Include generated *.pb.h files
include_directories("${CMAKE_CURRENT_BINARY_DIR}")

set(serverLocation "async-server")
# if(DEFINED SYNC_SERVER AND SYNC_SERVER) 
#     set(serverLocation "sync-server")
# endif()

# Targets (client|server)

message("Experiment Value is ${EXPERIMENT}") 
if (${EXPERIMENT} EQUAL "1")
  add_executable("server" "async-server/server.cpp"
    ${hll_proto_srcs}
    ${hll_grpc_srcs})
  target_link_libraries("server"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF}
    ${CDS_LIB} pthread)

  add_executable("client" "client/client_exp.cpp"
    ${hll_proto_srcs}
    ${hll_grpc_srcs})
  target_link_libraries("client"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF})

  add_executable("reshard" "reshard.cpp"
    ${hll_proto_srcs}
    ${hll_grpc_srcs})
  target_link_libraries("reshard"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF})
endif()

# add_executable("server" "${serverLocation}/server.cpp"
#   ${hll_proto_srcs}
#   ${hll_grpc_srcs})
# target_link_libraries("server"
#   ${_REFLECTION}
#   ${_GRPC_GRPCPP}
#   ${_PROTOBUF_LIBPROTOBUF})

#   add_executable("client" "client/client.cpp"
#   ${hll_proto_srcs}
#   ${hll_grpc_srcs})
# target_link_libraries("client"
#   ${_REFLECTION}
#   ${_GRPC_GRPCPP}
#   ${_PROTOBUF_LIBPROTOBUF})

# Library mode: v1's sharedMemoryRun (its own test files) and the E1 benchmark on the YCSB files
add_executable("sharedMemoryRun" "sharedMemoryRun.cpp")
target_link_libraries("sharedMemoryRun" ${CDS_LIB} pthread)
add_executable("libraryRun" "libraryRun.cpp")
target_link_libraries("libraryRun" ${CDS_LIB} pthread)

option(DILI_TEST_BARRIER "Enable the RPC failure test barrier" OFF)
if(DILI_TEST_BARRIER AND TARGET server)
  target_compile_definitions(server PRIVATE DILI_TEST_BARRIER)
endif()
