# Minimum CMake required
cmake_minimum_required(VERSION 3.15)
# Debug option
set(CMAKE_CXX_FLAGS_DEBUG "-g -DDLL_DEBUG")
# C++20 (the v1 CMakeLists set no standard: GCC defaulted to gnu++17)
set(CMAKE_CXX_STANDARD 20)

# Project
project(distributed-list-am)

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
get_filename_component(dll_am_proto "dll_am.proto" ABSOLUTE)
get_filename_component(dll_am_proto_path "${dll_am_proto}" PATH)

# Generated sources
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
      DEPENDS "${dl_am_proto}")

# Include generated *.pb.h files
include_directories("${CMAKE_CURRENT_BINARY_DIR}")

# Targets (client|server)

message("Experiment Value is ${EXPERIMENT}") 
if (${EXPERIMENT} EQUAL "1")
  add_executable("server" "server_exp.cpp"
    ${dll_am_proto_srcs}
    ${dll_am_grpc_srcs})
  target_link_libraries("server"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF})

  add_executable("client" "client/client_exp.cpp"
    ${dll_am_proto_srcs}
    ${dll_am_grpc_srcs})
  target_link_libraries("client"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF})
endif()

if (${EXPERIMENT} EQUAL "2")
  add_executable("server" "server_exp2.cpp"
    ${dll_am_proto_srcs}
    ${dll_am_grpc_srcs})
  target_link_libraries("server"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF})

  add_executable("client" "client/client_exp2.cpp"
    ${dll_am_proto_srcs}
    ${dll_am_grpc_srcs})
  target_link_libraries("client"
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF})
endif()
# Library mode for comparison E1 (SOL baseline spec 2.4): the list used directly by N threads
add_executable("libraryRun" "libraryRun.cpp"
  ${dll_am_proto_srcs}
  ${dll_am_grpc_srcs})
target_link_libraries("libraryRun"
  ${_REFLECTION}
  ${_GRPC_GRPCPP}
  ${_PROTOBUF_LIBPROTOBUF})

# Copies the constantsfile.txt so that the application runs correctly
message("Copying constants.txt")
file(COPY ${CMAKE_CURRENT_SOURCE_DIR}/constants.txt
    DESTINATION ${CMAKE_CURRENT_BINARY_DIR})

  if (clientIgnore)
    MESSAGE("Clients will avoid calls to server1")
    target_compile_definitions(client PRIVATE CLIENTIGNORE1)
  endif()

option(DILI_TEST_BARRIER "Enable the RPC failure test barrier" OFF)
if(DILI_TEST_BARRIER AND TARGET server)
  target_compile_definitions(server PRIVATE DILI_TEST_BARRIER)
endif()
