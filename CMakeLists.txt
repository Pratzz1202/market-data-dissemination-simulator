cmake_minimum_required(VERSION 3.20)
project(mdd_sim VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Default single-configuration benchmarks to an optimized build.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(MDD_SIM_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(MDD_SIM_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)

if(MDD_SIM_ENABLE_ASAN)
  add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address)
endif()

if(MDD_SIM_ENABLE_UBSAN)
  add_compile_options(-fsanitize=undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=undefined)
endif()

# Prefer the package config to avoid duplicate protobuf targets on Homebrew.
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
  set(protobuf_MODULE_COMPATIBLE TRUE)
  find_package(Protobuf REQUIRED)
endif()
find_package(gRPC CONFIG REQUIRED)
find_package(Threads REQUIRED)

set(PROTO_SRC_DIR ${CMAKE_CURRENT_SOURCE_DIR}/proto)
set(PROTO_OUT_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${PROTO_OUT_DIR})

set(PROTO_FILE ${PROTO_SRC_DIR}/mdd.proto)
set(PROTO_CC ${PROTO_OUT_DIR}/mdd.pb.cc)
set(PROTO_H ${PROTO_OUT_DIR}/mdd.pb.h)
set(GRPC_CC ${PROTO_OUT_DIR}/mdd.grpc.pb.cc)
set(GRPC_H ${PROTO_OUT_DIR}/mdd.grpc.pb.h)

add_custom_command(
  OUTPUT ${PROTO_CC} ${PROTO_H} ${GRPC_CC} ${GRPC_H}
  COMMAND $<TARGET_FILE:protobuf::protoc>
  ARGS
    --proto_path=${PROTO_SRC_DIR}
    --cpp_out=${PROTO_OUT_DIR}
    --grpc_out=${PROTO_OUT_DIR}
    --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
    ${PROTO_FILE}
  DEPENDS ${PROTO_FILE}
  VERBATIM
)

add_library(mdd_proto STATIC ${PROTO_CC} ${GRPC_CC})
target_include_directories(mdd_proto PUBLIC ${PROTO_OUT_DIR} ${PROTO_SRC_DIR})
target_link_libraries(mdd_proto PUBLIC protobuf::libprotobuf gRPC::grpc++ gRPC::grpc Threads::Threads)

add_library(mdd_common STATIC
  common/logging.cpp
  common/metrics.cpp
  common/config_loader.cpp
  common/recording.cpp
)
target_include_directories(mdd_common PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${PROTO_OUT_DIR})
target_link_libraries(mdd_common PUBLIC mdd_proto)

add_library(mdd_server_lib STATIC
  server/instrument_config.cpp
  server/order_book.cpp
  server/simulator.cpp
  server/subscription_manager.cpp
  server/publisher.cpp
  server/market_data_service.cpp
)
target_include_directories(mdd_server_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${PROTO_OUT_DIR})
target_link_libraries(mdd_server_lib PUBLIC mdd_common)

add_library(mdd_client_lib STATIC
  client/order_book_view.cpp
  client/apply_engine.cpp
  client/client_session.cpp
)
target_include_directories(mdd_client_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${PROTO_OUT_DIR})
target_link_libraries(mdd_client_lib PUBLIC mdd_common)

add_executable(mdd_server server/main.cpp)
target_link_libraries(mdd_server PRIVATE mdd_server_lib)

add_executable(mdd_client client/main.cpp)
target_link_libraries(mdd_client PRIVATE mdd_client_lib)

add_executable(mdd_loadtest tools/loadtest.cpp tools/metrics_client.cpp)
target_link_libraries(mdd_loadtest PRIVATE mdd_client_lib mdd_server_lib)

add_executable(mdd_snapshot_bench tools/snapshot_bench.cpp)
target_link_libraries(mdd_snapshot_bench PRIVATE mdd_client_lib mdd_server_lib)

add_executable(mdd_replay tools/replay.cpp)
target_link_libraries(mdd_replay PRIVATE mdd_server_lib)

include(CTest)
if(BUILD_TESTING)
  find_package(Python3 COMPONENTS Interpreter)
  if(Python3_Interpreter_FOUND)
    add_test(NAME test_cli COMMAND ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_cli.py $<TARGET_FILE:mdd_client> $<TARGET_FILE:mdd_loadtest>)
    add_test(NAME test_replay COMMAND ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_replay.py $<TARGET_FILE:mdd_replay>
      $<TARGET_FILE:protobuf::protoc> ${PROTO_SRC_DIR})
    set_tests_properties(test_cli test_replay PROPERTIES TIMEOUT 20)
  endif()
  function(mdd_test name)
    add_executable(${name} tests/${name}.cpp)
    target_link_libraries(${name} PRIVATE ${ARGN})
    add_test(NAME ${name} COMMAND ${name})
  endfunction()

  mdd_test(test_measurements mdd_server_lib)
  target_sources(test_measurements PRIVATE tools/metrics_client.cpp)
  mdd_test(test_recovery mdd_client_lib mdd_server_lib)
  mdd_test(test_stream_lifecycle mdd_client_lib)
  mdd_test(test_client_apply mdd_client_lib)
  mdd_test(test_integration mdd_server_lib mdd_client_lib)
  mdd_test(test_recording mdd_common)
  foreach(name IN ITEMS test_order_book test_replay_determinism test_publisher
                        test_subscription_manager test_config_loader)
    mdd_test(${name} mdd_server_lib)
  endforeach()
  set_tests_properties(test_stream_lifecycle PROPERTIES TIMEOUT 20)
  set_tests_properties(test_integration PROPERTIES TIMEOUT 45)
  set_tests_properties(test_publisher PROPERTIES TIMEOUT 15)

  add_executable(test_fanout tests/test_fanout.cpp)
  target_include_directories(test_fanout PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  add_test(NAME test_fanout COMMAND test_fanout)
endif()
