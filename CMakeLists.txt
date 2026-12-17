cmake_minimum_required(VERSION 3.28)

project(
    My_Mini_RPC
    VERSION 1.0.0
    DESCRIPTION "C++20 Linux RPC framework: epoll Reactor, multiplexed binary protocol, connection pooling and retry"
    LANGUAGES CXX
)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "My_Mini_RPC depends on epoll/eventfd/timerfd and supports Linux only. Windows users should build under WSL2.")
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)

set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/bin")
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib")
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/lib")

option(MMRPC_BUILD_EXAMPLES "Build examples" ON)
option(MMRPC_BUILD_TESTS "Build tests" ON)
option(MMRPC_BUILD_BENCHMARKS "Build benchmarks and the soak harness" ON)
option(MMRPC_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(MMRPC_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(MMRPC_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(MMRPC_WARNINGS_AS_ERRORS "Treat compiler warnings as errors" OFF)
option(MMRPC_BUILD_FUZZERS "Build libFuzzer parser/codec targets (Clang only)" OFF)
option(MMRPC_ENABLE_COVERAGE "Enable Clang source-based coverage instrumentation" OFF)

if(MMRPC_BUILD_FUZZERS AND NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "MMRPC_BUILD_FUZZERS currently requires Clang/libFuzzer.")
endif()

if(MMRPC_ENABLE_COVERAGE)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        message(FATAL_ERROR "MMRPC_ENABLE_COVERAGE currently requires Clang/llvm-profdata/llvm-cov.")
    endif()
    add_compile_options(-fprofile-instr-generate -fcoverage-mapping)
    add_link_options(-fprofile-instr-generate -fcoverage-mapping)
endif()

if(MMRPC_ENABLE_ASAN AND MMRPC_ENABLE_TSAN)
    message(FATAL_ERROR "ASan and TSan cannot be enabled in the same build.")
endif()

if(MMRPC_ENABLE_ASAN)
    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address)
endif()

if(MMRPC_ENABLE_TSAN)
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
    add_link_options(-fsanitize=thread)
endif()

if(MMRPC_ENABLE_UBSAN)
    # -fno-sanitize-recover turns UBSan findings into a hard abort so CI cannot
    # silently pass with printed-but-ignored undefined behaviour.
    add_compile_options(-fsanitize=undefined -fno-sanitize-recover=undefined
        -fno-omit-frame-pointer)
    add_link_options(-fsanitize=undefined -fno-sanitize-recover=undefined)
endif()

include(CTest)

# ---------------------------------------------------------------------------
# Shared helper functions.
# ---------------------------------------------------------------------------

# Warning set shared by libraries, apps and tests.
function(mmrpc_set_warnings target)
    target_compile_options(${target} PRIVATE
        -Wall
        -Wextra
        -Wpedantic
        -Wconversion
        -Wshadow
        -Wnon-virtual-dtor
    )
    if(MMRPC_WARNINGS_AS_ERRORS)
        target_compile_options(${target} PRIVATE -Werror)
    endif()
endfunction()

# mmrpc_add_unit_test(<name> <source>
#                      [LIBRARIES <lib>...]
#                      [INCLUDE_DIRS <dir>...]
#                      [TIMEOUT <seconds>]
#                      [LABELS <label>...])
function(mmrpc_add_unit_test name source)
    cmake_parse_arguments(NUT "" "TIMEOUT" "LIBRARIES;INCLUDE_DIRS;LABELS" ${ARGN})

    add_executable(${name} ${source})
    target_include_directories(${name} PRIVATE ${PROJECT_SOURCE_DIR}/tests)
    if(NUT_LIBRARIES)
        target_link_libraries(${name} PRIVATE ${NUT_LIBRARIES})
    endif()
    if(NUT_INCLUDE_DIRS)
        target_include_directories(${name} PRIVATE ${NUT_INCLUDE_DIRS})
    endif()
    mmrpc_set_warnings(${name})
    add_test(NAME ${name} COMMAND ${name})
    if(NUT_TIMEOUT)
        set_tests_properties(${name} PROPERTIES TIMEOUT ${NUT_TIMEOUT})
    endif()
    if(NUT_LABELS)
        set_tests_properties(${name} PROPERTIES LABELS ${NUT_LABELS})
    endif()
endfunction()

# mmrpc_add_integration_test(<name> <script> <timeout> [args...])
#
# The script starts its own processes, drives the scenario and exits non-zero
# on failure.
function(mmrpc_add_integration_test name script timeout)
    add_test(
        NAME ${name}
        COMMAND bash ${script} ${ARGN}
    )
    set_tests_properties(${name} PROPERTIES TIMEOUT ${timeout} LABELS integration)
endfunction()

# ---------------------------------------------------------------------------
# Libraries.
# ---------------------------------------------------------------------------

find_package(Threads REQUIRED)
find_package(Python3 REQUIRED COMPONENTS Interpreter)

add_library(mmrpc_base
    src/base/status.cpp
    src/base/worker_pool.cpp
)
add_library(MMRPC::base ALIAS mmrpc_base)
target_include_directories(mmrpc_base PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_compile_features(mmrpc_base PUBLIC cxx_std_20)
mmrpc_set_warnings(mmrpc_base)

add_library(mmrpc_json
    src/json/value.cpp
)
add_library(MMRPC::json ALIAS mmrpc_json)
target_include_directories(mmrpc_json PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_link_libraries(mmrpc_json PUBLIC MMRPC::base)
target_compile_features(mmrpc_json PUBLIC cxx_std_20)
mmrpc_set_warnings(mmrpc_json)

add_library(mmrpc_net
    src/net/acceptor.cpp
    src/net/buffer.cpp
    src/net/channel.cpp
    src/net/connector.cpp
    src/net/epoll_poller.cpp
    src/net/event_loop.cpp
    src/net/event_loop_thread.cpp
    src/net/event_loop_thread_pool.cpp
    src/net/inet_address.cpp
    src/net/poller.cpp
    src/net/socket.cpp
    src/net/tcp_client.cpp
    src/net/tcp_connection.cpp
    src/net/tcp_server.cpp
    src/net/timer.cpp
    src/net/timer_queue.cpp
)
add_library(MMRPC::net ALIAS mmrpc_net)
target_include_directories(mmrpc_net PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_link_libraries(mmrpc_net PUBLIC MMRPC::base Threads::Threads)
target_compile_features(mmrpc_net PUBLIC cxx_std_20)
mmrpc_set_warnings(mmrpc_net)

# C++20 Task is header-only; the target exposes include paths and dependencies.
add_library(mmrpc_coroutine INTERFACE)
add_library(MMRPC::coroutine ALIAS mmrpc_coroutine)
target_link_libraries(mmrpc_coroutine INTERFACE MMRPC::base MMRPC::net)

set(MMRPC_RPC_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
set(MMRPC_RPC_METADATA_SCHEMA_HEADER
    "${MMRPC_RPC_GENERATED_DIR}/mmrpc/rpc/rpc_metadata_schema.h"
)
add_custom_command(
    OUTPUT "${MMRPC_RPC_METADATA_SCHEMA_HEADER}"
    COMMAND ${Python3_EXECUTABLE}
            ${CMAKE_CURRENT_SOURCE_DIR}/tools/generate_rpc_metadata_schema.py
            --proto ${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_metadata.proto
            --out "${MMRPC_RPC_METADATA_SCHEMA_HEADER}"
    DEPENDS
        ${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_metadata.proto
        ${CMAKE_CURRENT_SOURCE_DIR}/tools/generate_rpc_metadata_schema.py
    VERBATIM
)
add_custom_target(mmrpc_rpc_metadata_schema DEPENDS "${MMRPC_RPC_METADATA_SCHEMA_HEADER}")

add_library(mmrpc_rpc
    ${MMRPC_RPC_METADATA_SCHEMA_HEADER}
    src/rpc/admin_server.cpp
    src/rpc/connection_pool.cpp
    src/rpc/metadata_codec.cpp
    src/rpc/pending_call.cpp
    src/rpc/rpc_channel.cpp
    src/rpc/rpc_codec.cpp
    src/rpc/rpc_server.cpp
    src/rpc/rpc_service_registry.cpp
    src/rpc/service_discovery.cpp
    src/rpc/wire_protocol.cpp
)
add_library(MMRPC::rpc ALIAS mmrpc_rpc)
add_dependencies(mmrpc_rpc mmrpc_rpc_metadata_schema)
target_include_directories(mmrpc_rpc PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${MMRPC_RPC_GENERATED_DIR}>
)
target_link_libraries(mmrpc_rpc PUBLIC MMRPC::base MMRPC::json MMRPC::net MMRPC::coroutine)
target_compile_features(mmrpc_rpc PUBLIC cxx_std_20)
mmrpc_set_warnings(mmrpc_rpc)

# ---------------------------------------------------------------------------
# Examples.
# ---------------------------------------------------------------------------

if(MMRPC_BUILD_EXAMPLES)
    add_executable(mmrpc_echo_server examples/echo_server.cpp)
    target_link_libraries(mmrpc_echo_server PRIVATE MMRPC::net)
    mmrpc_set_warnings(mmrpc_echo_server)

    add_executable(mmrpc_echo_client examples/echo_client.cpp)
    target_link_libraries(mmrpc_echo_client PRIVATE MMRPC::base Threads::Threads)
    mmrpc_set_warnings(mmrpc_echo_client)

    add_executable(mmrpc_rpc_codec_demo examples/rpc_codec_demo.cpp)
    target_link_libraries(mmrpc_rpc_codec_demo PRIVATE MMRPC::rpc)
    mmrpc_set_warnings(mmrpc_rpc_codec_demo)

    add_executable(mmrpc_rpc_frame_echo_server examples/rpc_frame_echo_server.cpp)
    target_link_libraries(mmrpc_rpc_frame_echo_server PRIVATE MMRPC::rpc MMRPC::net)
    mmrpc_set_warnings(mmrpc_rpc_frame_echo_server)

    add_executable(mmrpc_rpc_frame_echo_client examples/rpc_frame_echo_client.cpp)
    target_link_libraries(mmrpc_rpc_frame_echo_client PRIVATE MMRPC::rpc Threads::Threads)
    mmrpc_set_warnings(mmrpc_rpc_frame_echo_client)

    add_executable(mmrpc_rpc_server examples/rpc_server.cpp)
    target_link_libraries(mmrpc_rpc_server PRIVATE MMRPC::rpc MMRPC::net)
    mmrpc_set_warnings(mmrpc_rpc_server)

    add_executable(mmrpc_rpc_client examples/rpc_client.cpp)
    target_link_libraries(mmrpc_rpc_client PRIVATE MMRPC::rpc MMRPC::net Threads::Threads)
    mmrpc_set_warnings(mmrpc_rpc_client)

    add_executable(mmrpc_rpc_async_server examples/rpc_async_server.cpp)
    target_link_libraries(mmrpc_rpc_async_server PRIVATE MMRPC::rpc MMRPC::net)
    mmrpc_set_warnings(mmrpc_rpc_async_server)

    add_executable(mmrpc_rpc_async_client examples/rpc_async_client.cpp)
    target_link_libraries(mmrpc_rpc_async_client PRIVATE MMRPC::rpc MMRPC::net Threads::Threads)
    mmrpc_set_warnings(mmrpc_rpc_async_client)

    add_executable(mmrpc_rpc_pool_client examples/rpc_pool_client.cpp)
    target_link_libraries(mmrpc_rpc_pool_client PRIVATE MMRPC::rpc MMRPC::net Threads::Threads)
    mmrpc_set_warnings(mmrpc_rpc_pool_client)

    add_executable(mmrpc_rpc_reconnect_client examples/rpc_reconnect_client.cpp)
    target_link_libraries(mmrpc_rpc_reconnect_client PRIVATE MMRPC::rpc MMRPC::net Threads::Threads)
    mmrpc_set_warnings(mmrpc_rpc_reconnect_client)
endif()

# ---------------------------------------------------------------------------
# Tests.
# ---------------------------------------------------------------------------

if(MMRPC_BUILD_TESTS AND BUILD_TESTING)
    set(MMRPC_UNIT_TESTS
        "status:base"
        "buffer:net"
        "event_loop:net"
        "rpc_codec:rpc"
        "rpc_codec_stream:rpc"
        "rpc_codec_error:rpc"
        "metadata_codec:rpc"
        "rpc_service_registry:rpc"
        "pending_call:rpc,threads"
        "cancellation:base,threads"
        "worker_pool:base,threads"
        "task:coroutine,threads"
        "service_discovery:rpc,threads"
        "latency_histogram:rpc"
        "connection_pool:rpc,net,threads"
        "graceful_shutdown:rpc,net,threads"
        "retry_throttle:rpc,net,threads"
        "server_observability:rpc,net,threads"
        "server_protection:rpc,net,threads"
    )
    foreach(entry IN LISTS MMRPC_UNIT_TESTS)
        string(REPLACE ":" ";" parts "${entry}")
        list(GET parts 0 test_name)
        list(GET parts 1 lib_keys)
        string(REPLACE "," ";" lib_key_list "${lib_keys}")
        set(libraries)
        foreach(lib_key IN LISTS lib_key_list)
            if(lib_key STREQUAL "base")
                list(APPEND libraries MMRPC::base)
            elseif(lib_key STREQUAL "net")
                list(APPEND libraries MMRPC::net)
            elseif(lib_key STREQUAL "rpc")
                list(APPEND libraries MMRPC::rpc)
            elseif(lib_key STREQUAL "coroutine")
                list(APPEND libraries MMRPC::coroutine)
            elseif(lib_key STREQUAL "threads")
                list(APPEND libraries Threads::Threads)
            else()
                message(FATAL_ERROR "Unknown library key '${lib_key}' for test ${test_name}")
            endif()
        endforeach()
        mmrpc_add_unit_test(mmrpc_${test_name}_test tests/${test_name}_test.cpp
            LIBRARIES ${libraries})
    endforeach()

    # In-process RPC integration: a real RpcServer + RpcChannel over 127.0.0.1
    # asserting terminal states and callback counts under timeout / cancel /
    # disconnect / reconnect / multiplexing.
    mmrpc_add_unit_test(mmrpc_rpc_integration_test tests/rpc_integration_test.cpp
        LIBRARIES MMRPC::rpc MMRPC::net Threads::Threads
        TIMEOUT 60 LABELS integration)

    if(MMRPC_BUILD_EXAMPLES)
        mmrpc_add_integration_test(mmrpc_echo_integration_test
            ${PROJECT_SOURCE_DIR}/scripts/run_echo_demo.sh 10
            $<TARGET_FILE:mmrpc_echo_server> $<TARGET_FILE:mmrpc_echo_client> 18889 "integration-message")
        mmrpc_add_integration_test(mmrpc_rpc_frame_integration_test
            ${PROJECT_SOURCE_DIR}/scripts/run_rpc_frame_demo.sh 10
            $<TARGET_FILE:mmrpc_rpc_frame_echo_server> $<TARGET_FILE:mmrpc_rpc_frame_echo_client> 18891)
        mmrpc_add_integration_test(mmrpc_rpc_call_integration_test
            ${PROJECT_SOURCE_DIR}/scripts/run_rpc_call_demo.sh 20
            $<TARGET_FILE:mmrpc_rpc_server> $<TARGET_FILE:mmrpc_rpc_client> 18893)
        mmrpc_add_integration_test(mmrpc_rpc_async_integration_test
            ${PROJECT_SOURCE_DIR}/scripts/run_rpc_async_demo.sh 20
            $<TARGET_FILE:mmrpc_rpc_async_server> $<TARGET_FILE:mmrpc_rpc_async_client> 18895)
        mmrpc_add_integration_test(mmrpc_rpc_pool_integration_test
            ${PROJECT_SOURCE_DIR}/scripts/run_rpc_pool_demo.sh 25
            $<TARGET_FILE:mmrpc_rpc_server> $<TARGET_FILE:mmrpc_rpc_pool_client> 18897
            ${PROJECT_SOURCE_DIR}/config/services.json)
        mmrpc_add_integration_test(mmrpc_rpc_reconnect_integration_test
            ${PROJECT_SOURCE_DIR}/scripts/run_rpc_reconnect_demo.sh 25
            $<TARGET_FILE:mmrpc_rpc_server> $<TARGET_FILE:mmrpc_rpc_reconnect_client> 18899)
    endif()
endif()

# ---------------------------------------------------------------------------
# Benchmarks and soak harness.
# ---------------------------------------------------------------------------

if(MMRPC_BUILD_BENCHMARKS)
    add_executable(mmrpc_loop_bench benchmarks/loop_scalability_bench.cpp)
    target_link_libraries(mmrpc_loop_bench PRIVATE MMRPC::rpc MMRPC::net)
    mmrpc_set_warnings(mmrpc_loop_bench)
    add_executable(mmrpc_pool_bench benchmarks/pool_retry_bench.cpp)
    target_link_libraries(mmrpc_pool_bench PRIVATE MMRPC::rpc MMRPC::net Threads::Threads)
    mmrpc_set_warnings(mmrpc_pool_bench)
    add_executable(mmrpc_soak benchmarks/soak.cpp)
    target_link_libraries(mmrpc_soak PRIVATE MMRPC::rpc MMRPC::net Threads::Threads)
    mmrpc_set_warnings(mmrpc_soak)
endif()

if(MMRPC_BUILD_FUZZERS)
    add_executable(mmrpc_rpc_codec_fuzz fuzz/rpc_codec_fuzz.cpp)
    target_link_libraries(mmrpc_rpc_codec_fuzz PRIVATE MMRPC::rpc)
    target_compile_options(mmrpc_rpc_codec_fuzz PRIVATE -fsanitize=fuzzer,address,undefined -fno-omit-frame-pointer)
    target_link_options(mmrpc_rpc_codec_fuzz PRIVATE -fsanitize=fuzzer,address,undefined)
    mmrpc_set_warnings(mmrpc_rpc_codec_fuzz)
endif()
