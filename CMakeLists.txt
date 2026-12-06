cmake_minimum_required(VERSION 3.20)
project(trading_platform_cpp LANGUAGES CXX)

# C++20, no compiler extensions: the same code builds with MSVC (Windows) and GCC/Clang (Linux).
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

# Optimisation flags for low latency. Release builds tune for the CPU they are built on.
if(MSVC)
  # C4324: "structure was padded due to alignment specifier" - intended (cache-line alignment)
  add_compile_options(/W4 /permissive- /Zc:__cplusplus /EHsc /wd4324)
  set(CMAKE_CXX_FLAGS_RELEASE "/O2 /Oi /Ob3 /DNDEBUG /GL /arch:AVX2")
  set(CMAKE_EXE_LINKER_FLAGS_RELEASE "/LTCG /OPT:REF /OPT:ICF")
else()
  add_compile_options(-Wall -Wextra -Wpedantic)
  set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG -march=native -flto")
endif()

# ---- libraries (header-only)
add_library(tp_common INTERFACE)
target_include_directories(tp_common INTERFACE common/include)

if(WIN32)
  target_link_libraries(tp_common INTERFACE ws2_32) # Winsock, for tp/net
endif()

add_library(tp_engine INTERFACE)
target_include_directories(tp_engine INTERFACE exchange/engine/include)
target_link_libraries(tp_engine INTERFACE tp_common)

add_library(tp_md INTERFACE)
target_include_directories(tp_md INTERFACE exchange/md/include)
target_link_libraries(tp_md INTERFACE tp_common)

add_library(tp_exchange INTERFACE)
target_include_directories(tp_exchange INTERFACE exchange/sim/include)
target_link_libraries(tp_exchange INTERFACE tp_engine tp_md)

add_library(tp_broker INTERFACE)
target_include_directories(tp_broker INTERFACE broker/include)
target_link_libraries(tp_broker INTERFACE tp_common tp_md) # tp_md: the feed's wire format

# ---- the exchange and the broker
add_executable(exchange exchange/sim/main.cpp)
target_link_libraries(exchange PRIVATE tp_exchange)
add_executable(broker broker/app/main.cpp)
target_link_libraries(broker PRIVATE tp_broker)

# ---- tests (a tiny built-in test runner: no downloads, no framework to learn)
enable_testing()
add_executable(unit_tests
  tests/test_main.cpp
  tests/test_spsc_ring.cpp
  tests/test_seqlock.cpp
  tests/test_string_key_map.cpp
  tests/test_feed_handler.cpp
  tests/test_sor.cpp
  tests/test_hash_map.cpp
  tests/test_level_bitset.cpp
  tests/test_histogram.cpp
  tests/test_order_book.cpp
  tests/test_order_book_random.cpp
  tests/test_fix.cpp
  tests/test_md.cpp
  tests/test_exchange.cpp
  tests/test_broker.cpp)
target_link_libraries(unit_tests PRIVATE tp_exchange tp_broker)
add_test(NAME unit_tests COMMAND unit_tests)

# ---- benchmarks
add_executable(bench_engine bench/bench_engine.cpp)
target_link_libraries(bench_engine PRIVATE tp_engine)
add_executable(bench_handoff bench/bench_handoff.cpp)
target_link_libraries(bench_handoff PRIVATE tp_common)
