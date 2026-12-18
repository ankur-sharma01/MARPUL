cmake_minimum_required(VERSION 3.16)
project(marpul VERSION 0.2.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(MARPUL_BUILD_TESTS "Build the correctness tests" ON)
option(MARPUL_BUILD_BENCH "Build the benchmarks" ON)
option(MARPUL_WERROR "Treat warnings as errors (used in CI)" OFF)
set(MARPUL_SANITIZE "" CACHE STRING
    "Sanitizers for tests/benchmarks, e.g. thread  |  address,undefined  (empty = none)")

find_package(Threads REQUIRED)

# --- header-only library -----------------------------------------------------
add_library(marpul INTERFACE)
add_library(marpul::marpul ALIAS marpul)
target_include_directories(marpul INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>)
target_compile_features(marpul INTERFACE cxx_std_17)
target_link_libraries(marpul INTERFACE Threads::Threads)

# --- warnings and sanitizers for our own targets ------------------------------
add_library(marpul_build_flags INTERFACE)
target_compile_options(marpul_build_flags INTERFACE -Wall -Wextra -Wpedantic)
if(MARPUL_WERROR)
  target_compile_options(marpul_build_flags INTERFACE -Werror)
endif()
if(MARPUL_SANITIZE)
  message(STATUS "marpul: sanitizers enabled: ${MARPUL_SANITIZE}")
  target_compile_options(marpul_build_flags INTERFACE
    -fsanitize=${MARPUL_SANITIZE} -fno-omit-frame-pointer -g -O1)
  target_link_options(marpul_build_flags INTERFACE -fsanitize=${MARPUL_SANITIZE})
endif()

# --- tests -------------------------------------------------------------------
if(MARPUL_BUILD_TESTS)
  enable_testing()
  add_executable(ring_buffer_test tests/ring_buffer_test.cpp)
  target_link_libraries(ring_buffer_test PRIVATE marpul marpul_build_flags)
  add_test(NAME ring_buffer_test COMMAND ring_buffer_test)
  if(MARPUL_SANITIZE)
    # Sanitized builds are 5-20x slower: shrink the stress workload.
    set_tests_properties(ring_buffer_test PROPERTIES ENVIRONMENT "MARPUL_TEST_SCALE=0.05")
  endif()
endif()

# --- benchmarks --------------------------------------------------------------
if(MARPUL_BUILD_BENCH)
  foreach(b ring_buffer_bench throughput_bench)
    add_executable(${b} bench/${b}.cpp)
    target_include_directories(${b} PRIVATE bench)
    target_link_libraries(${b} PRIVATE marpul marpul_build_flags)
  endforeach()
endif()

