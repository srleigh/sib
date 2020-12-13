cmake_minimum_required(VERSION 3.13)
project(sib VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
#set(CMAKE_C_COMPILER gcc-8)
#set(CMAKE_CXX_COMPILER g++-8)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

### Dependencies ###
add_subdirectory("lib/libuv")  # platform independent sockets (also file change notifications?)

set(CMAKE_CXX_FLAGS "-std=c++17")
set(CMAKE_CXX_FLAGS_RELEASE "")

### lz4 Target ###
add_library(l4z INTERFACE)
target_include_directories(l4z INTERFACE lib/l4z/lib)
target_sources(l4z INTERFACE
    lib/l4z/lib/lz4.c
    lib/l4z/lib/lz4hc.c)

### sibDeps Target ###
# Interface lib so that it can be compiled in release or debug mode in same cmake config
add_library(sibDeps INTERFACE)
target_link_libraries(sibDeps INTERFACE stdc++fs uv_a l4z)
target_include_directories(sibDeps INTERFACE 
    src
    lib                   # Reed-Solomon encoding
    lib/schifra           # command line parsing
    lib/cxxopts/include)  # json
target_sources(sibDeps INTERFACE
    src/blob.cpp
    src/blobs.cpp
    src/chunker.cpp
    src/compression.cpp
    src/cli.cpp
    src/localFs.cpp
    src/fileTree.cpp
    src/fileUtil.cpp
    src/hash.cpp
    src/log.cpp
    src/net.cpp
    src/peer.cpp
    src/peerId.cpp
    src/uvUdpCallbacks.cpp)

### Unit Test Target ###
add_executable(unitTest
    src/cliTest.cpp
    src/peerIdTest.cpp
    src/peerTest.cpp
    src/swarm.cpp
    src/schifra8BitAdapterTest.cpp
    src/testMain.cpp
    src/uvUdpTest.cpp)
target_link_libraries(unitTest PRIVATE sibDeps)
target_compile_options(unitTest PRIVATE -g)

### sib Target ###
add_executable(sib src/cliMain.cpp)
target_link_libraries(sib PRIVATE sibDeps)
target_compile_options(sib PRIVATE -O3)
set_property(TARGET sib PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)

### benchmark Target ###
add_executable(benchmark src/benchmarkMain.cpp src/swarm.cpp)
target_link_libraries(benchmark PRIVATE sibDeps)
target_compile_options(benchmark PRIVATE -O3)
set_property(TARGET benchmark PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
