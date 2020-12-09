cmake_minimum_required(VERSION 3.10)
project(sib VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
#set(CMAKE_C_COMPILER gcc-8)
#set(CMAKE_CXX_COMPILER g++-8)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

### Dependencies ###
add_subdirectory("lib/libuv")               # platform independent sockets (also file change notifications?)
include_directories("lib/schifra")          # Reed-Solomon encoding
include_directories("lib/cxxopts/include")  # command line parsing
include_directories("lib")                  # json

### lz4 Target ###
add_library(l4z
    lib/l4z/lib/lz4.c
    lib/l4z/lib/lz4hc.c)
target_include_directories(l4z PUBLIC lib/l4z/lib)

include_directories("src")

set(targetSrc 
    src/blob.cpp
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
    ${targetSrc}
    src/cliTest.cpp
    src/peerIdTest.cpp
    src/peerTest.cpp
    src/swarm.cpp
    src/schifra8BitAdapterTest.cpp
    src/testMain.cpp
    src/uvUdpTest.cpp)
target_link_libraries(unitTest PRIVATE stdc++fs uv_a l4z)
target_compile_options(unitTest PRIVATE -g)

### sib Target ###
add_executable(sib ${targetSrc} src/cliMain.cpp)
target_link_libraries(sib PRIVATE stdc++fs uv_a l4z)
target_compile_options(sib PRIVATE -O3)
set_property(TARGET sib PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)

### benchmark Target ###
add_link_options(-pg)
add_executable(benchmark ${targetSrc} src/benchmarkMain.cpp src/swarm.cpp)
target_link_libraries(benchmark PRIVATE stdc++fs uv_a l4z)
target_compile_options(benchmark PRIVATE -O3 -pg)
set_property(TARGET benchmark PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)
