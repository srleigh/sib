cmake_minimum_required(VERSION 3.10)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
#set(CMAKE_C_COMPILER gcc-8)
#set(CMAKE_CXX_COMPILER g++-8)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Dependencies
add_subdirectory("lib/libuv")  # platform independent sockets (also file change notifications?)
include_directories("lib/schifra")  # Reed-Solomon encoding
include_directories("lib/cxxopts/include")  # command line parsing

include_directories("lib")
include_directories("src")

add_executable(unitTest 
    src/blob.cpp
    src/chunker.cpp
    src/cli.cpp
    src/cliTest.cpp
    src/client.cpp
    src/controller.cpp
    src/fileTree.cpp
    src/hash.cpp
    src/log.cpp
    src/net.cpp
    src/peer.cpp
    src/peerTest.cpp
    src/schifra8BitAdapterTest.cpp
    src/testMain.cpp
    src/uvUdpCallbacks.cpp
    src/uvUdpTest.cpp
)
target_link_libraries(unitTest stdc++fs uv_a)
#set_property(TARGET out PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)

add_executable(sib 
    src/blob.cpp
    src/chunker.cpp
    src/cli.cpp
    src/client.cpp
    src/cliMain.cpp
    src/controller.cpp
    src/fileTree.cpp
    src/hash.cpp
    src/log.cpp
    src/net.cpp
    src/peer.cpp
    src/uvUdpCallbacks.cpp
)
target_link_libraries(sib stdc++fs uv_a)
target_compile_definitions(sib PRIVATE O3)
