cmake_minimum_required(VERSION 3.10)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
#set(CMAKE_C_COMPILER gcc-8)
#set(CMAKE_CXX_COMPILER g++-8)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_subdirectory("libuv")

include_directories(.)
include_directories("./schifra")
add_executable(unitTest 
    blob.cpp
    chunker.cpp
    controller.cpp
    fileTree.cpp
    hash.cpp
    log.cpp
    net.cpp
    peer.cpp
    peerTest.cpp
    schifra8BitAdapterTest.cpp
    testMain.cpp
    uvUdpCallbacks.cpp
    uvUdpTest.cpp
)
target_link_libraries(unitTest stdc++fs uv_a)
#set_property(TARGET out PROPERTY INTERPROCEDURAL_OPTIMIZATION TRUE)

add_executable(sib 
    blob.cpp
    chunker.cpp
    cli.cpp
    controller.cpp
    fileTree.cpp
    hash.cpp
    log.cpp
    net.cpp
    peer.cpp
    uvUdpCallbacks.cpp
)
target_link_libraries(sib stdc++fs uv_a)
