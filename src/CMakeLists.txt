cmake_minimum_required(VERSION 3.10)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
set(CMAKE_C_COMPILER gcc-8)
set(CMAKE_CXX_COMPILER g++-8)

include_directories(.)
file(GLOB SOURCES "*.cpp")
add_executable(out ${SOURCES})
target_link_libraries(out curl)
target_link_libraries(out stdc++fs)
