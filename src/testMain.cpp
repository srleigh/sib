#include "hash.hpp"
#include "cliTest.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "localFs.hpp"
#include "log.hpp"
#include "peerTest.hpp"
#include "peerIdTest.hpp"
#include "uvUdpTest.hpp"
#include "blob.hpp"
#include "net.hpp"

#include <iostream>
#include <cassert>
#include <chrono>

int main() {
    const auto startTime = std::chrono::system_clock::now(); 

    testLocalFs();
    testPeerId();
    testPeer();
    testCli();
    testNet();
    testBlob();
    testBlobs();
    testSchifra8BitAdapter();
    // !!! SOMETHING IS DEFINITELY WRONG WITH THIS TEST!!!
    // It has some memory corruption issue.  I am too lazy to fix right now, so I just put it last
    testUvUdpSockets();
    std::cout << "\n### All Tests passed!\n";

    const auto endTime = std::chrono::system_clock::now(); 
    const std::chrono::duration<double> elapsed_seconds = endTime - startTime;
    std::cout << "Total time: " << elapsed_seconds.count() << "s\n";

    return 0;
}






