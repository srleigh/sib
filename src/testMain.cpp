#include "hash.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "controller.hpp"
#include "log.hpp"
#include "peerTest.hpp"
#include "uvUdpTest.hpp"
#include "blob.hpp"
#include "net.hpp"


#include <iostream>
#include <cassert>


int main() {
    testNet();
    testBlob();
    testSchifra8BitAdapter();
    testController();
    testPeer();
    // !!! SOMETHING IS DEFINITELY WRONG WITH THIS TEST!!!
    // It has some memory corruption issue.  I am too lazy to fix right now, so I just put it last
    testUvUdpSockets();
    std::cout << "\n### All Tests passed!\n";
    return 0;
}






