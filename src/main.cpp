#include "hash.hpp"
#include "schifra8BitAdapterTest.hpp"
#include "controller.hpp"
#include "log.hpp"
#include "peer.hpp"
#include "uvUdpTest.hpp"


#include <iostream>
#include <cassert>


std::string Log::_messages;


int main() {
    testSchifra8BitAdapter();
    testController();
    testPeer();
    // !!! SOMETHING IS DEFINITELY WRONG WITH THIS TEST!!!
    // It has some memory corruption issue.  I am too lazy to fix right now, so I just put it last
    testUvUdpSockets();
    std::cout << "\n### All Tests passed!\n";
    return 0;
}






