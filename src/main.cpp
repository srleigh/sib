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
    testUvUdpSockets();
    testPeer();
    std::cout << "\n### All Tests passed!\n";
    return 0;
}






