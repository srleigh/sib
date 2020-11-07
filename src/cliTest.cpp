#include "cli.hpp"
#include "client.hpp"
#include "log.hpp"
#include <iostream>
#include <future>
#include <chrono>
#include <thread>


void testInitServer(){
    std::cout << "## InitServer\n";
    Log::erase();
    runServer(9200, std::bitset<8U>("11110000"), 1, 1);
    std::cout << "Test passed\n";
}

void testInitClient(){
    std::cout << "## InitClient\n";
    Log::erase();
    Client client(9001);
    std::cout << "Test passed\n";
}

void testInitServerAndClient(){
    std::cout << "## InitServerAndClient\n";
    Log::erase();

    auto serverThread = [](){
        runServer(7100, std::bitset<8U>("11110000"), 1, 1, 200000);
    };

    auto clientThread = [](){
        Client client(7101);
        PeerId pId("127.0.0.1", 7100);
        client.setPeer(pId);
        client.sendExitCommand();
    };

    auto serverHandle = std::thread(serverThread);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for server to start up
    //auto clientHandle = std::async(std::launch::async, clientThread);
    clientThread();  // can switch server to main thread to debug easier
    
    serverHandle.join();  // if thread never joins then test failed
    std::cout << "Test passed\n";
}
   

void testCli(){
    std::cout << "\n### testCli\n";
    testInitServer();
    testInitClient();
    testInitServerAndClient();
}
