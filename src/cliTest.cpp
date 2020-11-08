#include "cli.hpp"
#include "client.hpp"
#include "log.hpp"
#include "util.hpp"

#include <iostream>
#include <future>
#include <chrono>
#include <thread>
#include <filesystem>


void testInitServer(){
    std::cout << "## InitServer\n";
    Log::erase();
    const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob");
    const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");
    runServer(9200, std::bitset<8U>("11110000"), 1, 1, receiveFolder, syncDir, 1);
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
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob");
        const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");
        runServer(7100, std::bitset<8U>("11110000"), 1, 1, receiveFolder, syncDir, 200000);
    };
    auto clientThread = [](){
        Client client(7101);
        PeerId pId("127.0.0.1", 7100);
        client.setPeer(pId);
        client.sendExitCommand();  // just stop server
    };

    auto serverHandle = std::async(std::launch::async, serverThread);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for server to start up
    auto clientHandle = std::async(std::launch::async, clientThread);
    //clientThread();  // can switch server to main thread to debug easier

    const auto status = serverHandle.wait_for(std::chrono::seconds(1));
    if (status != std::future_status::ready) {
        LOG_ASSERT(false, "Server thread didn't exit");
    }
    
    std::cout << "Test passed\n";
}

void testSyncTwoPeers(){
    std::cout << "## SyncTwoPeers\n";
    Log::erase();

    const auto syncDir1 = std::filesystem::current_path().append("sibTemp/sync1");
    auto serverThread1 = [&](){
        const auto receiveFolder1 = std::filesystem::current_path().append("sibTemp/blob1");
        runServer(7201, std::bitset<8U>("11110000"), 1, 1, receiveFolder1, syncDir1, 200000);
    };
    const auto syncDir2 = std::filesystem::current_path().append("sibTemp/sync2");
    auto serverThread2 = [&](){
        const auto receiveFolder2 = std::filesystem::current_path().append("sibTemp/blob2");
        runServer(7202, std::bitset<8U>("00001111"), 1, 1, receiveFolder2, syncDir2, 200000);
    };
    auto clientThreadUpload = [](){
        Client client(7203);
        PeerId pId("127.0.0.1", 7201);
        client.setPeer(pId);
        client.sendUploadCommand();
    };
    auto clientThreadExit1 = [](){
        Client client(7203);
        PeerId pId("127.0.0.1", 7201);
        client.setPeer(pId);
        client.sendExitCommand();
    };
    auto clientThreadExit2 = [](){
        Client client(7203);
        PeerId pId("127.0.0.1", 7202);
        client.setPeer(pId);
        client.sendExitCommand();
    };

    //auto serverHandle1 = std::thread(serverThread1);
    //auto serverHandle2 = std::thread(serverThread2);
    auto serverHandle1 = std::async(std::launch::async, serverThread1);
    auto serverHandle2 = std::async(std::launch::async, serverThread2);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for server to start up

    writeSmallFile(syncDir1.string() + "/SyncTwoPeers.txt");

    auto clientHandle = std::async(std::launch::async, clientThreadUpload);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for file transfer
    //clientThreadUpload();  // can switch server to main thread to debug easier

    clientThreadExit1();
    clientThreadExit2();
    const auto status1 = serverHandle1.wait_for(std::chrono::seconds(1));
    if (status1 != std::future_status::ready) {
        LOG_ASSERT(false, "Server thread 1 didn't exit");
    }
    const auto status2 = serverHandle2.wait_for(std::chrono::seconds(1));
    if (status2 != std::future_status::ready) {
        LOG_ASSERT(false, "Server thread 2 didn't exit");
    }

    std::cout << "Test passed\n";
}
   

void testCli(){
    std::cout << "\n### testCli\n";
    testInitServer();
    testInitClient();
    testInitServerAndClient();
    testSyncTwoPeers();
}
