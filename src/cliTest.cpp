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
    PeerId pId("127.0.0.1", 9200);
    pId._accountNum = 1;
    pId._peerNum = 1;
    pId._shards = std::bitset<8U>("11110000");
    runServer(pId, receiveFolder, syncDir, {}, 1);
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
        PeerId pId("127.0.0.1", 7100);
        pId._accountNum = 1;
        pId._peerNum = 1;
        pId._shards = std::bitset<8U>("11110000");
        runServer(pId, receiveFolder, syncDir, {}, 100000);
    };
    auto clientThread = [](){
        Client client(7101);
        PeerId pId("127.0.0.1", 7100);
        client.setPeer(pId);
        client.sendExitCommand();  // just stop server
    };

    auto serverHandle = std::async(std::launch::async, serverThread);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for server to start up
    clientThread();

    const auto status = serverHandle.wait_for(std::chrono::seconds(1));
    if (status != std::future_status::ready) {
        LOG_ASSERT(false, "Server thread didn't exit");
    }
    
    std::cout << "Test passed\n";
}

void testSyncTwoPeers(){
    std::cout << "## SyncTwoPeers\n";
    Log::erase();

    PeerId pId1("127.0.0.1", 7201);
    pId1._accountNum = 1;
    pId1._peerNum = 1;
    pId1._shards = std::bitset<8U>("00000000");

    PeerId pId2("127.0.0.1", 7202);
    pId2._accountNum = 1;
    pId2._peerNum = 2;
    pId2._shards = std::bitset<8U>("11111111");

    const auto syncDir1 = std::filesystem::current_path().append("sibTemp/sync1");
    auto serverThread1 = [&](){
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob1");
        runServer(pId1, receiveFolder, syncDir1, {pId2}, 100000);
    };
    const auto syncDir2 = std::filesystem::current_path().append("sibTemp/sync2");
    auto serverThread2 = [&](){
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob2");
        runServer(pId2, receiveFolder, syncDir2, {pId1}, 100000);
    };

    auto serverHandle1 = std::async(std::launch::async, serverThread1);
    auto serverHandle2 = std::async(std::launch::async, serverThread2);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for servers to start up

    std::filesystem::path sendFile = syncDir1;
    sendFile /= "SyncTwoPeers.txt";
    writeSmallFile(sendFile);

    Client client(7203);
    client.setPeer({"127.0.0.1", 7201});
    client.sendUploadCommand();
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));  // give some time for file transfer

    client.setPeer({"127.0.0.1", 7202});
    client.sendDownloadCommand();
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));  // give some time for file transfer

    client.sendExitCommand();
    client.setPeer({"127.0.0.1", 7201});
    client.sendExitCommand();
    const auto status1 = serverHandle1.wait_for(std::chrono::seconds(1));
    if (status1 != std::future_status::ready) {
        LOG_ASSERT(false, "Server thread 1 didn't exit");
    }
    const auto status2 = serverHandle2.wait_for(std::chrono::seconds(1));
    if (status2 != std::future_status::ready) {
        LOG_ASSERT(false, "Server thread 2 didn't exit");
    }

    std::filesystem::path receivedFile = syncDir2;
    receivedFile /= "SyncTwoPeers.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    std::cout << "Test passed\n";
}
   

void testCli(){
    std::cout << "\n### testCli\n";
    testInitServer();
    testInitClient();
    testInitServerAndClient();
    testSyncTwoPeers();
}
