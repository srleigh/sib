#include "cli.hpp"
#include "log.hpp"
#include "util.hpp"

#include <iostream>
#include <future>
#include <chrono>
#include <thread>
#include <filesystem>

namespace{
void testClient(){
    std::cout << "## Client\n";
    Client client(9100);
    PeerId peerId;
    client.setPeer(peerId);
    client.sendUploadCommand();
    std::cout << "Test passed\n";
}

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
    unsigned int portBase = 7600;

    auto serverThread = [=](){
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob");
        const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");
        PeerId pId("127.0.0.1", portBase);
        pId._accountNum = 1;
        pId._peerNum = 1;
        pId._shards = std::bitset<8U>("11110000");
        runServer(pId, receiveFolder, syncDir, {}, 100000);
    };
    auto clientThread = [=](){
        Client client(portBase+1);
        PeerId pId("127.0.0.1", portBase);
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

void testSyncThreePeers(){
    std::cout << "## SyncThreePeers\n";
    Log::erase();
    const auto sibTemp = std::filesystem::current_path().append("sibTemp");
    std::filesystem::remove_all(sibTemp);

    unsigned int portBase = 7700;

    PeerId pId1("127.0.0.1", portBase+1, std::bitset<8U>("00000000"), 1U);
    PeerId pId2("127.0.0.1", portBase+2, std::bitset<8U>("11111111"), 2U);
    PeerId pId3("127.0.0.1", portBase+3, std::bitset<8U>("00000000"), 3U);

    const auto syncDir1 = std::filesystem::current_path().append("sibTemp/sync1");
    auto serverThread1 = [=](){
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob1");
        runServer(pId1, receiveFolder, syncDir1, {pId2, pId3}, 100000);
    };
    const auto syncDir2 = std::filesystem::current_path().append("sibTemp/sync2");
    auto serverThread2 = [=](){
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob2");
        runServer(pId2, receiveFolder, syncDir2, {pId1, pId3}, 100000);
    };
    const auto syncDir3 = std::filesystem::current_path().append("sibTemp/sync3");
    auto serverThread3 = [=](){
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob3");
        runServer(pId3, receiveFolder, syncDir3, {pId1, pId2}, 100000);
    };

    auto serverHandle1 = std::async(std::launch::async, serverThread1);
    auto serverHandle2 = std::async(std::launch::async, serverThread2);
    auto serverHandle3 = std::async(std::launch::async, serverThread3);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for servers to start up

    std::filesystem::path sendFile = syncDir1;
    sendFile /= "SyncThreePeers.txt";
    writeSmallFile(sendFile);

    Client client(portBase+4);
    client.setPeer({"127.0.0.1", portBase+1});
    client.sendUploadCommand();
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));  // give some time for file transfer

    client.setPeer({"127.0.0.1", portBase+3});
    client.sendDownloadCommand();
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));  // give some time for file transfer

    client.sendExitCommand();
    client.setPeer({"127.0.0.1", portBase+1});
    client.sendExitCommand();
    client.setPeer({"127.0.0.1", portBase+2});
    client.sendExitCommand();
    const auto status1 = serverHandle1.wait_for(std::chrono::seconds(1));
    if (status1 != std::future_status::ready)
        LOG_ASSERT(false, "Server thread 1 didn't exit");
    const auto status2 = serverHandle2.wait_for(std::chrono::seconds(1));
    if (status2 != std::future_status::ready)
        LOG_ASSERT(false, "Server thread 2 didn't exit");
    const auto status3 = serverHandle3.wait_for(std::chrono::seconds(1));
    if (status3 != std::future_status::ready)
        LOG_ASSERT(false, "Server thread 3 didn't exit");

    std::filesystem::path receivedFile = syncDir3;
    receivedFile /= "SyncThreePeers.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");
    LOG_ASSERT(false, "poop");

    std::cout << "Test passed\n";
}


void callMain(std::vector<std::string> args){
    int argc = args.size() + 1;
    const char* argv[args.size()+1];
    
    for (int i = 0; i<args.size(); i++)
        argv[i+1] = args[i].c_str();
    cliMain(argc, argv);
}


auto callMainThreaded(std::vector<std::string> args) -> auto{
    return std::async(std::launch::async, callMain, args);
}


void testCliPrintHelp(){
    std::cout << "## CliPrintHelp\n";
    Log::erase();
    callMain({"-h"});
    std::cout << "Test passed\n";
}


void testCliStartStopServer(){
    std::cout << "## CliStartStopServer\n";
    Log::erase();
    
    auto serverHandle = callMainThreaded({"--server", "--shards", "11110000", "--port", "9910"});
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    callMain({"--command", "exit", "--port", "9910"});    

    auto status = serverHandle.wait_for(std::chrono::seconds(1));
    if (status != std::future_status::ready)
        LOG_ASSERT(false, "Server thread didn't exit");

    std::cout << "Test passed\n";
}

}  // namespace

void testCli(){
    std::cout << "\n### testCli\n";
    testCliPrintHelp();
    testClient();
    testInitServer();
    testInitClient();
    testCliStartStopServer();
    testInitServerAndClient();
    testSyncThreePeers();
}
