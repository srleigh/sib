#include "cli.hpp"
#include "fileUtil.hpp"
#include "log.hpp"
#include "util.hpp"
#include "testFixture.hpp"
#include <iostream>
#include <future>
#include <chrono>
#include <thread>
#include <filesystem>

unsigned int g_portBase = 7800;  // global port to avoid reusing ports

namespace{

void testClient(){
    testSetup("Client");
    Client client(g_portBase++);
    PeerId peerId;
    client.setPeer(peerId);
    client.sendUploadCommand();
    testTearDown();
}


void testInitServer(){
    testSetup("InitServer");
    const auto syncDir = cwd().append("test/sync");
    runServer(1, syncDir, {}, 1);
    testTearDown();
}


void testInitClient(){
    testSetup("InitClient");
    Client client(g_portBase++);
    testTearDown();
}


void testInitServerAndClient(){
    testSetup("InitServerAndClient");

    const auto peerIds = PeerId::createDefaultPeerIds(2);

    auto serverThread = [=](){
        const auto syncDir = cwd().append("test/sync");
        runServer(0, syncDir, peerIds, 100000);
    };
    auto clientThread = [=](){
        Client client(g_portBase++);
        PeerId pId("127.0.0.1", peerIds[0]._port);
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
    
    testTearDown();
}


void testSyncThreePeers(){
    testSetup("SyncThreePeers");
    const auto sibTemp = cwd().append("test");
    std::filesystem::remove_all(sibTemp);
    const auto peerIds = PeerId::createDefaultPeerIds(3);

    const auto syncDir1 = cwd().append("test/sync1");
    auto serverThread1 = [=](){
        const auto receiveFolder = cwd().append("test/blob1");
        runServer(0U, syncDir1, peerIds, 100000);
    };
    const auto syncDir2 = cwd().append("test/sync2");
    auto serverThread2 = [=](){
        const auto receiveFolder = cwd().append("test/blob2");
        runServer(1U, syncDir2, peerIds, 100000);
    };
    const auto syncDir3 = cwd().append("test/sync3");
    auto serverThread3 = [=](){
        const auto receiveFolder = cwd().append("test/blob3");
        runServer(2U, syncDir3, peerIds, 100000);
    };

    auto serverHandle1 = std::async(std::launch::async, serverThread1);
    auto serverHandle2 = std::async(std::launch::async, serverThread2);
    auto serverHandle3 = std::async(std::launch::async, serverThread3);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));  // give some time for servers to start up

    std::filesystem::path sendFile = syncDir1;
    sendFile /= "SyncThreePeers.txt";
    writeRandomFile(sendFile);

    Client client(g_portBase+4);
    client.setPeer({"127.0.0.1", peerIds[0]._port});
    client.sendUploadCommand();
    std::this_thread::sleep_for(std::chrono::milliseconds(2000));  // give some time for file transfer

    client.setPeer({"127.0.0.1", peerIds[2]._port});
    client.sendDownloadCommand();
    std::this_thread::sleep_for(std::chrono::milliseconds(2000));  // give some time for file transfer

    client.sendExitCommand();
    client.setPeer({"127.0.0.1", peerIds[0]._port});
    client.sendExitCommand();
    client.setPeer({"127.0.0.1", peerIds[1]._port});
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

    g_portBase += 10;
    testTearDown();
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
    testSetup("CliPrintHelp");
    callMain({"-h"});
    testTearDown();
}


void testCliStartStopServer(){
    testSetup("CliStartStopServer");
    
    auto serverHandle = callMainThreaded({"--server", "--shards", "11110000", "--port", "9911"});
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    callMain({"--command", "exit", "--port", "9911"});    

    auto status = serverHandle.wait_for(std::chrono::seconds(1));
    if (status != std::future_status::ready)
        LOG_ASSERT(false, "Server thread didn't exit");

    testTearDown();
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
