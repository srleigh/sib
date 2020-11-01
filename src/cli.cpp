#include "peer.hpp"
#include "util.hpp"

#include <iostream>
#include <filesystem>


int runServer(const int receivePort, const std::bitset<8U> shards, const int peerNum, const int accountNum){
    Log::erase();
    std::cout << "Creating temp directories...\n";
    const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob");
    const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");
    createDirsRecursive(receiveFolder);
    createDirsRecursive(syncDir);
    std::filesystem::remove_all(receiveFolder);
    std::filesystem::remove_all(syncDir);

    std::cout << "Initializing peer...\n";
    PeerId pId("127.0.0.1", receivePort);
    pId._accountNum = accountNum;
    pId._peerNum = peerNum;
    pId._shards = shards;
    Peer peer(receiveFolder, syncDir, pId);

    std::cout << "Running peer...\n";
    Log::flush();
    peer.cycle();
    Log::flush();

    std::cout << "Closing...\n";
    return 0;
}


void testCli(){
    std::cout << "\n### testCli\n";
    runServer(9000, std::bitset<8U>("11110000"), 1, 1);
}
