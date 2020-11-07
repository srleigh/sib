#include "peer.hpp"
#include "util.hpp"

#include <iostream>
#include <filesystem>
#include <thread>


int runServer(const int receivePort,
        const std::bitset<8U> shards,
        const int peerNum,
        const int accountNum,
        const int cycles){
    Log::erase();
    std::cout << "Starting server...\n";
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
    for (int currentCycle = 0; currentCycle < cycles; currentCycle++){
        const int ret = peer.cycle();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (ret !=0){
            return ret;
        }
    }

    std::cout << "Closing...\n";
    return 0;
}
