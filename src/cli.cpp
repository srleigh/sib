#include "peer.hpp"
#include "util.hpp"

#include <iostream>
#include <bitset>
#include <filesystem>


int main() {

    std::cout << "\nCreating temp directories...\n";
    const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob");
    const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");
    createDirsRecursive(receiveFolder);
    createDirsRecursive(syncDir);
    std::filesystem::remove_all(receiveFolder);
    std::filesystem::remove_all(syncDir);

    std::cout << "Initializing peer...\n";
    PeerId pId("127.0.0.1", 9000);
    pId._accountNum = 1U;
    pId._peerNum = 1U;
    pId._shards = std::bitset<8U>("11110000");
    Peer peer(receiveFolder, syncDir, pId);

    std::cout << "Running peer...\n";
    peer.cycle();

    std::cout << "Closing...\n";
    return 0;
}
