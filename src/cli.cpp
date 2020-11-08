#include "peer.hpp"
#include "client.hpp"
#include "util.hpp"

#include <iostream>
#include <thread>


int runServer(
        const PeerId& myPeerId,
        const std::filesystem::path& receiveFolder,
        const std::filesystem::path& syncDir,
        const std::vector<PeerId>& peers,
        const int cycles){
    Log::erase();
    std::cout << "Starting server...\n";
    std::cout << "Creating temp directories...\n";
    createDirsRecursive(receiveFolder);
    createDirsRecursive(syncDir);
    std::filesystem::remove_all(receiveFolder);
    std::filesystem::remove_all(syncDir);

    std::cout << "Initializing peer...\n";
    Peer peer(receiveFolder, syncDir, myPeerId);
    for (const auto& p : peers){
        peer.addPeerId(p);
    }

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


int runClient(const int receivePort, const int peerPort, const std::string& command){
    Client client(receivePort);
    PeerId pId("127.0.0.1", 9000);
    client.setPeer(pId);
    if(command == "exit"){
        client.sendExitCommand();
    } else if (command == "upload"){
        client.sendUploadCommand();
    }
    return 0;
}
