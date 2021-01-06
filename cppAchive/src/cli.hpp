#pragma once
#include "net.hpp"
#include <bitset>
#include <filesystem>
#include <vector>

int cliMain(int argc, const char* argv[]);

int runServer( int myPeerId, const std::filesystem::path& syncDir,
        const std::vector<PeerId>& peers = {}, int cycles = 1U);

int runClient(int receivePort, int peerPort, const std::string& command);

class Client{
  public:
    Client(int receivePort = 5928);
    void setPeer(const PeerId& peerId);
    void sendUploadCommand();
    void sendDownloadCommand();
    void sendVerifyCommand();
    void sendExitCommand();
    void sendCleanCommand();
    void sendPacket(const UdpRawPacket& packet, const std::string& command);
  private:
    Net _net;
    PeerId _peerId;
};
