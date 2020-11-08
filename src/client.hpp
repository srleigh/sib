#pragma once
#include "net.hpp"

class Client{
  public:
    Client(int receivePort);
    void setPeer(const PeerId& peerId);
    void sendUploadCommand();
    void sendDownloadCommand();
    void sendExitCommand();
  private:
    Net _net;
    PeerId _peerId;
};

void testClient();
