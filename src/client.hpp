#pragma once
#include "net.hpp"

class Client{
  public:
    Client(int receivePort);
    void setPeer(const PeerId& peerId);
    void sendUploadCommand();
  private:
    Net _net;
    PeerId _peerId;
};

void testClient();
