#include "client.hpp"
#include <iostream>


Client::Client(const int receivePort){
    _net.bindSockets(receivePort);
}


void Client::setPeer(const PeerId& peerId){
    _peerId = peerId;
}


void Client::sendUploadCommand(){
    UdpPayloadUploadDownloadDir payload;
    auto rawPacket = payload.toRawPacket();
    _net.sendPacket(rawPacket, _peerId);
}


void testClient(){
    std::cout << "\n### Client\n";
    Client client(9100);
    PeerId peerId;
    client.setPeer(peerId);
    client.sendUploadCommand();
}
