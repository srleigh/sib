#include "client.hpp"
#include "log.hpp"
#include <iostream>


Client::Client(const int receivePort){
    _net.bindSockets(receivePort);
}


void Client::setPeer(const PeerId& peerId){
    _peerId = peerId;
}


void Client::sendUploadCommand(){
    UdpPayloadUploadDownloadDir payload;
    payload._command =  Command::UploadDir;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_INFO("Client sent upload command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_INFO("Client failed to send upload command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}

void Client::sendDownloadCommand(){
    UdpPayloadUploadDownloadDir payload;
    payload._command =  Command::DownloadDir;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_INFO("Client sent download command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_INFO("Client failed to send download command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}

void Client::sendExitCommand(){
    UdpPayloadExit payload;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_INFO("Client sent exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_INFO("Client failed to send exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}

void testClient(){
    std::cout << "\n### Client\n";
    Client client(9100);
    PeerId peerId;
    client.setPeer(peerId);
    client.sendUploadCommand();
}
