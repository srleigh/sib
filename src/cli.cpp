#include "cli.hpp"
#include "peer.hpp"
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
    LOG_INFO("Starting server...");
    LOG_INFO("Creating temp directories...");
    createDirsRecursive(receiveFolder);
    createDirsRecursive(syncDir);
    std::filesystem::remove_all(receiveFolder);
    std::filesystem::remove_all(syncDir);

    LOG_INFO("Initializing peer...");
    Peer peer(receiveFolder, syncDir, myPeerId);
    for (const auto& p : peers){
        peer.addPeerId(p);
    }

    LOG_INFO("Running peer...");
    for (int currentCycle = 0; currentCycle < cycles; currentCycle++){
        const int ret = peer.cycle();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (ret !=0){
            return ret;
        }
    }

    LOG_INFO("Closing...");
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
