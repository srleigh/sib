
#include "peer.hpp"
#include "log.hpp"
#include "hash.hpp"
#include "util.hpp"
#include "uv.h"

#include <iostream>
#include <chrono>
#include <thread>
#include <iomanip>


using namespace std;
namespace fs = filesystem;


Peer::Peer(){
    _pLoop = uv_default_loop();
    LOG_ASSERT(_pLoop != nullptr, "Could not create UV Loop");
    _receiveFolder = fs::current_path().append("../test/p1/receive");
    _ticks = 0U;
    bindSockets();
}


Peer::Peer(const std::filesystem::path& receiveFolder, const size_t callbackSet, const size_t receivePort){
    _pLoop = uv_default_loop();
    LOG_ASSERT(_pLoop != nullptr, "Could not create UV Loop");
    _receiveFolder = receiveFolder;
    _ticks = 0U;
    bindSockets(callbackSet, receivePort);
}


void Peer::sendFile(const fs::path& path, const PeerId& peerId){
    _filesToSend.emplace_back(path, peerId);
}


void Peer::receiveFile(const fs::path& path){

}


void Peer::cycle(unsigned int cycles){
    for (unsigned int i = 0; i < cycles; i++){
        uv_run(_pLoop, UV_RUN_NOWAIT);
        processDataIn();
        processDataOut();
        _ticks++;
        LOG_DBG(_ticks);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}


void Peer::addPeerId(const PeerId& peerId){
    _peerIds.insert(peerId);
}


PeerId Peer::getPeerByIp(const std::string& ip){
    for (const auto& p : _peerIds){
        if (p._ip == ip)
            return p;
    }
    return PeerId{ip, 0};
}


void Peer::allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
    LOG_INFO("alloc");
    std::unique_ptr<UdpRawPacket> ptr = std::make_unique<UdpRawPacket>();
    uint8_t* ptrData = ptr->data();
    _udpPacketBuffer.emplace(std::make_pair(ptrData, std::make_pair(false, std::move(ptr))));
    buf->base = reinterpret_cast<char*>(ptrData);
    buf->len = MAX_UPD_PACKET_SIZE;
}


void Peer::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    LOG_INFO("newUdp");
    _udpPacketBuffer[reinterpret_cast<uint8_t*>(buf->base)].first = true;
//    char sender[17] = { 0 };
//    uv_ip4_name((const struct sockaddr_in*) addr, sender, 16);
//    LOG_INFO("sender name: " + string(sender));
}


void Peer::sendPing(const PeerId& pId){
    UdpPayloadPing payload;
    payload._command = Command::Ping;
    payload._pingNum = 1U;

    UdpRawPacket packet = payload.toRawPacket();
    sendPacket(packet, pId);
}


void Peer::sendPong(UdpRawPacket packetIn){
    LOG_INFO("Process pong");
    UdpPayloadPing payload;
    payload._command = Command::Pong;
    payload._pingNum = UdpPayloadPing(packetIn)._pingNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
}


void Peer::sendFileChunk(const std::filesystem::path& path, const uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId){
    UdpPayloadChunk payload;
    payload._fileHash = hexToHash(path.stem().string());
    payload._chunkNum = chunkNum;
    payload._chunk = chunk;
    payload._len = fs::file_size(path);
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, peerId);
    LOG_INFO("send chunk: " + to_string(chunkNum));
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload(packetIn);
    vector<uint8_t> data(payload._chunk.begin(), payload._chunk.end());
    fs::path receiveFile = _receiveFolder;
    receiveFile /= hashToHex(payload._fileHash);
    const uint64_t byteOffset = payload._chunkNum * CHUNK_BYTES;
    if(byteOffset + data.size() > payload._len)
        data.resize(payload._len - byteOffset);  // don't write past end of file on on last chunk
    saveBytesToFile(data, receiveFile, byteOffset);

    _chunker.setChunkFileBit(receiveFile, 1U, payload._chunkNum, payload._len);
}


void Peer::processDataIn(){
    LOG_DBG(_udpPacketBuffer.size());
    const uint8_t* key = nullptr;
    for (const auto& [k, val] : _udpPacketBuffer){
        if(val.first == true){
            key = k;
            break;
        }
    }
    if (key == nullptr)
        return;
    UdpRawPacket packet = *(_udpPacketBuffer[key].second);
    _udpPacketBuffer.erase(key);
    Command c = packet.command();
    LOG_INFO("Processing command: " + toString(c));

    switch(c){
        case Command::Ping:
            sendPong(packet);
            break;
        case Command::SaveChunk:
            processSaveChunk(packet);
            break;
        default:
            break;
    }
}


void Peer::processDataOut(){
    if(_filesToSend.size() == 0U)
        return;
    const fs::path toSend = _filesToSend.front()._path;
    LOG_INFO("Processing file out: " + toSend.string());
    const auto [chunkNum, chunk] = _chunker.getChunkToSend(toSend);
    if(chunkNum >= 0){
        sendFileChunk(toSend, chunkNum, chunk, _filesToSend.front()._peerId);
        _chunker.setChunkFileBit(toSend, 1, chunkNum, fs::file_size(toSend));
    }
    else{
        _filesToSend.pop_front();
    }
}


int Peer::sendPacket(UdpRawPacket& packet, const PeerId& peerId){
    uv_buf_t msg;
    msg.base = reinterpret_cast<char*>(packet.data());
    msg.len = MAX_UPD_PACKET_SIZE;
    struct sockaddr_in to_addr;
    uv_ip4_addr(peerId._ip.c_str(), peerId._port, &to_addr);
    const int bytesSent = uv_udp_try_send(&_sendSocket, &msg, 1, (const struct sockaddr *)&to_addr);
    LOG_DBG(bytesSent);
    LOG_INFO(peerId._ip);
    LOG_DBG(peerId._port);
    if(bytesSent < 0){
        const std::string errorName(uv_err_name(bytesSent));
        const std::string errorMsg(uv_strerror(bytesSent));
        LOG_ASSERT(false, "Send failed: " + errorName + ": " + errorMsg);
    }
    addPeerId(peerId);  // add to known peers if not already
    return bytesSent;
}


void Peer::bindSockets(const size_t callbackSet, const size_t receivePort){
    (*callbackSets[callbackSet]._ppPeer) = this;  // redirect callback back to member functions of this object

    LOG_INFO_F("1" + _receiveFolder.string());
    // receive
    int ret = uv_udp_init(_pLoop, &_recvSocket);
    LOG_INFO_F("2" + _receiveFolder.string());
    if(ret < 0){
        const std::string errorName(uv_err_name(ret));
        const std::string errorMsg(uv_strerror(ret));
        LOG_ASSERT(false, "Send failed: " + errorName + ": " + errorMsg);
    }
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", receivePort, &recv_addr);
    const int rBindResult = uv_udp_bind(&_recvSocket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(rBindResult == 0, "Could not bind recieve port");
    uv_udp_recv_start(&_recvSocket, callbackSets[callbackSet]._pAllocInBuf, callbackSets[callbackSet]._pProcessNewUdp);

    // send
    uv_udp_init(_pLoop, &_sendSocket);
    struct sockaddr_in send_addr;
    uv_ip4_addr("0.0.0.0", 0, &send_addr);   // random port
    const int sBindResult = uv_udp_bind(&_sendSocket, (const struct sockaddr *)&send_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(sBindResult == 0, "Could not bind send port");
    LOG_INFO("bound");
}





void testPing(){
    cout << "## Ping" << endl;
    Log::erase();

//    Peer p;
//    PeerId pId("127.0.0.1", 9000U);
//    p.sendPing(pId);
//    p.cycle(10);

    
    const fs::path receiveFolderP1 = fs::current_path().append("../test/p1/receive");
    LOG_INFO_F(receiveFolderP1.string());
    Peer p1(receiveFolderP1, 0, 9002U);
    LOG_INFO_F(p1._receiveFolder.string());
    PeerId p1Id("127.0.0.1", 9002U);
    
    
    const auto receiveFolderP2 = fs::current_path().append("../test/p2/receive");
    Peer p2(receiveFolderP2, 1, 9001U);
    PeerId p2Id("127.0.0.1", 9001U);
    
    LOG_INFO_F(p1._receiveFolder.string());
    LOG_INFO_F(p2._receiveFolder.string());

//    p1.addPeerId(p2Id);
//    p2.addPeerId(p1Id);
//
//    p1.sendPing(p2Id);
//    for (int i=0; i<20; i++){
//        p1.cycle(1);
//        p2.cycle(1);
//    }
    LOG_INFO_F("I hate c++ fs");
    cout << "Test passed\n";
}


void testSendFileTwoPeers(){
    cout << "## SendFileTwoPeers" << endl;
    Log::erase();
    
    const auto receiveFolderP1 = fs::current_path().append("../test/p1/receive");
    Peer p1(receiveFolderP1, 0, 9002U);
    PeerId p1Id("127.0.0.1", 9002U);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/receive");
    Peer p2(receiveFolderP2, 1, 9001U);
    PeerId p2Id("127.0.0.1", 9001U);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    const fs::path fileToSend = fs::current_path().append("../test/p1/sync/123.txt");
    fs::path chunkPath = fileToSend;
    chunkPath += "_chunks";
    fs::remove(chunkPath);

    p1.sendFile(fileToSend, p2Id);
    for (int i=0; i<200; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    fs::path receivedFile = receiveFolderP2;
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    // cleanup temp files
    fs::path receivedChunks = receivedFile;
    receivedChunks += "_chunks";
    fs::remove(chunkPath);
    fs::remove(receivedFile);
    fs::remove(receivedChunks);

    cout << "Test passed\n";
}


void testPeer(){
    cout << "\n### Peer" << endl;
    testPing();
    testSendFileTwoPeers();
}






