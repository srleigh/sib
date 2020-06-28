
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
    _receiveFolder = fs::current_path().append("../test/p1/receive");
    _ticks = 0U;
    bindSockets();
}


Peer::Peer(const std::filesystem::path receiveFolder, const size_t callbackSet, const size_t receivePort){
    _pLoop = uv_default_loop();
    _receiveFolder = receiveFolder;
    _ticks = 0U;
    bindSockets(callbackSet, receivePort);
}


void Peer::sendFile(const fs::path path){
    _filesToSend.push_back(path);
}


void Peer::receiveFile(const fs::path path){

}


void Peer::connect(){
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
}


void Peer::sendPing(){
    UdpPayloadPing payload;
    payload._command = Command::Ping;
    payload._pingNum = 1U;

    UdpRawPacket packet = payload.toRawPacket();
    sendPacket(packet);
}


void Peer::sendPong(UdpRawPacket packetIn){
    LOG_INFO("Process pong");
    UdpPayloadPing payload;
    payload._command = Command::Pong;
    payload._pingNum = UdpPayloadPing(packetIn)._pingNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
}


void Peer::sendFileChunk(const std::filesystem::path path, const size_t chunkNum, const Chunk& chunk){
    UdpPayloadChunk payload;
    payload._fileHash = hexToHash(path.stem().string());
    payload._chunkNum = chunkNum;
    payload._chunk = chunk;
    payload._len = fs::file_size(path);
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
    LOG_INFO("send chunk: " + to_string(chunkNum));
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload(packetIn);
    vector<uint8_t> data(payload._chunk.begin(), payload._chunk.end());
    fs::path receiveFile = _receiveFolder;
    receiveFile /= hashToHex(payload._fileHash);
    const size_t byteOffset = payload._chunkNum * CHUNK_BYTES;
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
    const fs::path toSend = _filesToSend.front();
    LOG_INFO("Processing file out: " + toSend.string());
    const auto [chunkNum, chunk] = _chunker.getChunkToSend(toSend);
    if(chunkNum >= 0){
        sendFileChunk(toSend, chunkNum, chunk);
        _chunker.setChunkFileBit(toSend, 1, chunkNum, fs::file_size(toSend));
    }
    else{
        _filesToSend.pop_front();
    }
}


void Peer::sendPacket(UdpRawPacket& packet){
    uv_buf_t msg;
    msg.base = reinterpret_cast<char*>(packet.data());
    msg.len = MAX_UPD_PACKET_SIZE;
    struct sockaddr_in to_addr;
    uv_ip4_addr("127.0.0.1", DEFAULT_RECEIVE_PORT, &to_addr);
    uv_udp_try_send(&_sendSocket, &msg, 1, (const struct sockaddr *)&to_addr);
}


void Peer::bindSockets(const size_t callbackSet, const size_t receivePort){
    (*callbackSets[0]._ppPeer) = this;  // redirect callback back to member functions of this object

    // receive
    uv_udp_init(_pLoop, &_recvSocket);
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", receivePort, &recv_addr);
    const int rBindResult = uv_udp_bind(&_recvSocket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(rBindResult == 0, "Could not bind recieve port");
    uv_udp_recv_start(&_recvSocket, callbackSets[0]._pallocInBuf, callbackSets[0]._pProcessNewUdp);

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

    Peer p;
    p.sendPing();
    p.cycle(10);
    cout << "Test passed\n";
}

void testSendFile(){
    cout << "## SendFile" << endl;
    Log::erase();

    const fs::path fileToSend = fs::current_path().append("../test/p1/sync/123.txt");
    fs::path chunkPath = fileToSend;
    chunkPath += "_chunks";
    fs::remove(chunkPath);

    Peer p;
    p.sendFile(fileToSend);
    p.cycle(120);

    fs::path receivedFile = p._receiveFolder;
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
    testSendFile();
}






