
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

decltype(Peer::_udpDataInBuffer) Peer::_udpDataInBuffer;
decltype(Peer::_udpToProcessBuffer) Peer::_udpToProcessBuffer;

Peer::Peer(){
    _pLoop = uv_default_loop();
    _udpDataInBuffer.empty();
    _udpToProcessBuffer.empty();
    _receiveFolder = fs::current_path().append("../test/scratch/receivedFiles");
    _ticks = 0U;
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
    //LOG_INFO("alloc");
    Peer::_udpDataInBuffer.emplace_back();
    buf->base = Peer::_udpDataInBuffer.back().data();
    buf->len = MAX_UPD_PACKET_SIZE;
}

void Peer::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    //LOG_INFO("newUdp");
    // todo this is hugely inefficient :( .  Pointer indirections galore
    for (auto i = _udpDataInBuffer.begin(); i!= _udpDataInBuffer.end(); i++){
        if(i->data() == buf->base){
            //LOG_INFO("erasing buffer");
            _udpToProcessBuffer.push_back(*i);
            _udpDataInBuffer.erase(i);
            return;
        }
    }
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
    payload._pingNum = UdpPayloadPing().fromPacket(packetIn)._pingNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
}


void Peer::sendInitFile(const fs::path path){
    UdpPayloadInitFile payload;
    payload._command = Command::InitFile;
    payload._fileHash = hexToHash(path.stem().string());
    payload._len = loadFileAsBytes(path).size();

    LOG_DBG(payload._fileHash);
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
}


void Peer::sendFileChunk(const std::filesystem::path path, uint32_t chunkNum){
    const auto data = loadFileAsBytes(path);
    UdpPayloadChunk payload;
    payload._command = Command::SaveChunk;
    payload._fileHash = hexToHash(path.stem().string());
    payload._chunkNum = chunkNum;

    size_t payloadIdx = 0;
    for (size_t i = chunkNum * CHUNK_BYTES; i < ((chunkNum+1) * CHUNK_BYTES); i++, payloadIdx++){
        if(i >= data.size())
            break;
        payload._chunk[payloadIdx] = data[i];
    }
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
}

void Peer::sendFileChunk(const std::filesystem::path path, const size_t chunkNum, const Chunk& chunk){
    UdpPayloadChunk payload;
    payload._command = Command::SaveChunk;
    payload._fileHash = hexToHash(path.stem().string());
    payload._chunkNum = chunkNum;
    payload._chunk = chunk;
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut);
    LOG_INFO("send chunk: " + to_string(chunkNum));
}


void Peer::processInitFile(UdpRawPacket packetIn){
    UdpPayloadInitFile payload = UdpPayloadInitFile().fromPacket(packetIn);
    vector<uint8_t> data(payload._len);
    fs::path receiveFile = _receiveFolder;
    receiveFile /= hashToHex(payload._fileHash);
    saveBytesToFile(data, receiveFile);
    _chunker.initChunkFile(receiveFile, payload._len);
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload = UdpPayloadChunk().fromPacket(packetIn);
    vector<uint8_t> data;
    std::copy(payload._chunk.begin(), payload._chunk.end(), std::back_inserter(data));
    fs::path receiveFile = _receiveFolder;
    receiveFile /= hashToHex(payload._fileHash);
    const size_t byteOffset = payload._chunkNum * CHUNK_BYTES;
    const size_t maxBytes = fs::file_size(receiveFile);
    if(byteOffset + data.size() > maxBytes)
        data.resize(maxBytes - byteOffset);  // don't write past end of file on on last chunk
    saveBytesToFile(data, receiveFile, byteOffset);

    _chunker.setChunkFileBit(receiveFile, 1U, payload._chunkNum);
}



void Peer::processDataIn(){
    if (_udpToProcessBuffer.size() == 0)
        return;
    UdpRawPacket packet = _udpToProcessBuffer.front();
    _udpToProcessBuffer.pop_front();
    Command c = packet.command();
    LOG_INFO("Processing command: " + toString(c));

    switch(c){
        case Command::Ping:
            sendPong(packet);
            break;
        case Command::InitFile:
            processInitFile(packet);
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
    //LOG_DBG_F(chunkNum);
    //LOG_INFO_F(_chunker.printChunkData(toSend));
    if(chunkNum == 0){
        sendInitFile(toSend);
        sendFileChunk(toSend, chunkNum, chunk);
        _chunker.setChunkFileBit(toSend, 1, chunkNum);
    }
    else if(chunkNum > 0){
        sendFileChunk(toSend, chunkNum, chunk);
        _chunker.setChunkFileBit(toSend, 1, chunkNum);
    }
    else{
        _filesToSend.pop_front();
    }
}


void Peer::sendPacket(UdpRawPacket& packet){
    uv_buf_t msg;
    msg.base = packet.data();
    msg.len = MAX_UPD_PACKET_SIZE;

    struct sockaddr_in to_addr;
    uv_ip4_addr("127.0.0.1", RECEIVE_PORT, &to_addr);
    uv_udp_try_send(&_sendSocket, &msg, 1, (const struct sockaddr *)&to_addr);
}


void Peer::bindSockets(){
    // receive
    uv_udp_init(_pLoop, &_recvSocket);
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", RECEIVE_PORT, &recv_addr);
    const int rBindResult = uv_udp_bind(&_recvSocket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(rBindResult == 0, "Could not bind recieve port");
    uv_udp_recv_start(&_recvSocket, Peer::allocInBuf, Peer::processNewUdp);

    // send
    uv_udp_init(_pLoop, &_sendSocket);
    struct sockaddr_in send_addr;
    uv_ip4_addr("0.0.0.0", 0, &send_addr);   // random port
    const int sBindResult = uv_udp_bind(&_sendSocket, (const struct sockaddr *)&send_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(sBindResult == 0, "Could not bind send port");
    LOG_INFO("bound");
}



vector<char> myDataIn;
vector<char> myDataOut;

static void my_alloc_cb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
    LOG_INFO("alloc");
    buf->base = static_cast<char*>(myDataIn.data());
    buf->len = suggested_size;
}


static void my_udp_recv_cb(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    LOG_INFO("data received");
    for (int i = 0; i < nread; i++){
        LOG_INFO("[" + to_string(i) + "]: " + to_string(static_cast<int>(buf->base[i])));
    }
}


static void my_udp_send_cb(uv_udp_send_t* req, int status){}


void testUvUdpSockets(){
    cout << "## testUvUdpSockets" << endl;
    Log::erase();

    uv_loop_t *loop;
    uv_udp_t send_socket;
    uv_udp_t recv_socket;
    myDataIn.clear();
    myDataOut.clear();
    myDataIn.resize(10);
    myDataOut.resize(10);
    loop = uv_default_loop();

    uv_udp_init(loop, &recv_socket);
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", 9000, &recv_addr);
    int bindResult = uv_udp_bind(&recv_socket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_DBG(bindResult);
    uv_udp_recv_start(&recv_socket, my_alloc_cb, my_udp_recv_cb);

    uv_udp_send_t send_req;
    for (char i = 0; i < 10; i++) myDataOut[i]=i;
    uv_buf_t msg;
    msg.base = static_cast<char*>(myDataOut.data());
    msg.len = 10;

    uv_udp_init(loop, &send_socket);
    struct sockaddr_in send_addr1;
    uv_ip4_addr("0.0.0.0", 0, &send_addr1);
    bindResult = uv_udp_bind(&send_socket, (const struct sockaddr *)&send_addr1, UV_UDP_REUSEADDR);
    LOG_DBG(bindResult);
    struct sockaddr_in to_addr;
    uv_ip4_addr("127.0.0.1", 9000, &to_addr);
    uv_udp_send(&send_req, &send_socket, &msg, 1, (const struct sockaddr *)&to_addr, my_udp_send_cb);

    for (int i = 0; i < 10; i++){
        uv_run(loop, UV_RUN_NOWAIT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    LOG_ASSERT(myDataIn == myDataOut, "Data not sent through socket");
    cout << "Test passed\n";
}


void testPing(){
    cout << "## Ping" << endl;
    Log::erase();

    Peer p;
    p.bindSockets();
    p.sendPing();
    p.cycle(10);
    cout << "Test passed\n";
}


void testSendOneChunk(){
    cout << "## SendOneChunk" << endl;
    Log::erase();

    const fs::path fileToSend = fs::current_path().append("../test/123.txt");
    Peer p;
    p.bindSockets();
    p.sendInitFile(fileToSend);
    p.cycle(5);
    p.sendFileChunk(fileToSend, 0U);
    p.cycle(5);
    fs::path receivedFile = p._receiveFolder;
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");
    cout << "Test passed\n";
}


void testSendFile(){
    cout << "## SendFile" << endl;
    Log::erase();

    const fs::path fileToSend = fs::current_path().append("../test/12345.txt");
    fs::path chunkPath = fileToSend;
    chunkPath += "_chunks";
    fs::remove(chunkPath);

    Peer p;
    p.bindSockets();
    p.sendFile(fileToSend);
    p.cycle(120);

    fs::path receivedFile = p._receiveFolder;
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");
    fs::remove(chunkPath);
}


void testPeer(){
    cout << "\n\n### Peer" << endl;
    testUvUdpSockets();
    testPing();
    testSendOneChunk();
    testSendFile();
}











