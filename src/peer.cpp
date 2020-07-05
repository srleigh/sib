
#include "peer.hpp"
#include "log.hpp"
#include "hash.hpp"
#include "util.hpp"
#include "uv.h"

#include <iostream>
#include <chrono>
#include <thread>
#include <iomanip>
#include <stack>


using namespace std;
namespace fs = filesystem;


Peer::Peer(){
    uv_loop_init(&_uvLoop);
    _receiveFolder = fs::current_path().append("../test/p1/receive");
    _ticks = 0U;
    bindSockets();
}


Peer::Peer(const std::filesystem::path& receiveFolder, const size_t receivePort, uint32_t myFingerPrint){
    uv_loop_init(&_uvLoop);
    _receiveFolder = receiveFolder;
    _ticks = 0U;
    _myId._accountNum = myFingerPrint;
    _myId._port = receivePort;
    bindSockets(receivePort);
}


Peer::Peer(const std::filesystem::path& receiveFolder, const PeerId& myPeerId){
    uv_loop_init(&_uvLoop);
    _receiveFolder = receiveFolder;
    _ticks = 0U;
    _myId = myPeerId;
    bindSockets(_myId._port);
}


Peer::~Peer(){
    uv_loop_close(&_uvLoop);
    _pCallbackSet->_taken = false;
}


void Peer::sendFile(const fs::path& path){
    const PeerId pId = getPeerByShardNum(fileNameShard(path));
    sendFile(path, pId);
}


void Peer::sendFile(const fs::path& path, const PeerId& peerId){
    _filesToSend.emplace_back(path, peerId);
}


void Peer::requestFile(const std::filesystem::path& path){
    UdpPayloadRequestFile payload;
    payload._fileHash = fileNameHash(path);
    payload._shardNum = fileNameShard(path);
    payload._accountNum = _myId._accountNum;
    payload._peerNum = _myId._peerNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, getPeerByShardNum(payload._shardNum));
}


void Peer::cycle(unsigned int cycles){
    for (unsigned int i = 0; i < cycles; i++){
        uv_run(&_uvLoop, UV_RUN_NOWAIT);
        processDataIn();
        processDataOut();
        _ticks++;
        LOG_DBG(_ticks);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}


void Peer::cleanChunks(){
    stack<string> dirsToTraverse;
    dirsToTraverse.push(_receiveFolder);
    while(dirsToTraverse.size() !=0){
        const string dirToTraverse = dirsToTraverse.top();
        dirsToTraverse.pop();
        for (const auto& entry : filesystem::directory_iterator(dirToTraverse)) {
            const auto filenameStr = entry.path().filename().string();
            if (entry.is_directory()) {
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
                _chunker.removeChunkFile(entry.path());
            }
            else
                LOG_ERROR("Unknown file type: " + filenameStr);
        }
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
    LOG_INFO(ip);
    LOG_ASSERT(false, "Could not find peer with given ip");
    return PeerId();
}


PeerId Peer::getPeerByPathOrShardNum(const std::filesystem::path& path, const uint8_t shardNum){
    const uint32_t accountNum = fileNamePeer(path);
    for (const auto& p : _peerIds){
        if(p._accountNum == accountNum)
            return p;
    }
    for (const auto& p : _peerIds){
        if (p.hasShard(shardNum))
            return p;
    }
    LOG_DBG(accountNum);
    LOG_DBG(shardNum);
    LOG_ASSERT(false, "Could not find peer with given finger print or shardNum");
    return PeerId();
}


PeerId Peer::getPeerByShardNum(const uint8_t shardNum){
    for (const auto& p : _peerIds){
        if (p.hasShard(shardNum))
            return p;
    }
    LOG_DBG(shardNum);
    LOG_ASSERT(false, "Could not find peer with given shardNum");
    return PeerId();
}


PeerId Peer::getPeerByPeerNum(const uint32_t peerNum){
    for (const auto& p : _peerIds){
        if (p._peerNum == peerNum)
            return p;
    }
    LOG_DBG(peerNum);
    LOG_ASSERT(false, "Could not find peer with given peerNum");
    return PeerId();
}


void Peer::allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
    LOG_INFO("alloc");
    PacketBuffer newBuf;
    uint8_t* ptrData = newBuf._pUdpRawPacket->data();
    _udpPacketBuffer.emplace(std::make_pair(ptrData, std::move(newBuf)));
    buf->base = reinterpret_cast<char*>(ptrData);
    buf->len = MAX_UPD_PACKET_SIZE;
}


void Peer::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    if(buf == nullptr || buf->base == nullptr || buf->len == 0)
        return;
    LOG_INFO("newUdp");
    const auto packetIdx = reinterpret_cast<uint8_t*>(buf->base);
    _udpPacketBuffer[packetIdx]._readyToProcess = true;

    if(addr == nullptr)
        return;
    char sender[17] = { 0 };
    uv_ip4_name((const struct sockaddr_in*) addr, sender, 16);
    LOG_INFO("sender name: " + string(sender));
    _udpPacketBuffer[packetIdx]._senderId._ip = std::string(sender);
}


void Peer::sendPing(const PeerId& pId){
    UdpPayloadPing payload;
    payload._command = Command::Ping;
    payload._pingNum = 1U;
    payload._accountNum = _myId._accountNum;

    UdpRawPacket packet = payload.toRawPacket();
    sendPacket(packet, pId);
}


void Peer::sendPong(const PacketBuffer& packetIn){
    LOG_INFO("Send pong");
    UdpPayloadPing payload;
    payload._command = Command::Pong;
    payload._accountNum = _myId._accountNum;
    payload._pingNum = UdpPayloadPing((*packetIn._pUdpRawPacket))._pingNum;
    PeerId pId = getPeerByIp(packetIn._senderId._ip);

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, pId);
}


void Peer::sendFileChunk(const std::filesystem::path& path, const uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId){
    UdpPayloadChunk payload;
    payload._fileHash = fileNameHash(path);
    payload._shardNum = fileNameShard(path);
    payload._chunkNum = chunkNum;
    payload._chunk = chunk;
    payload._len = fs::file_size(path);
    payload._accountNum = _myId._accountNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, peerId);
    LOG_INFO("send chunk: " + to_string(chunkNum));
}


void Peer::processRequestFile(const PacketBuffer& packet){
    UdpPayloadRequestFile payload((*packet._pUdpRawPacket));
    fs::path fileToSend = _receiveFolder;
    fileToSend /= std::to_string(payload._accountNum);
    fileToSend /= hashToHex(payload._fileHash) + "_" + std::to_string(payload._shardNum);
    LOG_DBG(payload._accountNum);
    LOG_INFO(fileToSend);
    sendFile(fileToSend, getPeerByPeerNum(payload._peerNum));
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload(packetIn);
    vector<uint8_t> data(payload._chunk.begin(), payload._chunk.end());
    fs::path receiveFile = _receiveFolder;
    receiveFile /= std::to_string(payload._accountNum);
    receiveFile /= hashToHex(payload._fileHash) + "_" + std::to_string(payload._shardNum);
    const uint64_t byteOffset = payload._chunkNum * CHUNK_BYTES;
    if(byteOffset + data.size() > payload._len)
        data.resize(payload._len - byteOffset);  // don't write past end of file on on last chunk
    saveBytesToFile(data, receiveFile, byteOffset);

    _chunker.setChunkFileBit(receiveFile, ChunkStatus::Received, payload._chunkNum, payload._len);
}


void Peer::processDataIn(){
    LOG_DBG(_udpPacketBuffer.size());
    const uint8_t* key = nullptr;
    for (const auto& [k, val] : _udpPacketBuffer){
        if(val._readyToProcess){
            key = k;
            break;
        }
    }
    if (key == nullptr)
        return;
    UdpRawPacket packet = *(_udpPacketBuffer[key]._pUdpRawPacket);
    Command c = packet.command();
    LOG_INFO("Processing command: " + toString(c));

    switch(c){
        case Command::Ping:
            sendPong(_udpPacketBuffer[key]);
            break;
        case Command::SaveChunk:
            processSaveChunk(packet);
            break;
        case Command::RequestFile:
            processRequestFile(_udpPacketBuffer[key]);
            break;
        default:
            break;
    }
    _udpPacketBuffer.erase(key);  // always delete packet even if processing failed?
}


void Peer::processDataOut(){
    if(_filesToSend.size() == 0U)
        return;
    const fs::path toSend = _filesToSend.front()._filePath;
    LOG_INFO("Processing file out: " + toSend.string());
    const auto [chunkNum, chunk] = _chunker.getChunkToSend(toSend);
    if(chunkNum >= 0){
        sendFileChunk(toSend, chunkNum, chunk, _filesToSend.front()._peerId);
        _chunker.setChunkFileBit(toSend, ChunkStatus::Sent, chunkNum, fs::file_size(toSend));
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


void Peer::bindSockets(const size_t receivePort){
    _pCallbackSet = CallbackSet::newCallbackSet();
    (*_pCallbackSet->_ppPeer) = this;  // redirect callback back to member functions of this object

    // receive
    int ret = uv_udp_init(&_uvLoop, &_recvSocket);
    if(ret < 0){
        const std::string errorName(uv_err_name(ret));
        const std::string errorMsg(uv_strerror(ret));
        LOG_ASSERT(false, "Send failed: " + errorName + ": " + errorMsg);
    }
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", receivePort, &recv_addr);
    const int rBindResult = uv_udp_bind(&_recvSocket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(rBindResult == 0, "Could not bind recieve port");
    uv_udp_recv_start(&_recvSocket, _pCallbackSet->_pAllocInBuf, _pCallbackSet->_pProcessNewUdp);

    // send
    uv_udp_init(&_uvLoop, &_sendSocket);
    struct sockaddr_in send_addr;
    uv_ip4_addr("0.0.0.0", 0, &send_addr);   // random port
    const int sBindResult = uv_udp_bind(&_sendSocket, (const struct sockaddr *)&send_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(sBindResult == 0, "Could not bind send port");
    LOG_INFO("bound");
}





void testPing(){
    cout << "## Ping" << endl;
    Log::erase();
    
    const fs::path receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    Peer p1(receiveFolderP1, 9002U);
    PeerId p1Id("127.0.0.1", 9002U);
    
    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    Peer p2(receiveFolderP2, 9001U);
    PeerId p2Id("127.0.0.1", 9001U);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    p1.sendPing(p2Id);
    for (int i=0; i<20; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    cout << "Test passed\n";
}


void testSendFileTwoPeers(){
    cout << "## SendFileTwoPeers" << endl;
    Log::erase();
    
    const auto receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    PeerId p1Id("127.0.0.1", 9002U, 2);
    p1Id._accountNum = 2U;
    Peer p1(receiveFolderP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    Peer p2(receiveFolderP2, p2Id);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    const fs::path fileToSend = fs::current_path().append("../test/p1/blob/2/7_1");
    p1.cleanChunks();
    p2.cleanChunks();

    p1.sendFile(fileToSend);
    for (int i=0; i<200; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    fs::path receivedFile = receiveFolderP2;
    receivedFile /= "2";
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    // cleanup temp files
    fs::remove(receivedFile);
    p1.cleanChunks();
    p2.cleanChunks();

    cout << "Test passed\n";
}


void testRequestFile(){
    cout << "## RequestFile" << endl;
    Log::erase();
    
    const auto receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    PeerId p1Id("127.0.0.1", 9003U, 1U);
    p1Id._accountNum = 2U;
    p1Id._peerNum = 1U;
    Peer p1(receiveFolderP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    p2Id._peerNum = 2U;
    Peer p2(receiveFolderP2, p2Id);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    const fs::path fileToSend = fs::current_path().append("../test/p1/blob/2/7_1");
    p1.cleanChunks();
    p2.cleanChunks();

    p2.requestFile(fileToSend);
    for (int i=0; i<200; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    fs::path receivedFile = receiveFolderP2;
    receivedFile /= "2";
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    // cleanup temp files
    fs::remove(receivedFile);
    p1.cleanChunks();
    p2.cleanChunks();

    cout << "Test passed\n";
}



void testPeer(){
    cout << "\n### Peer" << endl;
    testPing();
    testSendFileTwoPeers();
    testRequestFile();
}






