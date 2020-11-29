#include "peer.hpp"
#include "fileUtil.hpp"
#include "log.hpp"
#include "hash.hpp"
#include "util.hpp"
#include "blob.hpp"
#include "uv.h"

#include <chrono>
#include <iomanip>
#include <stack>


using namespace std;
namespace fs = filesystem;


Peer::Peer(){
    _syncFolder = fs::current_path().append("../test/p1/sync");
    _net.bindSockets();
}


Peer::Peer(const std::filesystem::path& syncFolder, const PeerId& myPeerId):
    _controller(syncFolder)
{
    createDirsRecursive(createPath({syncFolder.string(), ".sib/blob"}));
    _syncFolder = syncFolder;
    _myId = myPeerId;
    _net.bindSockets(_myId._port);
}


Peer::Peer(const std::filesystem::path& syncFolder, const uint32_t myPeerNum):
    _controller(syncFolder)
{
    _syncFolder = syncFolder;
    auto peerIdFilePath = createPath({syncFolder.string(), ".sib/2"});
    auto peerIds = PeerId::readFromJson(peerIdFilePath);
    for (const auto& pId : peerIds){
        if(pId._peerNum == myPeerNum){
            _myId = pId;
        }
        addPeerId(pId);
    }
    _net.bindSockets(_myId._port);
}


void Peer::sendFile(const fs::path& path){
    const uint8_t shardNum = Blob(path).shard();
    if(shardNum == 0U){  // files with shard 0 should go to all peers
        for (const auto& p: _peerIds)
            sendFile(path, p);
    }
    else{
        const PeerId pId = getPeerByShardNum(shardNum);
        sendFile(path, pId);
    }
}


void Peer::sendFile(const fs::path& path, const PeerId& peerId, const uint32_t chunkNum){
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "]" + 
            " File to send: " + path.string() + "," + 
            " Peer: " + std::to_string(peerId._peerNum) + ", " +
            " Chunk: " + std::to_string(chunkNum));
    _filesToSend.emplace_back(path, peerId, chunkNum);
}


void Peer::requestFile(const Blob& blob){
    UdpPayloadRequestFile payload;
    payload._fileHash = blob.hash();
    payload._shardNum = blob.shard();
    payload._accountNum = _myId._accountNum;
    payload._peerNum = _myId._peerNum;

    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Requesting file: " + std::to_string(payload._fileHash) + "_" + std::to_string(payload._shardNum));
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, getPeerByShardNum(payload._shardNum));
}


int Peer::cycle(unsigned int cycles){
    for (int i = 0; i < cycles; i++){
	_net.cycle();
        int ret = processDataIn();
        if (ret!=0){
            return ret;
        }
        processDataOut();
        std::vector<Blob> filesToDownload = _controller.cycle(_filesReceived);
        for (const auto& f: filesToDownload)
            requestFile(f);
        _filesReceived.clear();
        _ticks++;
        LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Ticks: " + std::to_string(_ticks));
        if (_ticks % 1000 == 0)
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Ticks: " + std::to_string(_ticks));
    }
    return 0;
}


void Peer::cleanChunks(){
    stack<string> dirsToTraverse;
    auto receiveFolder = _syncFolder;
    receiveFolder = receiveFolder.append(".sib/blob");
    if(!std::filesystem::exists(receiveFolder))
        return;  // no chunks because whole folder doesn't exist
    dirsToTraverse.push(receiveFolder);
    while(dirsToTraverse.size() !=0){
        const string dirToTraverse = dirsToTraverse.top();
        dirsToTraverse.pop();
        for (const auto& entry : filesystem::directory_iterator(dirToTraverse)) {
            const auto filenameStr = entry.path().filename().string();
            if (entry.is_directory()) {
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
                Blob b(entry.path());
                b.removeChunkFile();
            }
            else
                LOG_ERROR("Unknown file type: " + filenameStr);
        }
    }
}


void Peer::addPeerId(const PeerId& peerId){
    _peerIds.push_back(peerId);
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
    if (shardNum == 0U)
        return (*_peerIds.begin());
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


void Peer::sendPing(const PeerId& pId){
    UdpPayloadPing payload;
    payload._command = Command::Ping;
    payload._pingNum = 1U;
    payload._accountNum = _myId._accountNum;

    UdpRawPacket packet = payload.toRawPacket();
    sendPacket(packet, pId);
}


void Peer::sendPong(const PacketBuffer& packetIn){
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Send pong");
    UdpPayloadPing payload;
    payload._command = Command::Pong;
    payload._accountNum = _myId._accountNum;
    payload._pingNum = UdpPayloadPing((*packetIn._pUdpRawPacket))._pingNum;
    PeerId pId = getPeerByIp(packetIn._senderId._ip);

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, pId);
}


void Peer::sendFileChunk(const Blob& blob, const uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId){
    UdpPayloadChunk payload;
    payload._fileHash = blob.hash();
    payload._shardNum = blob.shard();
    payload._chunkNum = chunkNum;
    payload._chunk = chunk;
    payload._len = fs::file_size(blob.path());
    payload._accountNum = _myId._accountNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, peerId);
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Send chunk: " + to_string(chunkNum) + " Peer port: " + std::to_string(_myId._port));
    LOG_DBG(payload._shardNum);
}


void Peer::processRequestFile(const PacketBuffer& packet){
    UdpPayloadRequestFile payload((*packet._pUdpRawPacket));
    auto fileToSend = _syncFolder;
    fileToSend  = fileToSend.append(".sib/blob");
    fileToSend /= std::to_string(payload._accountNum);
    fileToSend /= hashToHex(payload._fileHash) + "_" + std::to_string(payload._shardNum);
    LOG_DBG(payload._accountNum);
    LOG_INFO(fileToSend);
    sendNotifyNewFile(fileToSend, getPeerByPeerNum(payload._peerNum));
}


void Peer::requestChunks(const Blob& b, const uint32_t peerNum, const size_t totalChunks){
    UdpPayloadRequestChunk payloadOut;
    payloadOut._fileHash = b.hash();
    payloadOut._shardNum = b.shard();
    payloadOut._accountNum = _myId._accountNum;
    payloadOut._peerNum = _myId._peerNum;

    for (size_t chunkNum = 0; chunkNum < totalChunks; chunkNum++){
        payloadOut._chunkNum = chunkNum;
        LOG_INFO("[" + std::to_string(_myId._peerNum) + "] " +
                "Requesting chunk: " + std::to_string(payloadOut._fileHash) +
                "_" + std::to_string(payloadOut._shardNum) +
                " (" + std::to_string(payloadOut._chunkNum) + ")");
        UdpRawPacket packetOut = payloadOut.toRawPacket();
        sendPacket(packetOut, getPeerByPeerNum(peerNum));
    }
}


void Peer::processNotifyNewFile(const PacketBuffer& packet){
    UdpPayloadNotifyNewFile payload((*packet._pUdpRawPacket));
    auto fileToRequest = _syncFolder;
    fileToRequest = fileToRequest.append(".sib/blob");
    fileToRequest /= std::to_string(payload._accountNum);
    fileToRequest /= hashToHex(payload._fileHash) + "_" + std::to_string(payload._shardNum);
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] " + 
            "Notified of new file: " + fileToRequest.string());
    Blob b(fileToRequest);
    requestChunks(b, payload._peerNum, payload._chunks);
}


void Peer::sendNotifyNewFile(const fs::path& path){
    Blob b(path);
    if(b.shard() == 0){
        for (const auto& p: _peerIds){
            if (_myId._peerNum == p._peerNum)
                continue;
            sendNotifyNewFile(path, p);
        }
    }else{
        sendNotifyNewFile(path, getPeerByShardNum(b.shard()));
    }
}

void Peer::sendNotifyNewFile(const fs::path& path, const PeerId& peerId){
    Blob b(path);
    UdpPayloadNotifyNewFile payload;
    payload._accountNum = _myId._accountNum;
    payload._peerNum = _myId._peerNum;
    payload._fileHash = b.hash();
    payload._shardNum = b.shard();
    payload._chunks = b.getNumChunks();
    UdpRawPacket packetOut = payload.toRawPacket();
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Sending notification for file: " + path.string() +
            " to peer: " + std::to_string(peerId._peerNum));
    sendPacket(packetOut, peerId);
}


void Peer::processRequestChunk(const PacketBuffer& packet){
    UdpPayloadRequestChunk payload((*packet._pUdpRawPacket));
    auto fileToSend = _syncFolder;
    fileToSend = fileToSend.append(".sib/blob");
    fileToSend /= std::to_string(payload._accountNum);
    fileToSend /= hashToHex(payload._fileHash) + "_" + std::to_string(payload._shardNum);
    const uint32_t chunkNum = payload._chunkNum;
    LOG_DBG(payload._accountNum);
    LOG_INFO(fileToSend);
    sendFile(fileToSend, getPeerByPeerNum(payload._peerNum), chunkNum);
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload(packetIn);
    vector<uint8_t> data(payload._chunk.begin(), payload._chunk.end());
    auto receiveFile = _syncFolder;
    receiveFile = receiveFile.append(".sib/blob");
    receiveFile /= std::to_string(payload._accountNum);
    receiveFile /= hashToHex(payload._fileHash);
    const fs::path receiveBase = receiveFile;
    receiveFile += "_" + std::to_string(payload._shardNum);
    const uint64_t byteOffset = payload._chunkNum * CHUNK_BYTES;
    if(byteOffset + data.size() > payload._len)
        data.resize(payload._len - byteOffset);  // don't write past end of file on on last chunk

    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Saving chunk: " + receiveFile.string() + " Peer port: " + std::to_string(_myId._port));
    saveBytesToFile(data, receiveFile, byteOffset);
    Blob b(receiveFile);
    b.setChunkFileBit(ChunkStatus::Received, payload._chunkNum, payload._len);

    if (b.allShardsFullyReceived()){
        LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Fully received file: " + receiveFile.string());
        _filesReceived.push_back(receiveBase);
    }
}


void Peer::processUpload(UdpRawPacket packetIn){
    UdpPayloadUploadDownloadDir payload(packetIn);
    auto receiveFolder = _syncFolder;
    receiveFolder = receiveFolder.append(".sib/blob");
    receiveFolder /= std::to_string(_myId._accountNum);
    _controller.uploadDir(_syncFolder, receiveFolder);
    const auto fileToUpload = _controller.getAnyFilesToUpload();
    for (const auto& f : fileToUpload){
        sendNotifyNewFile(f);
    }
}


void Peer::processDownload(UdpRawPacket){
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Beginning download");
    _controller.beginDownload();
}


int Peer::processDataIn(){
    PacketBuffer newPacketBuf = _net.receivePacket();
    if (!newPacketBuf._readyToProcess)
	return 0;
    UdpRawPacket packet = *(newPacketBuf._pUdpRawPacket);
    Command c = packet.command();
    
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Processing command: " + toString(c) + " Peer port: " + std::to_string(_myId._port));

    switch(c){
        case Command::Ping:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received ping");
            sendPong(newPacketBuf);
            return 0;
        case Command::SaveChunk:
            processSaveChunk(packet);
            return 0;
        case Command::RequestFile:
            processRequestFile(newPacketBuf);
            return 0;
        case Command::UploadDir:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received upload dir command");
            processUpload(packet);
            return 0;
        case Command::DownloadDir:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received download dir command");
            processDownload(packet);
            return 0;
        case Command::NotifyNewFile:
            processNotifyNewFile(newPacketBuf);
            return 0;
        case Command::RequestChunk:
            processRequestChunk(newPacketBuf);
            return 0;
        case Command::Exit:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received exit command");
            return 1;
        default:
            return 0;
    }
}


void Peer::processDataOut(){
    if(_filesToSend.size() == 0U)
        return;
    const fs::path toSend = _filesToSend.front()._filePath;

    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Processing file out: " + toSend.string());
    Blob b(toSend);
    ssize_t chunkNum = _filesToSend.front()._chunkNum;
    Chunk chunk; 
    if(chunkNum != UNDEFINED_CHUNK){
        chunk = b.getChunk(chunkNum);
        sendFileChunk(b, chunkNum, chunk, _filesToSend.front()._peerId);
        _filesToSend.pop_front();
        return;
    }
}


int Peer::sendPacket(UdpRawPacket& packet, const PeerId& peerId){
    addPeerId(peerId);  // add to known peers if not already
    return _net.sendPacket(packet, peerId);
}





