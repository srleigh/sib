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


Peer::Peer(const std::filesystem::path& syncFolder, const PeerId& myPeerId){
    createDirsRecursive(createPath({syncFolder.string(), ".sib/blob"}));
    _syncFolder = syncFolder;
    _myId = myPeerId;
    _net.bindSockets(_myId._port);
}


Peer::Peer(const std::filesystem::path& syncFolder, const uint32_t myPeerNum){
    _syncFolder = syncFolder;
    auto peerIdFilePath = createPath({syncFolder.string(), ".sib/2"});
    auto peerIds = PeerId::readFromJson(peerIdFilePath);
    for (const auto& pId : peerIds){
        if(pId._peerNum == myPeerNum){
            _myId = pId;
        }
        _peerIds.push_back(pId);
    }
    _net.bindSockets(_myId._port);
}


void Peer::sendChunk(const fs::path& path, const PeerId& peerId, const uint32_t chunkNum){
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "]" + 
            " File to send: " + path.filename().string() + "," + 
            " Peer: " + std::to_string(peerId._peerNum) + ", " +
            " Chunk: " + std::to_string(chunkNum));
    _chunksToSend.emplace_back(path, peerId, chunkNum);
}


int Peer::cycle(unsigned int cycles){
    for (int i = 0; i < cycles; i++){
	_net.cycle();
        int ret = processDataIn();
        if (ret!=0){
            return ret;
        }
        processDataOut();
        std::vector<Blob> filesToDownload = _localFs.cycle(_filesReceived, _syncFolder);
        for (const auto& f: filesToDownload){
            const auto shard = f.shard();
            if(shard != 0){
                requestChunks(f, getPeerByShardNum(shard)._peerNum, 1, 0);
            }
            else{
                // todo: currently head file is only requested from one peer, but could come from any/all
                requestChunks(f, getPeerByShardNum(shard)._peerNum, 1, 0);
            }
        }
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
    payload._peerNum = _myId._peerNum;
    payload._chunkNum = chunkNum;
    payload._chunk = chunk;
    payload._len = fs::file_size(blob.path());
    payload._accountNum = _myId._accountNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, peerId);
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Send chunk: " + to_string(chunkNum) + " Peer port: " + std::to_string(_myId._port));
    LOG_DBG(payload._shardNum);
}


void Peer::requestChunks(const Blob& b, const uint32_t peerNum, const size_t totalChunks, const size_t startChunk){
    UdpPayloadRequestChunk payloadOut;
    payloadOut._fileHash = b.hash();
    payloadOut._shardNum = b.shard();
    payloadOut._accountNum = _myId._accountNum;
    payloadOut._peerNum = _myId._peerNum;

    for (size_t chunkNum = startChunk; chunkNum < totalChunks; chunkNum++){
        payloadOut._chunkNum = chunkNum;
        LOG_INFO("[" + std::to_string(_myId._peerNum) + "] " +
                "Requesting chunk: " + std::to_string(payloadOut._fileHash) +
                "_" + std::to_string(payloadOut._shardNum) +
                " (" + std::to_string(payloadOut._chunkNum) + ")");
        UdpRawPacket packetOut = payloadOut.toRawPacket();
        sendPacket(packetOut, getPeerByPeerNum(peerNum));
    }
}


void Peer::sendNotifyNewFile(const fs::path& path){
    Blob b(path);
    if(b.shard() == 0){
        for (const auto& p: _peerIds){
            if (_myId._peerNum == p._peerNum)
                continue;
            sendChunk(path, p, 0U);
        }
    }else{
        sendChunk(path, getPeerByShardNum(b.shard()), 0U);
    }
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
    sendChunk(fileToSend, getPeerByPeerNum(payload._peerNum), chunkNum);
}


void Peer::sendVerify(){
    LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Send verify");
    UdpPayloadVerify payload;
    payload._peerNum = _myId._peerNum;
    payload._verifyStatus = UdpPayloadVerify::VerifyStatus::Request;
    payload._fileTreeHash = _localFs.getHeadHash(_syncFolder);

    for (const auto& pId : _peerIds){
        UdpRawPacket packetOut = payload.toRawPacket();
        sendPacket(packetOut, pId );
    }
}


void Peer::processVerify(const PacketBuffer& packet){
    UdpPayloadVerify payloadIn(*packet._pUdpRawPacket);
    if(payloadIn._verifyStatus == UdpPayloadVerify::VerifyStatus::Request){
        LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Verifying local FS");
        UdpPayloadVerify payloadOut;
        payloadOut._fileTreeHash = payloadIn._fileTreeHash;
        payloadOut._peerNum = _myId._peerNum;
        payloadOut._verifyStatus = UdpPayloadVerify::VerifyStatus::Failed;
        
        if(_localFs.verify(_syncFolder, payloadIn._fileTreeHash, _myId._shards)){
            payloadOut._verifyStatus = UdpPayloadVerify::VerifyStatus::Passed;
            // todo: cleanup local FS?
        }
        else{
            _localFs.verify(_syncFolder, payloadIn._fileTreeHash, _myId._shards);
            LOG_ASSERT(false, "verify failed");
        }
        UdpRawPacket packet = payloadOut.toRawPacket();
        sendPacket(packet, getPeerByPeerNum(payloadIn._peerNum));
    } else if(payloadIn._verifyStatus == UdpPayloadVerify::VerifyStatus::Passed){
        LOG_USRMSG("Got verification success from peer: " + std::to_string(payloadIn._peerNum));
        // todo: do something...
    } else if(payloadIn._verifyStatus == UdpPayloadVerify::VerifyStatus::SendRequests){
        sendVerify();
    }
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload(packetIn);
    vector<uint8_t> data(payload._chunk.begin(), payload._chunk.end());
    const auto receiveBase = createPath(_syncFolder, "/.sib/blob/",
            std::to_string(payload._accountNum), "/", hashToHex(payload._fileHash));
    const auto receiveFile = createPath(receiveBase, "_", std::to_string(payload._shardNum));
    const uint64_t byteOffset = payload._chunkNum * CHUNK_BYTES;
    if(byteOffset + data.size() > payload._len)
        data.resize(payload._len - byteOffset);  // don't write past end of file on on last chunk

    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Saving chunk: " + receiveFile.filename().string() + " Peer port: " + std::to_string(_myId._port));
    saveBytesToFile(data, receiveFile, byteOffset);
    Blob b(receiveFile);
    b.setChunkFileBit(ChunkStatus::Received, payload._chunkNum, payload._len);
    if(payload._chunkNum == 0U){
        uint32_t numChunks = (payload._len + CHUNK_BYTES - 1) / CHUNK_BYTES;
        requestChunks(b, payload._peerNum, numChunks, 1);
    }

    if (b.allShardsFullyReceived()){
        LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Fully received file: " + receiveFile.filename().string());
        _filesReceived.push_back(receiveBase);
    }
}


void Peer::processUpload(UdpRawPacket packetIn){
    LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Beginning upload");
    UdpPayloadUploadDownloadDir payload(packetIn);
    auto receiveFolder = _syncFolder;
    receiveFolder = receiveFolder.append(".sib/blob");
    receiveFolder /= std::to_string(_myId._accountNum);
    const auto filesToUpload = _localFs.uploadDir(_syncFolder, receiveFolder, _myId._peerNum);
    for (const auto& f : filesToUpload){
        sendNotifyNewFile(f);
    }
}


void Peer::processDownload(UdpRawPacket){
    LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Beginning download");
    _localFs.beginDownload();
}


int Peer::processDataIn(){
    PacketBuffer newPacketBuf = _net.receivePacket();
    if (!newPacketBuf._readyToProcess)
	return 0;
    UdpRawPacket packet = *(newPacketBuf._pUdpRawPacket);
    Command c = packet.command();
    
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Processing command: " + toString(c) + ", Peer port: " + std::to_string(_myId._port));

    switch(c){
        case Command::Ping:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received ping");
            sendPong(newPacketBuf);
            return 0;
        case Command::SaveChunk:
            processSaveChunk(packet);
            return 0;
        case Command::UploadDir:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received upload dir command");
            processUpload(packet);
            return 0;
        case Command::DownloadDir:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received download dir command");
            processDownload(packet);
            return 0;
        case Command::RequestChunk:
            processRequestChunk(newPacketBuf);
            return 0;
        case Command::Verify:
            processVerify(newPacketBuf);
            return 0;
        case Command::Exit:
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Received exit command");
            return 1;
        default:
            return 0;
    }
}


void Peer::processDataOut(){
    if(_chunksToSend.size() == 0U)
        return;
    const fs::path toSend = _chunksToSend.front()._filePath;

    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Processing file out: " + toSend.filename().string());
    Blob b(toSend);
    ssize_t chunkNum = _chunksToSend.front()._chunkNum;
    Chunk chunk; 
    if(chunkNum != UNDEFINED_CHUNK){
        chunk = b.getChunk(chunkNum);
        sendFileChunk(b, chunkNum, chunk, _chunksToSend.front()._peerId);
        _chunksToSend.pop_front();
        return;
    }
}


int Peer::sendPacket(UdpRawPacket& packet, const PeerId& peerId){
    return _net.sendPacket(packet, peerId);
}


