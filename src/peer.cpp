#include "peer.hpp"
#include "fileUtil.hpp"
#include "log.hpp"
#include "util.hpp"
#include "blob.hpp"

#include <iomanip>
#include <stack>


using namespace std;
namespace fs = filesystem;


Peer::Peer(const fs::path& syncFolder, const PeerId& myPeerId){
    createDirsRecursive(createPath({syncFolder.string(), ".sib/blob"}));
    _syncFolder = syncFolder;
    _myId = myPeerId;
    _net.bindSockets(_myId._port);
}


Peer::Peer(const fs::path& syncFolder, const uint32_t myPeerNum){
    _syncFolder = syncFolder;
    auto peerIdFilePath = createPath({syncFolder.string(), ".sib/2"});
    _peerIds = PeerId::readFromJson(peerIdFilePath);
    for (const auto& pId : _peerIds){
        if(pId._peerNum == myPeerNum){
            _myId = pId;
        }
    }
    _net.bindSockets(_myId._port);
}


void Peer::sendChunk(const fs::path& path, const PeerId& peerId, const uint32_t chunkNum){
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "]" + 
            " File to send: " + path.filename().string() + "," + 
            " Peer: " + std::to_string(peerId._peerNum) + ", " +
            " Chunk: " + std::to_string(chunkNum));

    const Blob blob(path);
    UdpPayloadChunk payload;
    payload._fileHash = blob.hash();
    payload._shardNum = blob.shard();
    payload._peerNum = _myId._peerNum;
    payload._chunkNum = chunkNum;
    payload._chunk = _localFs.loadChunk(path, chunkNum);
    LOG_ASSERT(fs::exists(blob.path()), "Tried to get file size, but file doesn't exist:\n" + blob.path().string());
    payload._len = fs::file_size(blob.path());
    payload._accountNum = _myId._accountNum;

    _chunksToSend.emplace_back(peerId, payload);
}


int Peer::cycle(unsigned int cycles){
    for (int i = 0; i < cycles; i++){
        if (_ticks % 5000 == 0){
            LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Ticks: " + std::to_string(_ticks));
        }else{
            LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Ticks: " + std::to_string(_ticks));
        }

	_net.receiveAll();
        int ret = processDataIn();
        if (ret == -1)
            return ret;
        processDataOut();
        _localFs.processNewChunks(_chunksReceived, _syncFolder);
        const auto [path, chunk, peerNum] = _localFs.getNextDownload(_syncFolder, _myId._shards);
        if(path != fs::path()){
            Blob blob(path);
            const auto shard = blob.shard();
            int requestFromPeer = peerNum;
            if(peerNum == -1)
                requestFromPeer = _peerIds.getPeerByShardNum(shard)._peerNum;
            // todo: currently head file is only requested from one peer, but could come from any/all
            requestChunk(blob, requestFromPeer, chunk);
        }
        _chunksReceived.clear();
        _ticks++;
    }
    return 0;
}


void Peer::cleanChunks(){
    stack<string> dirsToTraverse;
    auto receiveFolder = _syncFolder;
    receiveFolder = receiveFolder.append(".sib/blob");
    if(!fs::exists(receiveFolder))
        return;  // no chunks because whole folder doesn't exist
    dirsToTraverse.push(receiveFolder);
    while(dirsToTraverse.size() !=0){
        const string dirToTraverse = dirsToTraverse.top();
        dirsToTraverse.pop();
        for (const auto& entry : fs::directory_iterator(dirToTraverse)) {
            if (entry.is_directory()) {
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
                Blob b(entry.path());
                b.removeChunkFile();
            }
            else
                LOG_ERROR("Unknown file type: " + entry.path().filename().string());
        }
    }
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
    PeerId pId = _peerIds.getPeerByIp(packetIn._senderId._ip);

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
    LOG_ASSERT(fs::exists(blob.path()), "Tried to get file size, but file doesn't exist:\n" + blob.path().string());
    payload._len = fs::file_size(blob.path());
    payload._accountNum = _myId._accountNum;

    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, peerId);
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Send chunk: " + to_string(chunkNum) + " Peer port: " + std::to_string(_myId._port));
    LOG_DBG(payload._shardNum);
}


void Peer::requestChunk(const Blob& b, const uint32_t peerNum, const size_t chunkNum){
    UdpPayloadRequestChunk payloadOut;
    payloadOut._fileHash = b.hash();
    payloadOut._shardNum = b.shard();
    payloadOut._accountNum = _myId._accountNum;
    payloadOut._peerNum = _myId._peerNum;
    payloadOut._chunkNum = chunkNum;
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] " +
            "Requesting chunk: " + hashToHex(payloadOut._fileHash) +
            "_" + std::to_string(payloadOut._shardNum) +
            " (" + std::to_string(payloadOut._chunkNum) + ")");
    UdpRawPacket packetOut = payloadOut.toRawPacket();
    sendPacket(packetOut, _peerIds.getPeerByPeerNum(peerNum));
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
        sendChunk(path, _peerIds.getPeerByShardNum(b.shard()), 0U);
    }
}


void Peer::processRequestChunk(const PacketBuffer& packet){
    UdpPayloadRequestChunk payload((*packet._pUdpRawPacket));
    Blob b{_syncFolder, payload._accountNum, payload._fileHash, payload._shardNum};
    const uint32_t chunkNum = payload._chunkNum;
    LOG_DBG(payload._accountNum);
    LOG_INFO(b.path());
    sendChunk(b.path(), _peerIds.getPeerByPeerNum(payload._peerNum), chunkNum);
}


void Peer::sendVerify(){
    LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Send verify");
    UdpPayloadVerify payload;
    payload._peerNum = _myId._peerNum;
    payload._verifyStatus = UdpPayloadVerify::VerifyStatus::Request;
    payload._fileTreeHash = _localFs.getHeadHash(_syncFolder);

    setNoShardsVerified();
    for (const auto& pId : _peerIds){
        UdpRawPacket packetOut = payload.toRawPacket();
        sendPacket(packetOut, pId );
    }
}


void Peer::setNoShardsVerified(){
    for(auto& status : _isShardSaved)
        status = false;
}


bool Peer::areAllShardsVerified(){
    for(const auto status : _isShardSaved)
        if(!status){
            return false;
        }
    return true;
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
            LOG_ASSERT(false, "verify failed");
        }
        UdpRawPacket packet = payloadOut.toRawPacket();
        sendPacket(packet, _peerIds.getPeerByPeerNum(payloadIn._peerNum));
    } else if(payloadIn._verifyStatus == UdpPayloadVerify::VerifyStatus::Passed){
        LOG_USRMSG("Got verification success from peer: " + std::to_string(payloadIn._peerNum));
        for (int shard = 1; shard <= 8U; shard++)
            if(payloadIn._peerNum == _peerIds.getPeerByShardNum(shard)._peerNum)
                _isShardSaved[shard-1] = true;
        if (areAllShardsVerified())
            LOG_USRMSG("All shards stored successfully!");
    } else if(payloadIn._verifyStatus == UdpPayloadVerify::VerifyStatus::SendRequests){
        sendVerify();
    }
}


void Peer::sendClean(){
    LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Send clean");
    UdpPayloadClean payload;
    for (const auto& pId : _peerIds){
        UdpRawPacket packetOut = payload.toRawPacket();
        sendPacket(packetOut, pId);
    }
}


void Peer::processClean(){
    _localFs.clean(_syncFolder, _myId._shards);
}


void Peer::processSaveChunk(UdpRawPacket packetIn){
    UdpPayloadChunk payload(packetIn);
    _chunksReceived.push_back(payload);
    LOG_INFO("[" + std::to_string(_myId._peerNum) + "] Saving chunk: " + hashToHex(payload._fileHash) +
            "_" + std::to_string(payload._shardNum) +
            ", chunkNum: " + std::to_string(payload._chunkNum) +
            ", totalLen[bytes]: " + std::to_string(payload._len));
    return;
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
    
    LOG_USRMSG("[" + std::to_string(_myId._peerNum) + "] Processing command: " + toString(c) +
            ", Peer port: " + std::to_string(_myId._port));

    switch(c){
        case Command::Ping:
            sendPong(newPacketBuf);
            return 1;
        case Command::SaveChunk:
            processSaveChunk(packet);
            return 1;
        case Command::UploadDir:
            processUpload(packet);
            return 1;
        case Command::DownloadDir:
            processDownload(packet);
            return 1;
        case Command::RequestChunk:
            processRequestChunk(newPacketBuf);
            return 1;
        case Command::Verify:
            processVerify(newPacketBuf);
            return 1;
        case Command::Clean:
            processClean();
            return 1;
        case Command::Exit:
            return -1;
        default:
            return 0;
    }
}


void Peer::processDataOut(){
    if(_chunksToSend.size() == 0U)
        return;
    auto [payload, peerId] = _chunksToSend.front();
    LOG_INFO("[" + std::to_string(_myId._peerNum) +
            "] Processing file out: " + hashToHex(payload._fileHash));
    UdpRawPacket packetOut = payload.toRawPacket();
    sendPacket(packetOut, peerId);
    _chunksToSend.pop_front();
    LOG_INFO("[" + std::to_string(_myId._peerNum) +
            "] Send chunk: " + to_string(payload._chunkNum) +
            " Peer port: " + std::to_string(_myId._port));
}


int Peer::sendPacket(UdpRawPacket& packet, const PeerId& peerId){
    return _net.sendPacket(packet, peerId);
}


