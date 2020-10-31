#pragma once

#include "udpPayloads.hpp"
#include "uv.h"
#include "chunker.hpp"
#include "hash.hpp"
#include "uvUdpCallbacks.hpp"
#include "controller.hpp"
#include "blob.hpp"
#include "net.hpp"

#include <filesystem>
#include <list>
#include <cstring>
#include <map>
#include <memory>
#include <set>
#include <bitset>




struct FilePeerPair{
    FilePeerPair() = default;
    FilePeerPair(const std::filesystem::path& p, const PeerId& pId): _filePath(p), _peerId(pId){};

    std::filesystem::path _filePath;
    PeerId _peerId;
};


class Peer{
  public:
    Peer();

    Peer(const std::filesystem::path& receiveFolder, size_t receivePort = DEFAULT_RECEIVE_PORT, uint32_t myFingerPrint = 0U);

    Peer(const std::filesystem::path& receiveFolder, const std::filesystem::path& syncFolder, const PeerId& myPeerId);

    ~Peer();

    /** Looks at shardNum, and sends to peer storing those shards */
    void sendFile(const std::filesystem::path& path);

    void sendFile(const std::filesystem::path& path, const PeerId& peerId);

    void requestFile(const Blob& blob);

    void sendPing(const PeerId& pId);

    void addPeerId(const PeerId& peerId);

    void cycle(unsigned int cycles = 1U);

    void cleanChunks();

    /** Add all files in toSend folder to filesToSend queue */
    void processUpload(UdpRawPacket packetIn);

    void processDownload(UdpRawPacket packetIn);

  private:
    void sendPong(const PacketBuffer& packet);

    void sendFileChunk(const Blob& blob, uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId);

    void processRequestFile(const PacketBuffer& packet);

    void processSaveChunk(UdpRawPacket packetIn);

    void processDataIn();

    void processDataOut();

    void bindSockets(size_t receivePort = DEFAULT_RECEIVE_PORT);

    PeerId getPeerByIp(const std::string& ip);

    PeerId getPeerByPathOrShardNum(const std::filesystem::path& path, uint8_t shardNum);

    PeerId getPeerByShardNum(uint8_t shardNum);

    PeerId getPeerByPeerNum(uint32_t peerNum);

    /** Returns number of bytes sent, or -ve value on error */
    int sendPacket(UdpRawPacket& packet, const PeerId& peerId);

    std::list<FilePeerPair> _filesToSend;

    std::set<PeerId> _peerIds;

    PeerId _myId;

    Net _net;

    std::vector<Blob> _filesReceived;
    
  public:
    std::filesystem::path _receiveFolder;  // folder to save new files in

    std::filesystem::path _syncFolder;  // folder to synchronized (has user files)

    uint64_t _ticks;

    Controller _controller;
};



