#pragma once

#include "udpPayloads.hpp"
#include "uv.h"
#include "chunker.hpp"
#include "hash.hpp"
#include "uvUdpCallbacks.hpp"
#include "localFs.hpp"
#include "blob.hpp"
#include "net.hpp"

#include <filesystem>
#include <list>
#include <cstring>
#include <memory>
#include <bitset>
#include <vector>


constexpr uint32_t UNDEFINED_CHUNK = std::numeric_limits<uint32_t>::max();

struct ChunkPeerPair{
    ChunkPeerPair(const std::filesystem::path& p, const PeerId& pId, const uint32_t chunkNum):
        _filePath(p), _peerId(pId), _chunkNum(chunkNum){};

    const std::filesystem::path _filePath;
    const PeerId _peerId;
    const uint32_t _chunkNum;
};


class Peer{
  public:
    Peer(const std::filesystem::path& syncFolder, const PeerId& myPeerId);

    Peer(const std::filesystem::path& syncFolder, uint32_t myPeerNum);

    void sendChunk(const std::filesystem::path& path, const PeerId& peerId, uint32_t chunkNum = UNDEFINED_CHUNK);

    void sendPing(const PeerId& peerId);

    void sendVerify();

    void sendClean();

    void setNoShardsVerified();

    bool areAllShardsVerified();

    /** Returns non-zero on error */
    int cycle(unsigned int cycles = 1U);

    void cleanChunks();

    /** Add all files in toSend folder to filesToSend queue */
    void processUpload(UdpRawPacket packetIn);

    void processDownload(UdpRawPacket packetIn);

    PeerId getPeerId() const{ return _myId; }

  private:
    void sendPong(const PacketBuffer& packet);

    void sendFileChunk(const Blob& blob, uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId);

    void requestChunk(const Blob& b, uint32_t peerNum, size_t chunkNum);

    void sendNotifyNewFile(const std::filesystem::path& path);

    void processRequestChunk(const PacketBuffer& packet);

    void processVerify(const PacketBuffer& packet);

    void processClean();

    void processSaveChunk(UdpRawPacket packetIn);

    /** Returns number of packets processed.  -1 on exit */
    int processDataIn();

    void processDataOut();

    /** Returns number of bytes sent, or -ve value on error */
    int sendPacket(UdpRawPacket& packet, const PeerId& peerId);

    std::list<ChunkPeerPair> _chunksToSend;

    std::vector<UdpPayloadChunk> _chunksReceived;

    std::vector<int> _requestsInFlight;

    /** For verifying if shard has been saved in cloud */
    std::array<bool, 8U> _isShardSaved;

    PeerIds _peerIds;

    PeerId _myId;

    Net _net;
    
    LocalFs _localFs;

  public:
    std::filesystem::path _syncFolder;  // folder to synchronize (has user files)

    uint64_t _ticks = 0U;
};



