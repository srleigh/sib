#pragma once

#include "udpPayloads.hpp"
#include "uv.h"
#include "chunker.hpp"
#include "hash.hpp"
#include "uvUdpCallbacks.hpp"
#include "controller.hpp"

#include <filesystem>
#include <list>
#include <cstring>
#include <map>
#include <memory>
#include <set>
#include <bitset>


constexpr size_t MAX_SHARDS = 8U;

class PeerId{
  public:
    PeerId() { _shards.reset(); }

    PeerId(const std::string& ip, const uint32_t port): _ip(ip), _port(port){
       _shards.reset();
    }

    PeerId(const std::string& ip, const uint32_t port, const uint8_t shardNum): _ip(ip), _port(port){
        _shards.reset();
        _shards.set(shardNum);
    }

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards): _ip(ip), _port(port), _shards(shards) { }

    // Used to include in set
    inline bool operator <(const PeerId& other) const{
        const std::string myString(_ip + std::to_string(_port));
        const std::string otherString(other._ip + std::to_string(other._port));
        return std::strcmp(myString.c_str(), otherString.c_str());
    }

    bool hasShard(const size_t shard) const{
        return _shards[shard];
    }

    std::string _ip;
    uint32_t _port;
    std::bitset<MAX_SHARDS> _shards;
    uint32_t _accountNum;  // unique identifier for every account
    uint32_t _peerNum;  // unique identifier for every peer
};


struct PacketBuffer{
    PacketBuffer(){
        _readyToProcess = false;
        _senderId = PeerId("0.0.0.0",0);
        _pUdpRawPacket = std::make_unique<UdpRawPacket>();
    }

    bool _readyToProcess;
    PeerId _senderId;
    std::unique_ptr<UdpRawPacket> _pUdpRawPacket;
};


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

    Peer(const std::filesystem::path& receiveFolder, const PeerId& myPeerId);

    ~Peer();

    /** Looks at shardNum, and sends to peer storing those shards */
    void sendFile(const std::filesystem::path& path);

    void sendFile(const std::filesystem::path& path, const PeerId& peerId);

    void requestFile(const std::filesystem::path& path);

    void sendPing(const PeerId& pId);

    void addPeerId(const PeerId& peerId);

    void cycle(unsigned int cycles = 1U);

    void cleanChunks();

    /** Add all files in toSend folder to filesToSend queue */
    void processUpload(UdpRawPacket packetIn);

    void processDownload(UdpRawPacket packetIn);

  private:
    void sendPong(const PacketBuffer& packet);

    void sendFileChunk(const std::filesystem::path& path, uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId);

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

    // Allow access to callbacks
    template<size_t T>
    friend class UvUdpCallbacks;

    /** Callback from uvlib to allocate a new udp buffer */
    void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);

    /** Callback from uvlib to process new udp data */
    void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags);

    uv_loop_t _uvLoop;
    uv_udp_t _sendSocket;
    uv_udp_t _recvSocket;

    std::list<FilePeerPair> _filesToSend;

    std::set<PeerId> _peerIds;

    PeerId _myId;

    /** Buffer for incoming udp packets
     *
     * Key is pointer to UdpRawPacket data.  This is so the c callback can find this packet quickly give only the raw udp data pointer.
     * pair.first is true when packet is filled and ready to process
     * pair.second is the actual packet
     */
    std::map<const uint8_t*, PacketBuffer> _udpPacketBuffer;

    std::vector<std::filesystem::path> _filesReceived;
    
    std::filesystem::path _receiveFolder;  // folder to save new files in

  public:
    std::filesystem::path _syncFolder;  // folder to synchronized (has user files)


    uint64_t _ticks;

    CallbackSet* _pCallbackSet;

    Controller _controller;

    std::string _fileTreeHash;
    size_t _fileTreePadding;
    bool _downloading;
};



