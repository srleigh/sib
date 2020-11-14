#pragma once

#include "uv.h"
#include "uvUdpCallbacks.hpp"
#include "udpPayloads.hpp"

#include <map>
#include <bitset>
#include <cstring>
#include <memory>


constexpr size_t MAX_SHARDS = 8U;



class PeerId{
  public:
    PeerId() { _shards.reset(); }

    PeerId(const std::string& ip, const uint32_t port): _ip(ip), _port(port){
       _shards.reset();
    }

    PeerId(const std::string& ip, const uint32_t port, const uint8_t shardNum): _ip(ip), _port(port){
        _shards.reset();
        _shards.set(shardNum-1);
    }

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards):
        _ip(ip), _port(port), _shards(shards) { }

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards, const uint32_t peerNum):
        _ip(ip), _port(port), _shards(shards), _peerNum(peerNum) { }

    // Used to include in set
    inline bool operator <(const PeerId& other) const{
        const std::string myString(_ip + std::to_string(_port));
        const std::string otherString(other._ip + std::to_string(other._port));
        return std::strcmp(myString.c_str(), otherString.c_str());
    }

    bool hasShard(const size_t shard) const{
        return _shards[shard-1];
    }

    std::string _ip;
    uint32_t _port;
    std::bitset<MAX_SHARDS> _shards;
    uint32_t _accountNum = 1U;  // unique identifier for every account
    uint32_t _peerNum;  // unique identifier for every peer
};


struct PacketBuffer{
    PacketBuffer(){
        _readyToProcess = false;
        _senderId = PeerId("0.0.0.0",0);
        _pUdpRawPacket = std::make_unique<UdpRawPacket>();
    }

    PacketBuffer(const PacketBuffer& other){
	_readyToProcess = other._readyToProcess;
	_senderId = other._senderId;
        _pUdpRawPacket = std::make_unique<UdpRawPacket>(*other._pUdpRawPacket);
    }

    // these move semantics kinda suck.  Is there a way to design this class without a pointer?
    PacketBuffer(PacketBuffer&& other){
	_readyToProcess = other._readyToProcess;
	_senderId = other._senderId;
        _pUdpRawPacket = std::move(other._pUdpRawPacket);
    }

    bool _readyToProcess;
    PeerId _senderId;
    std::unique_ptr<UdpRawPacket> _pUdpRawPacket;
};


class Net{

  public:
    Net();
    ~Net();
    void cycle();
    int sendPacket(UdpRawPacket& packet, const PeerId& peerId);
    PacketBuffer receivePacket();
    void bindSockets(const size_t receivePort = DEFAULT_RECEIVE_PORT);

  private:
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
    CallbackSet* _pCallbackSet;

    /** Buffer for incoming udp packets
     *
     * Key is pointer to UdpRawPacket data.
     * This is so the C callback can find this packet quickly give only the raw udp data pointer.
     */
    std::map<const uint8_t*, PacketBuffer> _udpPacketBuffer;
};


void testNet();
