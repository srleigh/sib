#pragma once

#include "uv.h"
#include "uvUdpCallbacks.hpp"
#include "udpPayloads.hpp"
#include "peerId.hpp"

#include <map>
#include <bitset>
#include <cstring>
#include <memory>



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

    /** Continue reading in udp packets until no more are available */
    void receiveAll();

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

    bool _gotNewPacket;

    /** Buffer for incoming udp packets
     *
     * Key is pointer to UdpRawPacket data.
     * This is so the C callback can find this packet quickly give only the raw udp data pointer.
     */
    std::map<const uint8_t*, PacketBuffer> _udpPacketBuffer;
};


void testNet();

