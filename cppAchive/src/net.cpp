#include "net.hpp"
#include "log.hpp"

#include <iostream>



Net::Net(){
    uv_loop_init(&_uvLoop);
    _pCallbackSet = CallbackSet::newCallbackSet();
    (*_pCallbackSet->_ppNet) = this;  // redirect callback back to member functions of this object
}


Net::~Net(){
    uv_loop_close(&_uvLoop);
    _pCallbackSet->_taken = false;
}

void Net::receiveAll(){
    do{
        _gotNewPacket = false;
        uv_run(&_uvLoop, UV_RUN_NOWAIT);
    }while(_gotNewPacket);
}


int Net::sendPacket(UdpRawPacket& packet, const PeerId& peerId){
    uv_buf_t msg;
    msg.base = reinterpret_cast<char*>(packet.data());
    msg.len = MAX_UPD_PACKET_SIZE;
    struct sockaddr_in to_addr;
    uv_ip4_addr(peerId._ip.c_str(), peerId._port, &to_addr);
    const int bytesSent = uv_udp_try_send(&_sendSocket, &msg, 1, (const struct sockaddr *)&to_addr);
    LOG_INFO("" + std::to_string(bytesSent) + " bytes sent to peer " +
            peerId._ip + ":" + std::to_string(peerId._port));
    if(bytesSent < 0){
        const std::string errorName(uv_err_name(bytesSent));
        const std::string errorMsg(uv_strerror(bytesSent));
        LOG_ASSERT(false, "Send failed: " + errorName + ": " + errorMsg);
    }
    return bytesSent;
}


PacketBuffer Net::receivePacket(){
    for (const auto& [k, val] : _udpPacketBuffer){
        if(val._readyToProcess){
	    PacketBuffer copyOut = val;
	    _udpPacketBuffer.erase(k);  // always delete packet even if processing failed?
	    return copyOut;
        }
    }
    return PacketBuffer();
}


void Net::bindSockets(const size_t receivePort){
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

    if(sBindResult == 0 && rBindResult == 0){
        LOG_USRMSG("Bound to sockets success.  Receive port: " + std::to_string(receivePort));
    }
    else
    {
        LOG_ERROR(std::string("Failed to bind sockets.") +
               "  Receive port: " + std::to_string(receivePort) +
               "  libuv receive socket error code: " + uv_err_name(rBindResult) +
               "  libuv send socket error code: " + uv_err_name(sBindResult));
    }
}


void Net::allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
    PacketBuffer newBuf;
    uint8_t* ptrData = newBuf._pUdpRawPacket->data();
    _udpPacketBuffer.emplace(std::make_pair(ptrData, std::move(newBuf)));
    buf->base = reinterpret_cast<char*>(ptrData);
    buf->len = MAX_UPD_PACKET_SIZE;
}


void Net::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    _gotNewPacket = true;
    if(buf == nullptr || buf->base == nullptr || buf->len == 0)
        return;
    const auto packetIdx = reinterpret_cast<uint8_t*>(buf->base);
    _udpPacketBuffer[packetIdx]._readyToProcess = true;

    if(addr == nullptr)
        return;
    char sender[17] = { 0 };
    uv_ip4_name((const struct sockaddr_in*) addr, sender, 16);
    //LOG_INFO("[" + std::to_string(_myId._peerNum) + "] New Udp.  Sender name: " + string(sender));
    _udpPacketBuffer[packetIdx]._senderId._ip = std::string(sender);
}


void testNet(){
    std::cout << "\n### Net" << std::endl;
    Net();
}

