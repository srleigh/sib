#pragma once

#include "uv.h"

#include <filesystem>
#include <array>
#include <queue>
#include <cstring>

enum class Command :uint8_t{
    Ping = 0,
    Pong = 1
};



class Peer{
  public:
    static constexpr int MAX_UPD_PACKET_SIZE = 600;
    static constexpr uint32_t RECEIVE_PORT = 9000U;
    using UdpRawPacket = std::array<char, MAX_UPD_PACKET_SIZE>;

    struct UdpPingPayload{
        UdpRawPacket toRawPacket(){
            UdpRawPacket packet;
            std::memcpy(&packet, this, sizeof(UdpPingPayload));
            return packet;
        }

        uint8_t _version;
        Command _command;
        uint32_t _pingNum;
    };

    struct UdpChunkPayload{
        uint8_t _version;
        Command _command;
        uint32_t _chunkNum;
        std::array<uint8_t, 490> _chunk;
    };

    Peer();

    void sendFile(const std::filesystem::path path);

    void sendPing();

    void receiveFile(const std::filesystem::path path);

    void bindSockets();

    void connect();

    void cycle(unsigned int cycles);

    void sendPacket(UdpRawPacket& packet);

  public:
    static void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);

    static void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags);

    static void processSendUdp(uv_udp_send_t* req, int status);

    static Command getPacketCommand(const UdpRawPacket& packet);

    uv_loop_t* _pLoop;
    uv_udp_t _sendSocket;
    uv_udp_t _recvSocket;
    static std::queue<UdpRawPacket> _dataIn;
    static std::queue<UdpRawPacket> _dataOut;
};


void testPeer();
