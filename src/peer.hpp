#pragma once

#include "uv.h"
#include "chunker.hpp"
#include "hash.hpp"
#include "uvUdpCallbacks.hpp"

#include <filesystem>
#include <array>
#include <list>
#include <cstring>
#include <map>
#include <memory>

enum class Command: uint8_t{
    None = 0U,
    Ping = 1U,
    Pong = 2U,
    InitFile = 3U,
    SaveChunk = 4U
};


inline std::string toString(const Command c){
    switch(c){
        case Command::None: return {"None"};
        case Command::Ping: return {"Ping"};
        case Command::Pong: return {"Pong"};
        case Command::SaveChunk: return {"SaveChunk"};
    }
    return {"Unknown"};
}


constexpr size_t MAX_UPD_PACKET_SIZE = 600;
constexpr uint32_t DEFAULT_RECEIVE_PORT = 9000U;


struct UdpRawPacket{
    UdpRawPacket(){ _data.fill(0); }

    Command command(){ return static_cast<Command>(_data[1]); }

    uint8_t* data(){ return _data.data(); }

    std::array<uint8_t, MAX_UPD_PACKET_SIZE> _data;
};


template <class Derived>
class UdpPayloadGeneral{
  public:
    UdpPayloadGeneral(): _version(0U){}

    Derived& fromPacket(UdpRawPacket packet){ 
        std::memcpy(this, &packet, sizeof(Derived));
        return *(static_cast<Derived*>(this));
    }

    UdpRawPacket toRawPacket(){
        UdpRawPacket packet;
        std::memcpy(&packet, this, sizeof(Derived));
        return packet;
    }

    uint8_t _version;
    Command _command;
};


class UdpPayloadPing: public UdpPayloadGeneral<UdpPayloadPing>{
  public:
    UdpPayloadPing() = default;
    UdpPayloadPing(const UdpRawPacket& raw){
        fromPacket(raw);
    }
    uint32_t _pingNum;
};


class UdpPayloadChunk: public UdpPayloadGeneral<UdpPayloadChunk>{
  public:
    UdpPayloadChunk(){ _command = Command::SaveChunk; }
    UdpPayloadChunk(const UdpRawPacket& raw){ fromPacket(raw); }

    std::string pprintAsLetters() const{
        std::string out;
        out += "Hash: " + hashToHex(_fileHash) + " ChunkNum: " + std::to_string(_chunkNum) + "\n";
        return out;
    }
    uint64_t _fileHash;
    uint64_t _len;  // length of file in bytes
    uint32_t _chunkNum;

    std::array<uint8_t, CHUNK_BYTES> _chunk;
};


class Peer{
  public:
    Peer();

    Peer(const std::filesystem::path receiveFolder, size_t callbackSet = 0U, size_t receivePort = DEFAULT_RECEIVE_PORT);

    void sendFile(const std::filesystem::path path);

    void sendPing();

    void sendPong(UdpRawPacket packet);

    void sendFileChunk(const std::filesystem::path path, size_t chunkNum, const Chunk& chunk);

    void processSaveChunk(UdpRawPacket packetIn);

    void processDataIn();

    void processDataOut();

    void receiveFile(const std::filesystem::path path);

    void bindSockets(size_t callbackSet = 0U, size_t receivePort = DEFAULT_RECEIVE_PORT);

    void connect();

    void cycle(unsigned int cycles);

    void sendPacket(UdpRawPacket& packet);

    void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);

    void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags);

    uv_loop_t* _pLoop;
    uv_udp_t _sendSocket;
    uv_udp_t _recvSocket;
    std::list<UdpRawPacket> _udpDataInBuffer;  // buffers where uv reads in raw udp data
    std::list<UdpRawPacket> _udpToProcessBuffer;  // buffers for udp packets that need to be processed
    std::list<std::filesystem::path> _filesToSend;
    std::map<const uint8_t*, std::pair<bool, std::unique_ptr<UdpRawPacket>>> _udpPacketBuffer;

    std::filesystem::path _receiveFolder;  // folder to save new files in

    Chunker _chunker;

    uint64_t _ticks;
};




void testPeer();

