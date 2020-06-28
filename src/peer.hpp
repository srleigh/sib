#pragma once

#include "uv.h"
#include "chunker.hpp"
#include "hash.hpp"

#include <filesystem>
#include <array>
#include <list>
#include <cstring>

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
        case Command::InitFile: return {"InitFile"};
        case Command::SaveChunk: return {"SaveChunk"};
    }
    return {"Unknown"};
}


constexpr size_t MAX_UPD_PACKET_SIZE = 600;
constexpr uint32_t DEFAULT_RECEIVE_PORT = 9000U;


struct UdpRawPacket{
    UdpRawPacket(){ _data.fill(0); }

    Command command(){ return static_cast<Command>(_data[1]); }

    char* data(){ return _data.data(); }

    std::array<char, MAX_UPD_PACKET_SIZE> _data;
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


class UdpPayloadInitFile: public UdpPayloadGeneral<UdpPayloadInitFile>{
  public:
    UdpPayloadInitFile(){ _command = Command::InitFile; }
    UdpPayloadInitFile(const UdpRawPacket& raw){ fromPacket(raw); }

    uint64_t _fileHash;
    uint64_t _len;  // length of file in bytes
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

    void sendInitFile(const std::filesystem::path path);

    void sendFileChunk(const std::filesystem::path path, uint32_t chunkNum);

    void sendFileChunk(const std::filesystem::path path, size_t chunkNum, const Chunk& chunk);

    void processSaveChunk(UdpRawPacket packetIn);

    /** Allocate filespace to receive a new file
     *
     * Also allocate a file tracking which chunks have been received
     * so we can resume transfers
     */
    void processInitFile(UdpRawPacket packetIn);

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

    std::filesystem::path _receiveFolder;  // folder to save new files in

    Chunker _chunker;

    uint64_t _ticks;
};


template <size_t callbackIdx>
class uvUdpCallbacks{
  public:
    static void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
        uvUdpCallbacks::_pPeer->allocInBuf(handle, suggested_size, buf);
    }

    static void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
        uvUdpCallbacks::_pPeer->processNewUdp(handle, nread, buf, addr, flags);
    }

    static Peer * _pPeer;
};

template<size_t callbackIdx> Peer* uvUdpCallbacks<callbackIdx>::_pPeer;



struct CallbackSet{
    decltype(uvUdpCallbacks<0>::allocInBuf) * const _pallocInBuf;
    decltype(uvUdpCallbacks<0>::processNewUdp) * const _pProcessNewUdp;
    decltype(uvUdpCallbacks<0>::_pPeer) * const _ppPeer;

};

//  Having multiple Peers in one instance of the program is really a PITA because of the static c callbacks.
//  This workaround will create a new set of callbacks pointing to member functions, but it is still pretty ugly.
template class uvUdpCallbacks<0>;
template class uvUdpCallbacks<1>;

constexpr std::array<CallbackSet, 2> callbackSets{{
    {uvUdpCallbacks<0>::allocInBuf, uvUdpCallbacks<0>::processNewUdp, &(uvUdpCallbacks<0>::_pPeer)},
    {uvUdpCallbacks<1>::allocInBuf, uvUdpCallbacks<1>::processNewUdp, &(uvUdpCallbacks<1>::_pPeer)}
}};


void testPeer();

