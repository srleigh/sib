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
#include <set>

enum class Command: uint8_t{
    None = 0U,
    Ping = 1U,
    Pong = 2U,
    SaveChunk = 3U,
    RequestFile = 4U
};


inline std::string toString(const Command c){
    switch(c){
        case Command::None: return {"None"};
        case Command::Ping: return {"Ping"};
        case Command::Pong: return {"Pong"};
        case Command::SaveChunk: return {"SaveChunk"};
        case Command::RequestFile: return {"RequestFile"};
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
    UdpPayloadPing(const UdpRawPacket& raw){ fromPacket(raw); }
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


class UdpPayloadRequestFile: public UdpPayloadGeneral<UdpPayloadRequestFile>{
  public:
    UdpPayloadRequestFile(){ _command = Command::RequestFile; }
    UdpPayloadRequestFile(const UdpRawPacket& raw){ fromPacket(raw); }

    uint64_t _fileHash;
};



struct PeerId{
    PeerId() = default;
    PeerId(const std::string& ip, const uint32_t port): _ip(ip), _port(port){}

    // Used to include in set
    inline bool operator <(const PeerId& other) const{
        const std::string myString(_ip + std::to_string(_port));
        const std::string otherString(other._ip + std::to_string(other._port));
        return std::strcmp(myString.c_str(), otherString.c_str());
    }

    std::string _ip;
    uint32_t _port;
};


struct FileToSend{
    FileToSend() = default;
    FileToSend(const std::filesystem::path& path, const PeerId peerId) : _path(path), _peerId(peerId){}
    
    std::filesystem::path _path;
    PeerId _peerId;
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


class Peer{
  public:
    Peer();

    Peer(const std::filesystem::path& receiveFolder, size_t callbackSet = 0U, size_t receivePort = DEFAULT_RECEIVE_PORT);

    void sendFile(const std::filesystem::path& path, const PeerId& peerId = {"127.0.0.1", 9000});

    void sendPing(const PeerId& pId);

    void sendPong(const PacketBuffer& packet);

    void sendFileChunk(const std::filesystem::path& path, uint32_t chunkNum, const Chunk& chunk, const PeerId& peerId);

    void sendRequestFile(const uint64_t fileHash, const PeerId& peerId);

    void processRequestFile(const PacketBuffer& packet);

    void processSaveChunk(UdpRawPacket packetIn);

    void processDataIn();

    void processDataOut();

    void receiveFile(const std::filesystem::path& path);

    void bindSockets(size_t callbackSet = 0U, size_t receivePort = DEFAULT_RECEIVE_PORT);

    void cycle(unsigned int cycles);

    void addPeerId(const PeerId& peerId);

    PeerId getPeerByIp(const std::string& ip);

    /** Returns number of bytes sent, or -ve value on error */
    int sendPacket(UdpRawPacket& packet, const PeerId& peerId = {"127.0.0.1", 9000});

    void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);

    void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags);

    uv_loop_t* _pLoop;
    uv_udp_t _sendSocket;
    uv_udp_t _recvSocket;

    std::list<FileToSend> _filesToSend;

    std::set<PeerId> _peerIds;

    /** Buffer for incoming udp packets
     *
     * Key is pointer to UdpRawPacket data.  This is so the c callback can find this packet quickly give only the raw udp data pointer.
     * pair.first is true when packet is filled and ready to process
     * pair.second is the actual packet
     */
    std::map<const uint8_t*, PacketBuffer> _udpPacketBuffer;

    std::filesystem::path _receiveFolder;  // folder to save new files in

    Chunker _chunker;

    uint64_t _ticks;
};




void testPeer();

