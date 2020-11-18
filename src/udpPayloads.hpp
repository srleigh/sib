#pragma once

#include "chunker.hpp"
#include "hash.hpp"

#include <cstdint>
#include <cstring>
#include <array>


enum class Command: uint8_t{
    None = 0U,
    Ping = 1U,
    Pong = 2U,
    SaveChunk = 3U,
    RequestFile = 4U,
    UploadDir = 5U,
    DownloadDir = 6U,
    RequestChunk = 7U,
    NotifyNewFile = 8U,  // Notify a peer of a new file
    Exit = 9U
};


inline std::string toString(const Command c){
    switch(c){
        case Command::None: return {"None"};
        case Command::Ping: return {"Ping"};
        case Command::Pong: return {"Pong"};
        case Command::SaveChunk: return {"SaveChunk"};
        case Command::RequestFile: return {"RequestFile"};
        case Command::UploadDir: return {"UploadDir"};
        case Command::DownloadDir: return {"DownloadDir"};
        case Command::RequestChunk: return {"RequestChunk"};
        case Command::NotifyNewFile: return {"NotifyNewFile"};
        case Command::Exit: return {"Exit"};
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
    uint32_t _accountNum;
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
    uint8_t _shardNum;
    uint32_t _chunkNum;
    uint64_t _fileHash;
    uint64_t _len;  // length of file in bytes

    std::array<uint8_t, CHUNK_BYTES> _chunk;
};


class UdpPayloadRequestFile: public UdpPayloadGeneral<UdpPayloadRequestFile>{
  public:
    UdpPayloadRequestFile(){ _command = Command::RequestFile; }
    UdpPayloadRequestFile(const UdpRawPacket& raw){ fromPacket(raw); }

    uint64_t _fileHash;
    uint32_t _peerNum;
    uint8_t _shardNum;
};


class UdpPayloadNotifyNewFile: public UdpPayloadGeneral<UdpPayloadNotifyNewFile>{
  public:
    UdpPayloadNotifyNewFile(){ _command = Command::NotifyNewFile; }
    UdpPayloadNotifyNewFile(const UdpRawPacket& raw){ fromPacket(raw); }

    uint64_t _fileHash;
    uint32_t _accountNum;
    uint32_t _peerNum;
    uint32_t _chunks;
    uint8_t _shardNum;
};


class UdpPayloadRequestChunk: public UdpPayloadGeneral<UdpPayloadRequestChunk>{
  public:
    UdpPayloadRequestChunk(){ _command = Command::RequestChunk; }
    UdpPayloadRequestChunk(const UdpRawPacket& raw){ fromPacket(raw); }

    uint64_t _fileHash;
    uint32_t _peerNum;
    uint8_t _shardNum;
    uint32_t _chunkNum;
};


class UdpPayloadUploadDownloadDir: public UdpPayloadGeneral<UdpPayloadRequestFile>{
  public:
    UdpPayloadUploadDownloadDir() = default;
    UdpPayloadUploadDownloadDir(const UdpRawPacket& raw){ fromPacket(raw); }

    uint8_t _dir [CHUNK_BYTES];
};


class UdpPayloadExit: public UdpPayloadGeneral<UdpPayloadExit>{
    public:
    UdpPayloadExit(){ _command = Command::Exit; }
    UdpPayloadExit(const UdpRawPacket& raw){ fromPacket(raw); }
};
