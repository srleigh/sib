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
    RequestChunk = 4U,
    UploadDir = 5U,
    DownloadDir = 6U,
    Verify = 7U,
    Clean = 8U,
    Exit = 9U
};


inline std::string toString(const Command c){
    switch(c){
        case Command::None: return {"none"};
        case Command::Ping: return {"ping"};
        case Command::Pong: return {"pong"};
        case Command::SaveChunk: return {"save"};
        case Command::RequestChunk: return {"request"};
        case Command::UploadDir: return {"upload"};
        case Command::DownloadDir: return {"download"};
        case Command::Verify: return {"verify"};
        case Command::Clean: return {"clean"};
        case Command::Exit: return {"exit"};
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
    uint32_t _peerNum;
    uint32_t _chunkNum;
    uint64_t _fileHash;
    uint64_t _len;  // length of file in bytes

    std::array<uint8_t, CHUNK_BYTES> _chunk;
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


class UdpPayloadUploadDownloadDir: public UdpPayloadGeneral<UdpPayloadUploadDownloadDir>{
  public:
    UdpPayloadUploadDownloadDir() = default;
    UdpPayloadUploadDownloadDir(const UdpRawPacket& raw){ fromPacket(raw); }

    uint8_t _dir [CHUNK_BYTES];
};


class UdpPayloadVerify: public UdpPayloadGeneral<UdpPayloadVerify>{
  public:
    UdpPayloadVerify(){ _command = Command::Verify; }
    UdpPayloadVerify(const UdpRawPacket& raw){ fromPacket(raw); }

    enum class VerifyStatus: uint8_t{
        Request = 0U,
        SendRequests = 1U,
        Passed = 2U,
        Failed = 3U
    };

    uint64_t _fileTreeHash;
    uint32_t _peerNum;
    VerifyStatus _verifyStatus; 
};



class UdpPayloadClean: public UdpPayloadGeneral<UdpPayloadClean>{
    public:
    UdpPayloadClean(){ _command = Command::Clean; }
    UdpPayloadClean(const UdpRawPacket& raw){ fromPacket(raw); }
};


class UdpPayloadExit: public UdpPayloadGeneral<UdpPayloadExit>{
    public:
    UdpPayloadExit(){ _command = Command::Exit; }
    UdpPayloadExit(const UdpRawPacket& raw){ fromPacket(raw); }
};



