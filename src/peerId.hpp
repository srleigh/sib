#pragma once

#include <string>
#include <bitset>
#include <vector>
#include <filesystem>


constexpr size_t MAX_SHARDS = 8U;

class PeerId{
  public:
    PeerId();

    PeerId(const std::string& ip, const uint32_t port);

    PeerId(const std::string& ip, const uint32_t port, const uint8_t shardNum);

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards);

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards, const uint32_t peerNum);

    std::vector<PeerId> static readFromJson(const std::filesystem::path& jsonPath);

    void static writeToJson(const std::vector<PeerId>& peerIds, const std::filesystem::path& jsonPath);

    std::vector<PeerId> static createDefaultPeerIds(int numPeers);

    // Used to include in set
    bool operator <(const PeerId& other) const;

    bool hasShard(const size_t shard) const;

    std::string _ip;
    uint32_t _port;
    std::bitset<MAX_SHARDS> _shards;
    uint32_t _accountNum = 1U;  // unique identifier for every account
    uint32_t _peerNum;  // unique identifier for every peer
};
