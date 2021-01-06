#pragma once

#include <string>
#include <bitset>
#include <vector>
#include <filesystem>

namespace fs = std::filesystem;

constexpr size_t MAX_SHARDS = 8U;

class PeerId{
  public:
    PeerId();

    PeerId(const std::string& ip, const uint32_t port);

    PeerId(const std::string& ip, const uint32_t port, const uint8_t shardNum);

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards);

    PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards, const uint32_t peerNum);

    // todo: move to PeerIds class
    std::vector<PeerId> static readFromJson(const std::filesystem::path& jsonPath);

    // todo: move to PeerIds class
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


class PeerIds{
  public:
    PeerIds() = default;

    PeerIds(const std::vector<PeerId> peerIds): _peerIds{peerIds}{ }

    PeerId getPeerByIp(const std::string& ip);

    PeerId getPeerByPathOrShardNum(const std::filesystem::path& path, uint8_t shardNum);

    PeerId getPeerByShardNum(uint8_t shardNum);

    PeerId getPeerByPeerNum(uint32_t peerNum);

    auto begin() const -> auto { return _peerIds.begin(); }

    auto end() const -> auto { return _peerIds.end(); }

  private:
    std::vector<PeerId> _peerIds;
};
