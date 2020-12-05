#include "peerId.hpp"
#include "log.hpp"
#include "fileUtil.hpp"
#include "json/single_include/nlohmann/json.hpp"
#include <cstring>
#include <fstream>

PeerId::PeerId() { _shards.reset(); }

PeerId::PeerId(const std::string& ip, const uint32_t port): _ip(ip), _port(port){
    _shards.reset();
}

PeerId::PeerId(const std::string& ip, const uint32_t port, const uint8_t shardNum): _ip(ip), _port(port){
    _shards.reset();
    _shards.set(shardNum-1);
}

PeerId::PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards):
    _ip(ip), _port(port), _shards(shards) { }

PeerId::PeerId(const std::string& ip, const uint32_t port, std::bitset<MAX_SHARDS> shards, const uint32_t peerNum):
    _ip(ip), _port(port), _shards(shards), _peerNum(peerNum) { }


std::vector<PeerId> PeerId::readFromJson(const std::filesystem::path& jsonPath){
    using nlohmann::json;
    auto out = std::vector<PeerId>{};
    if(!std::filesystem::exists(jsonPath)){
        LOG_ASSERT(false, "Tried to read peer IDs from json, but file doesn't exist: " + jsonPath.string());
        return out;
    }
    std::ifstream f(jsonPath.string().c_str());
    json j;
    f >> j;
    LOG_INFO("Read peer ID file");

    for (const auto& peerIdRecord: j){
        const std::string ip = peerIdRecord["ip"];
        const uint32_t port = peerIdRecord["port"];
        const std::bitset<MAX_SHARDS> shards {std::string(peerIdRecord["shards"])};
        const uint32_t peerNum = peerIdRecord["peerNum"];
        out.emplace_back(ip, port, shards, peerNum);
    }
    LOG_INFO("Load peer IDs from file finished");
    return out;
}


void PeerId::writeToJson(const std::vector<PeerId>& peerIds, const std::filesystem::path& jsonPath){
    using nlohmann::json;
    json j;
    for (const auto& peerId: peerIds){
        j.push_back({{"ip", peerId._ip},
                {"port", peerId._port},
                {"shards", peerId._shards.to_string()},
                {"peerNum", peerId._peerNum}});
    }
    createDirsRecursive(jsonPath.parent_path());

    std::ofstream jsonFile;
    jsonFile.open(jsonPath.string());
    jsonFile << j;
    jsonFile.close();
    LOG_INFO("Writing peers IDs to file: " + jsonPath.string());
    std::string jsonContents;
    for(const auto& jsonData : j){
        jsonContents += jsonData.dump() + "\n";
    }
    LOG_INFO("Json contents:\n" + jsonContents);
    LOG_INFO("Finished writing peer IDs to json file");
}


std::vector<PeerId> PeerId::createDefaultPeerIds(const int numPeers){
    static int pNumGlobal = 9500;  // used to prevent re-usage of ports
    std::vector<PeerId> peerIds;
    if(numPeers == 2){
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("11110000"), 0);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00001111"), 1);
    }
    else if(numPeers == 3){
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000000"), 0);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("11111111"), 1);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000000"), 2);
    }
    else if(numPeers == 4){
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("11000000"), 0);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00110000"), 1);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00001110"), 2);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000001"), 3);
    }
    else if(numPeers == 8){
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000001"), 0);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000010"), 1);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("10000000"), 2);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("01000000"), 3);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00100000"), 4);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00010000"), 5);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00001100"), 6);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000000"), 7);
        peerIds.emplace_back("127.0.0.1", pNumGlobal++, std::bitset<MAX_SHARDS>("00000000"), 8);
    }
    else{
        LOG_ASSERT(false, "Test swarm with this number of peers not defined");
    }
    return peerIds;
}


bool PeerId::operator <(const PeerId& other) const{
    const std::string myString(_ip + std::to_string(_port));
    const std::string otherString(other._ip + std::to_string(other._port));
    return std::strcmp(myString.c_str(), otherString.c_str());
}

bool PeerId::hasShard(const size_t shard) const{
    return _shards[shard-1];
}


PeerId PeerIds::getPeerByIp(const std::string& ip){
    for (const auto& p : _peerIds){
        if (p._ip == ip)
            return p;
    }
    LOG_INFO(ip);
    LOG_ASSERT(false, "Could not find peer with given ip");
    return PeerId();
}


PeerId PeerIds::getPeerByPathOrShardNum(const fs::path& path, const uint8_t shardNum){
    const uint32_t accountNum = fileNamePeer(path);
    for (const auto& p : _peerIds){
        if(p._accountNum == accountNum)
            return p;
    }
    for (const auto& p : _peerIds){
        if (p.hasShard(shardNum))
            return p;
    }
    LOG_DBG(accountNum);
    LOG_DBG(shardNum);
    LOG_ASSERT(false, "Could not find peer with given finger print or shardNum");
    return PeerId();
}


PeerId PeerIds::getPeerByShardNum(const uint8_t shardNum){
    if (shardNum == 0U)
        return (*_peerIds.begin());
    for (const auto& p : _peerIds){
        if (p.hasShard(shardNum))
            return p;
    }
    LOG_DBG(shardNum);
    LOG_ASSERT(false, "Could not find peer with given shardNum");
    return PeerId();
}


PeerId PeerIds::getPeerByPeerNum(const uint32_t peerNum){
    for (const auto& p : _peerIds){
        if (p._peerNum == peerNum)
            return p;
    }
    LOG_DBG(peerNum);
    LOG_ASSERT(false, "Could not find peer with given peerNum");
    return PeerId();
}
