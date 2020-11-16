#include "peerId.hpp"
#include "log.hpp"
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
        LOG_ERROR("Tried to read peer IDs from json, but file doesn't exist: " + jsonPath.string());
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

    std::ofstream jsonFile;
    jsonFile.open(jsonPath.string());
    jsonFile << j;
    jsonFile.close();
    LOG_INFO("Finished writing peer IDs to json file");
}


bool PeerId::operator <(const PeerId& other) const{
    const std::string myString(_ip + std::to_string(_port));
    const std::string otherString(other._ip + std::to_string(other._port));
    return std::strcmp(myString.c_str(), otherString.c_str());
}

bool PeerId::hasShard(const size_t shard) const{
    return _shards[shard-1];
}
