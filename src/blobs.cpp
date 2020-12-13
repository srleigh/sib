#include "blobs.hpp"
#include <vector>


uint8_t Blobs::shard(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].shard();
}


bool Blobs::shardFullyReceived(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].shardFullyReceived();
}


bool Blobs::allShardsFullyReceived(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].allShardsFullyReceived();
}


void Blobs::compress(const fs::path& path, const fs::path& fromPath){
    addIfMissing(path);
    return _blobs[path.string()].compress(fromPath);
}


void Blobs::decompress(const fs::path& path, const fs::path& toPath){
    addIfMissing(path);
    return _blobs[path.string()].decompress(toPath);
}

std::vector<fs::path> Blobs::encode(const fs::path& path, const size_t shards){
    addIfMissing(path);
    return _blobs[path.string()].encode(shards);
}


void Blobs::decode(const fs::path& path, const size_t shards, const ssize_t padding){
    addIfMissing(path);
    return _blobs[path.string()].decode(shards, padding);
}


void Blobs::setAllChunks(const fs::path& path, const ChunkStatus status){
    addIfMissing(path);
    return _blobs[path.string()].setAllChunks(status);
}


void Blobs::saveChunk(const fs::path& path, const std::vector<uint8_t>& data,
        const size_t chunkNum, const uint64_t totalLen){
    addIfMissing(path);
    return _blobs[path.string()].saveChunk(data, chunkNum, totalLen);
}


std::array<uint8_t, CHUNK_BYTES> Blobs::loadChunk(const fs::path& path, const int chunkNum){
    addIfMissing(path);
    return _blobs[path.string()].loadChunk(chunkNum);
}


std::vector<fs::path> Blobs::getShardPaths(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].getShardPaths();
}


uint64_t Blobs::hash(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].hash();
}


ssize_t Blobs::getNumChunks(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].getNumChunks();
}

void Blobs::addIfMissing(const fs::path& path){
    if(_blobs.find(path.string()) == _blobs.end())
        _blobs.emplace(path.string(), path.string());
}

