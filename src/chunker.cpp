#include "chunker.hpp"
#include "fileUtil.hpp"
#include "util.hpp"
#include "log.hpp"


using namespace std;
namespace fs = filesystem;


bool Chunker::hasChunkFile(const fs::path& p){
    return fs::exists(chunkPath(p));
}


void Chunker::initChunkFile(const fs::path& p, size_t bytes){
    if (bytes == 0U){
        LOG_ASSERT(fs::exists(p), "Tried to get file size, but file doesn't exist:\n" + p.string());
        bytes = fs::file_size(p);
    }
    const size_t fileChunks = (bytes + CHUNK_BYTES - 1) / CHUNK_BYTES;  // ceil so we always have enough chunks
    const auto chunkData = vector<uint8_t>(fileChunks, static_cast<uint8_t>(ChunkStatus::None));
    saveBytesToFile(chunkData, chunkPath(p));
}

void Chunker::setAllChunks(const fs::path& p, const ChunkStatus status){
    const size_t bytes = loadFileAsBytes(p).size();
    if(!hasChunkFile(p))
        initChunkFile(p, bytes);
    std::vector<uint8_t> chunks = loadFileAsBytes(chunkPath(p));
    for (auto& chunk : chunks)
        chunk |= static_cast<uint8_t>(status);
    saveBytesToFile(chunks, chunkPath(p));
}

void Chunker::setChunkFileBit(const fs::path& p, const ChunkStatus status, const size_t chunkNum, const uint64_t bytes){
    if(!hasChunkFile(p))
        initChunkFile(p, bytes);
    std::vector<uint8_t> chunks = loadFileAsBytes(chunkPath(p));
    chunks[chunkNum] |= static_cast<uint8_t>(status);
    saveBytesToFile(chunks, chunkPath(p));
}


Chunk Chunker::getChunk(const std::filesystem::path& p, const uint32_t chunkNum){
    Chunk chunk;
    const size_t byteOffset = chunkNum * CHUNK_BYTES;    
    const auto fileData = loadFileAsBytes(p, byteOffset, CHUNK_BYTES);
    for (size_t i = 0; i < fileData.size(); i++)
        chunk[i] = fileData[i];
//    for (size_t i = 0; i < CHUNK_BYTES && (i+byteOffset < fileData.size()); i++)
//        chunk[i] = fileData[i+byteOffset];
    return chunk;
}


size_t Chunker::getNumChunks(const std::filesystem::path& p){
    std::vector<uint8_t> fileBytes = loadFileAsBytes(p);
    const size_t fileChunks = (fileBytes.size() + CHUNK_BYTES - 1) / CHUNK_BYTES;  // ceil so we always have enough chunks
    return fileChunks;
}


string Chunker::printChunkData(const std::filesystem::path& p){
    if(!hasChunkFile(p))
        return "No Chunk File";
    const auto chunkData = loadFileAsBytes(chunkPath(p));
    return pprintContainerBytes(chunkData);
}


std::filesystem::path Chunker::chunkPath(const std::filesystem::path& p){
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    return chunkFilePath;
}


void Chunker::removeChunkFile(const std::filesystem::path& p){
    if(hasChunkFile(p))
        std::filesystem::remove(chunkPath(p));
}

bool Chunker::everyChunkStatus(const std::filesystem::path& p, const ChunkStatus status){
    //LOG_INFO(printChunkData(p));
    if(!hasChunkFile(p))
        return false;
    if(!std::filesystem::exists(p))
        return false;
    const auto chunkData = loadFileAsBytes(chunkPath(p));
    for (const auto chunkStatus: chunkData){
        if (!(chunkStatus & static_cast<uint8_t>(status)))
            return false;
    }
    return true;
}

bool Chunker::allShardsFullyStatus(const std::filesystem::path& p, const ChunkStatus status){
    auto oneShardPath = p;
    oneShardPath += "_0";
    if (std::filesystem::exists(oneShardPath)){
        return everyChunkStatus(oneShardPath, status);
    }

    for (int shard = 1; shard <= 8; shard++){
        std::filesystem::path shardPath = p; 
        shardPath += "_" + std::to_string(shard);
        if(!everyChunkStatus(shardPath, status))
            return false;
    }

    return true;
}


