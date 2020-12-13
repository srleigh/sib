#include "chunker.hpp"
#include "fileUtil.hpp"
#include "util.hpp"
#include "log.hpp"


using namespace std;
namespace fs = filesystem;


bool Chunker::hasChunkFile(const fs::path& p){
    if(fs::exists(chunkPath(p)))
        return true;
    if(!_chunkFile.is_open())
        return false;
    flushChunkFile();
    _chunkFile.seekg (0, std::ios::end);
    const int length = _chunkFile.tellg();
    flushChunkFile();
    return (length > 0);
}


void Chunker::initChunkFile(const fs::path& p, size_t bytes){
    LOG_INFO("1");
    if (bytes == 0U){
        LOG_ASSERT(fs::exists(p), "Tried to get file size, but file doesn't exist:\n" + p.string());
        bytes = fs::file_size(p);
    }
    const size_t fileChunks = (bytes + CHUNK_BYTES - 1) / CHUNK_BYTES;  // ceil so we always have enough chunks
    const auto chunkData = vector<uint8_t>(fileChunks, static_cast<uint8_t>(ChunkStatus::None));
    confirmChunkFileOpen(chunkPath(p));
    saveBytesToFile(chunkData, _chunkFile);
    flushChunkFile();
    //closeChunkFile();
}

void Chunker::setAllChunks(const fs::path& p, const ChunkStatus status){
    LOG_INFO("2");
    const size_t bytes = fs::file_size(p);
    if(!hasChunkFile(p))
        initChunkFile(p, bytes);
    confirmChunkFileOpen(chunkPath(p));
    std::vector<uint8_t> chunks = loadFileAsBytes(_chunkFile);
    flushChunkFile();
    for (auto& chunk : chunks)
        chunk |= static_cast<uint8_t>(status);
    saveBytesToFile(chunks, _chunkFile);
    flushChunkFile();
    //closeChunkFile();
}

void Chunker::setChunkFileBit(const fs::path& p, const ChunkStatus status, const size_t chunkNum, const uint64_t bytes){
    if(!hasChunkFile(p))
        initChunkFile(p, bytes);
    confirmChunkFileOpen(chunkPath(p));
    std::vector<uint8_t> chunks = loadFileAsBytes(_chunkFile, chunkNum, 1);
    flushChunkFile();
    chunks[0] |= static_cast<uint8_t>(status);
    LOG_INFO("3s");
    saveBytesToFile(chunks, _chunkFile, chunkNum);
    flushChunkFile();
    //closeChunkFile();
}


Chunk Chunker::loadChunk(const std::filesystem::path& p, const uint32_t chunkNum){
    LOG_INFO("4");
    Chunk chunk;
    const size_t byteOffset = chunkNum * CHUNK_BYTES;    
    const auto fileData = loadFileAsBytes(p, byteOffset, CHUNK_BYTES);
    flushChunkFile();
    for (size_t i = 0; i < fileData.size(); i++)
        chunk[i] = fileData[i];
    return chunk;
}


ssize_t Chunker::getNumChunks(const std::filesystem::path& p){
    if(!fs::exists(p))
        return -1;
    return (fs::file_size(p) + CHUNK_BYTES - 1) / CHUNK_BYTES;  // ceil so we always have enough chunks
}


string Chunker::printChunkData(const std::filesystem::path& p){
    if(!hasChunkFile(p))
        return "No Chunk File";
    confirmChunkFileOpen(chunkPath(p));
    const auto chunkData = loadFileAsBytes(_chunkFile);
    //closeChunkFile();
    return pprintContainerBytes(chunkData);
}


std::filesystem::path Chunker::chunkPath(const std::filesystem::path& p){
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    return chunkFilePath;
}


void Chunker::removeChunkFile(const std::filesystem::path& p){
    closeChunkFile();
    if(hasChunkFile(p))
        std::filesystem::remove(chunkPath(p));
}


bool Chunker::everyChunkStatus(const std::filesystem::path& p, const ChunkStatus status){
    flushChunkFile();
    //LOG_INFO(printChunkData(p));
    if(!hasChunkFile(p))
        return false;
    if(!std::filesystem::exists(p))
        return false;
    confirmChunkFileOpen(chunkPath(p));

    flushChunkFile();
    const auto chunkData = loadFileAsBytes(_chunkFile);
    flushChunkFile();
    //closeChunkFile();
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


void Chunker::confirmChunkFileOpen(const fs::path& p){
    if(_chunkFile.is_open()){
        LOG_INFO("Chunk file already open");
        return;
    }
    fs::create_directories(p.parent_path());  // create folders if not exist
    LOG_INFO("Opening chunk file: " + p.string());

    if(!fs::exists(p)){
        _chunkFile.open(p.string(), std::ios::binary | std::ios::out);
        _chunkFile.close();  // not sure why, but to open file as read-write I have to create it first as read only
    }
    _chunkFile.open(p.string(), std::ios::binary | std::ios::in | std::ios::out);
    LOG_ASSERT(_chunkFile.is_open(), "Could not open chunk file");
}


void Chunker::flushChunkFile(){
    if(_chunkFile.is_open())
        _chunkFile.flush();
}


void Chunker::closeChunkFile(){
    if(_chunkFile.is_open())
        _chunkFile.close();
}


