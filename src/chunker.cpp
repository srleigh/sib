#include "chunker.hpp"
#include "util.hpp"
#include "log.hpp"


using namespace std;
namespace fs = filesystem;


bool Chunker::hasChunkFile(const fs::path& p){
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    return fs::exists(chunkFilePath);
}


void Chunker::initChunkFile(const fs::path& p, size_t bytes){
    if (bytes == 0U)
        bytes = fs::file_size(p);
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    const size_t fileChunks = (bytes + CHUNK_BYTES - 1) / CHUNK_BYTES;  // ceil so we always have enough chunks
    const auto chunkData = vector<uint8_t>(fileChunks, 0U);
    saveBytesToFile(chunkData, chunkFilePath);
}


void Chunker::setChunkFileBit(const fs::path& p, const uint8_t val, const size_t chunkNum, uint64_t bytes){
    if(!hasChunkFile(p))
        initChunkFile(p, bytes);
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    std::vector<uint8_t> chunkBit(1, val);
    saveBytesToFile(chunkBit, chunkFilePath, chunkNum);
}


std::pair<ssize_t, Chunk> Chunker::getChunkToSend(const std::filesystem::path& p){
    Chunk chunk;
    if(!hasChunkFile(p))
        initChunkFile(p);
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    const auto chunkData = loadFileAsBytes(chunkFilePath);
    size_t chunkToSend = 0;
    while(chunkToSend < chunkData.size() && chunkData[chunkToSend] == 1U)
       chunkToSend++;
    if(chunkToSend == chunkData.size())
        return {-1, chunk}; // no more chunks to send
    const size_t byteOffset = chunkToSend * CHUNK_BYTES;    
    const auto fileData = loadFileAsBytes(p);
    for (size_t i = 0; i < CHUNK_BYTES && (i+byteOffset < fileData.size()); i++)
        chunk[i] = fileData[i+byteOffset];
    return {chunkToSend, chunk};
}

string Chunker::printChunkData(const std::filesystem::path& p){
    if(!hasChunkFile(p))
        return "No Chunk File";
    fs::path chunkFilePath = p;
    chunkFilePath += "_chunks";
    const auto chunkData = loadFileAsBytes(chunkFilePath);
    return pprintContainerBytes(chunkData);
}
