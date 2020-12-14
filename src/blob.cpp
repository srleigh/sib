#include "blob.hpp"
#include "fileUtil.hpp"
#include "log.hpp"
#include "iReedSolomon.hpp"
#include "schifra8BitAdapter.hpp"
#include "util.hpp"
#include "fileTree.hpp"
#include "hash.hpp"
#include "chunker.hpp"
#include "compression.hpp"

#include <string>
#include <vector>
#include <cstdint>
#include <iostream>


Blob::Blob() = default;

Blob::Blob(const fs::path& path){
    _path = path;
}


Blob::Blob(const fs::path& syncFolder, const uint32_t accountNum, const uint64_t hash, const uint8_t shard){
    auto myPath = syncFolder;
    myPath = myPath.append(".sib/blob");
    myPath /= std::to_string(accountNum);
    myPath /= hashToHex(hash) + "_" + std::to_string(shard);
    _path = myPath;
}


void Blob::compress(const fs::path& fromPath){
    closeBlobFile();
    Compression::compress(fromPath, _path);
}


void Blob::decompress(const fs::path& toPath){
    closeBlobFile();
    Compression::decompress(_path, toPath);
}


void Blob::saveChunk(const std::vector<uint8_t>& data, const size_t chunkNum, const uint64_t totalLen){
    const uint64_t byteOffset = chunkNum * CHUNK_BYTES;
    size_t bytesToWrite = data.size();
    if(byteOffset + data.size() > totalLen)
        bytesToWrite = totalLen - byteOffset;  // don't write past end of file on on last chunk

    confirmBlobFileOpen();
    _blobFile.clear();
    _blobFile.seekp(byteOffset);
    _blobFile.write(reinterpret_cast<const char*>(data.data()), bytesToWrite);

    // expand blob file size to full size
    _blobFile.clear();
    _blobFile.seekp(0, _blobFile.end);
    const auto fLen = _blobFile.tellp();
    if(fLen < totalLen){
        _blobFile.seekp(totalLen-1);
        _blobFile.put(0);
    }
    closeBlobFile();
    setChunkFileBit(ChunkStatus::Received, chunkNum, totalLen);
}


std::vector<fs::path> Blob::getShardPaths(){
    const std::string myHashHex = hashToHex(Blob(_path).hash());
    std::vector<fs::path> shardPaths;
    for (int shard = 1; shard <= 8; shard++){
        auto shardPath = _path.parent_path();
        shardPath /= myHashHex + "_" + std::to_string(shard);
        shardPaths.push_back(shardPath);
    }
    return shardPaths;
}


uint8_t Blob::shard() const{
    const std::string filename = _path.filename();
    const std::string shardString = filename.substr(filename.find('_')+1, filename.size());
    return std::stoi(shardString);
}


uint64_t Blob::hash() const{
    const std::string filename = _path.stem();
    const std::string hashHex = filename.substr(0, filename.find('_'));
    return hexToHash(hashHex);
}


void Blob::removeChunkFile(){
    _chunker.removeChunkFile(_path);
}


void Blob::setAllChunks(const ChunkStatus status){
    _chunker.setAllChunks(_path, status);
}


void Blob::setChunkFileBit(const ChunkStatus status, const size_t chunkNum, const uint64_t bytes){
    _chunker.setChunkFileBit(_path, status, chunkNum, bytes);
}


Chunk Blob::loadChunk(const uint32_t chunkNum){
    Chunk chunk;
    const size_t byteOffset = chunkNum * CHUNK_BYTES;    
    confirmBlobFileOpen();
    _blobFile.clear();
    _blobFile.seekg(byteOffset);
    _blobFile.read(reinterpret_cast<char*>(chunk.data()), CHUNK_BYTES);
    closeBlobFile();
    return chunk;
}


ssize_t Blob::getNumChunks(){
    return _chunker.getNumChunks(_path);
}


bool Blob::shardFullyReceived(){
    return _chunker.everyChunkStatus(_path, ChunkStatus::Received);
}


Blob Blob::baseBlob() const{
    fs::path basePath = _path.parent_path();
    basePath /= hashToHex(hash());
    return Blob(basePath);
}


void Blob::confirmBlobFileOpen(){
    if(_blobFile.is_open()){
        return;
    }
    fs::create_directories(_path.parent_path());  // create folders if not exist
    LOG_INFO("Opening blob file: " + _path.string());
    if(!fs::exists(_path)){
        _blobFile.open(_path.string(), std::ios::binary | std::ios::out);
        _blobFile.close();  // not sure why, but to open file as read-write I have to create it first as read only
    }
    _blobFile.open(_path.string(), std::ios::binary | std::ios::in | std::ios::out);
    LOG_ASSERT(_blobFile.is_open(), "Could not open blob file");
}


void Blob::closeBlobFile(){
    if(_blobFile.is_open())
        _blobFile.close();
}



void testBlob(){
    std::cout << "\n### testBlob\n";
}

