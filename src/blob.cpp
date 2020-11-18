#include "blob.hpp"
#include "fileUtil.hpp"
#include "log.hpp"
#include "iReedSolomon.hpp"
#include "schifra8BitAdapter.hpp"
#include "util.hpp"
#include "fileTree.hpp"
#include "hash.hpp"
#include "chunker.hpp"

#include <string>
#include <vector>
#include <cstdint>
#include <iostream>


std::unique_ptr<iReedSolomon> Blob::_pRSEncoder;



Blob::Blob(){
    // RS encoder is initialized one time when a blob is first created
    // This is because RS encoder is expensive to initialize
    if(nullptr == _pRSEncoder.get())
    {
        _pRSEncoder = std::make_unique<Schifra8BitAdapter>();
        _pRSEncoder->init();
    }
}


Blob::Blob(const std::filesystem::path& path){
    // RS encoder is initialized one time when a blob is first created
    // This is because RS encoder is expensive to initialize
    if(nullptr == _pRSEncoder.get())
    {
        _pRSEncoder = std::make_unique<Schifra8BitAdapter>();
        _pRSEncoder->init();
    }
    _path = path;
}


void Blob::compress(const std::filesystem::path& fromPath){
    auto temp = _path.parent_path();
    temp /= "temp";
    std::filesystem::create_directories(temp.parent_path());
    if(std::filesystem::exists(temp))
        std::filesystem::remove(temp);
    std::filesystem::copy(fromPath, temp);
    LOG_INFO("Compressing " + temp.string() + " to " + _path.string());
    std::string command = "7z a " + _path.string() + " " + fromPath.string() + " > nul";
    std::filesystem::remove(temp);
    system(command.c_str());
}


void Blob::decompress(const std::filesystem::path& toPath){
    LOG_INFO("Decompressing " + _path.string() + " to " + toPath.string());
    auto temp = _path.parent_path();
    temp /= "temp";
    if(std::filesystem::exists(temp))
        std::filesystem::remove(temp);
    std::string command = "7z e " + _path.string() + " -so > " + temp.string();
    system(command.c_str());
    std::filesystem::create_directories(toPath.parent_path());
    if(std::filesystem::exists(toPath))
        std::filesystem::remove(toPath);
    std::filesystem::copy(temp, toPath);
    std::filesystem::remove(temp);
}


std::vector<std::filesystem::path> Blob::encode(const size_t shards){
    std::vector<std::filesystem::path> shardsPathsOut;
    std::vector<uint8_t> inData = loadFileAsBytes(_path);
    iReedSolomon::Error e{iReedSolomon::Error::None};
    const auto blocks = _pRSEncoder->encode(inData, e);
    size_t numElementsCopied = 0;
    std::vector<std::vector<uint8_t>> shardVec(shards);
    const size_t blockSize = blocks[0].size();
    LOG_DBG(blockSize);
    for (int shard = 1; shard<=shards; shard++){
        LOG_DBG(shard);
        size_t numElementsToCopy;
        if(shard == (shards)) {
            // last shard has to take any remainder
            numElementsToCopy = blockSize - numElementsCopied;
        }
        else {
            numElementsToCopy = blockSize / shards;
        }
        LOG_DBG(numElementsCopied);
        LOG_DBG(numElementsToCopy);
        for (const auto& b : blocks){
            for (size_t bIdx = numElementsCopied;
                    bIdx < numElementsCopied + numElementsToCopy;
                    bIdx++){
                shardVec[shard-1].push_back(b[bIdx]);
            }
        }
        numElementsCopied += numElementsToCopy;
        std::filesystem::path shardPath = _path;
        shardPath += "_" + std::to_string(shard);
        LOG_DBG(shardVec[shard-1].size());
        saveBytesToFile(shardVec[shard-1], shardPath);
        shardsPathsOut.push_back(shardPath);
    }
    return shardsPathsOut;
}


void Blob::decode(const size_t shards, const ssize_t padding) const{
    const size_t blockSize = 255U;
    RSBlocks blocks;
    size_t numElementsCopied = 0U;
    for (int shard = 1; shard<=shards; shard++){
        std::filesystem::path shardPath = _path;
        shardPath += "_" + std::to_string(shard);
        const std::vector<uint8_t> shardData = loadFileAsBytes(shardPath);
        LOG_DBG(shardData.size());
        size_t numElementsToCopy;
        if(shard == (shards)) {
            // last shard has to take any remainder
            numElementsToCopy = blockSize - numElementsCopied;
        }
        else {
            numElementsToCopy = blockSize / shards;
        }
        LOG_DBG(numElementsToCopy);
        size_t bIdx = 0;
        for (size_t idx = 0U; idx < shardData.size(); idx++){
            if (idx%numElementsToCopy == 0)
                bIdx++;
            if(blocks.size() < bIdx)
                blocks.push_back({});
            blocks[bIdx-1].push_back(shardData[idx]);
        }
        LOG_DBG(shardData.size());
        LOG_DBG(blocks[0].size());
        LOG_DBG(blocks[1].size());
        numElementsCopied += numElementsToCopy;
        LOG_DBG(blocks.size());
    }

    iReedSolomon::Error e{iReedSolomon::Error::None};
    std::vector<uint8_t> decodedData = _pRSEncoder->decode(blocks, e);
    LOG_ASSERT(e == iReedSolomon::Error::None, "Decoding failed");

    FileTree fileTree;
    if(padding >= 0){
        decodedData.resize(decodedData.size() - padding);
    }
    else if(fileTree.loadFromFile(_path.parent_path())){
        // remove padding if we find fileTree.json with the padding info
        const size_t hash = hexToHash(_path.stem().string());
        const uint8_t fileTreePadding = fileTree.get()[hash]._padding;
        decodedData.resize(decodedData.size() - fileTreePadding);
    }
    saveBytesToFile(decodedData, _path);
}


std::vector<std::filesystem::path> Blob::getShardPaths(){
    const std::string myHashHex = hashToHex(Blob(_path).hash());
    std::vector<std::filesystem::path> shardPaths;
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
    Chunker::removeChunkFile(_path);
}


void Blob::setChunkFileBit(const ChunkStatus status, const size_t chunkNum, const uint64_t bytes){
    Chunker::setChunkFileBit(_path, status, chunkNum, bytes);
}


std::pair<ssize_t, Chunk> Blob::getChunkToSend(){
    return Chunker::getChunkToSend(_path);
}

Chunk Blob::getChunk(const uint32_t chunkNum){
    return Chunker::getChunk(_path, chunkNum);
}

size_t Blob::getNumChunks() const{
    return Chunker::getNumChunks(_path);
}

bool Blob::allShardsFullyReceived(){
    return Chunker::allShardsFullyStatus(baseBlob().path(), ChunkStatus::Received);
}

bool Blob::allShardsFullySent(){
    return Chunker::allShardsFullyStatus(baseBlob().path(), ChunkStatus::Sent);
}

Blob Blob::baseBlob() const{
    std::filesystem::path basePath = _path.parent_path();
    basePath /= hashToHex(hash());
    return Blob(basePath);
}



void testRSEncode(){
    std::cout << "## RSEncode\n";
    Log::erase();

    const std::filesystem::path toEncode = std::filesystem::current_path().append("test/scratch/sampleFile.txt");
    std::filesystem::path beforeEncoding = std::filesystem::current_path().append("test/scratch/sampleFile.txt");
    writeRandomFile(toEncode);
    beforeEncoding += "_beforeEncoding";
    LOG_INFO("Encoding...");
    Blob b(toEncode);
    b.encode();

    std::filesystem::rename(toEncode, beforeEncoding);
    LOG_INFO("Decoding...");
    b.decode();
    const auto dataIn = loadFileAsBytes(beforeEncoding);
    auto dataOut = loadFileAsBytes(toEncode);
    dataOut.resize(dataIn.size());  // decoding will have extra padding that we don't care about
    LOG_ASSERT(dataIn == dataOut, "Encoded and decoded data mismatch");

    std::cout << "Test passed\n";
}


void testBlob(){
    std::cout << "\n### testBlob\n";
    testRSEncode();
}

