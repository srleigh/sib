#include "blob.hpp"
#include "log.hpp"
#include "iReedSolomon.hpp"
#include "schifra8BitAdapter.hpp"
#include "util.hpp"
#include "fileTree.hpp"
#include "hash.hpp"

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
    LOG_INFO("Compressing " + fromPath.string() + " to " + _path.string());
    std::string command = "7z a " + _path.string() + " " + fromPath.string() + " > nul";
    system(command.c_str());
}


void Blob::decompress(const std::filesystem::path& toPath){
    LOG_INFO("Decompressing " + _path.string() + " to " + toPath.string());
    std::string command = "7z e " + _path.string() + " -o" + toPath.string() + " > nul";
    system(command.c_str());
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


void Blob::decode(const size_t shards, const ssize_t padding){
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
    const std::string myHashHex = hashToHex(fileNameHash(_path));
    std::vector<std::filesystem::path> shardPaths;
    for (int shard = 1; shard <= 8; shard++){
        auto shardPath = _path.parent_path();
        shardPath /= myHashHex + "_" + std::to_string(shard);
        shardPaths.push_back(shardPath);
    }
    return shardPaths;
}






void testRSEncode(){
    std::cout << "## RSEncode\n";
    Log::erase();

    const std::filesystem::path toEncode = std::filesystem::current_path().append("../test/scratch/compressed/451f13287e732e35.7z");
    std::filesystem::path beforeEncoding = std::filesystem::current_path().append("../test/scratch/compressed/451f13287e732e35.7z");
    beforeEncoding += "_beforeEncoding";
    LOG_INFO("Encoding...");
    Blob b(toEncode);
    b.encode();

    std::filesystem::rename(toEncode, beforeEncoding);
    LOG_INFO("Decoding...");
    b.decode();
    const auto dataIn = loadFileAsBytes(beforeEncoding);
    const auto dataOut = loadFileAsBytes(toEncode);
    LOG_ASSERT(dataIn == dataOut, "Encoded and decoded data mismatch");

    std::cout << "Test passed\n";
}


void testBlob(){
    std::cout << "\n### testBlob\n";
    testRSEncode();
}

