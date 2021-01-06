#include "blobs.hpp"
#include "fileUtil.hpp"
#include "fileTree.hpp"
#include "hash.hpp"
#include "log.hpp"
#include "schifra8BitAdapter.hpp"
#include <vector>

std::unique_ptr<iReedSolomon> Blobs::_pRSEncoder;


Blobs::Blobs(){
    tryInitEncoder();
}

uint8_t Blobs::shard(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].shard();
}


bool Blobs::shardFullyReceived(const fs::path& path){
    addIfMissing(path);
    return _blobs[path.string()].shardFullyReceived();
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
    closeAllBlobFiles();
    std::vector<fs::path> shardsPathsOut;
    const std::vector<uint8_t> inData = loadFileAsBytes(path);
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
        fs::path shardPath = path;
        shardPath += "_" + std::to_string(shard);
        LOG_DBG(shardVec[shard-1].size());
        saveBytesToFile(shardVec[shard-1], shardPath);
        shardsPathsOut.push_back(shardPath);
    }
    return shardsPathsOut;
}


void Blobs::decode(const fs::path& path, const size_t shards, const ssize_t padding){
    addIfMissing(path);
    closeAllBlobFiles();
    const size_t blockSize = 255U;
    RSBlocks blocks;
    size_t numElementsCopied = 0U;
    for (int shard = 1; shard<=shards; shard++){
        fs::path shardPath = path;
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
    else if(fileTree.loadFromFile(path.parent_path())){
        // remove padding if we find fileTree.json with the padding info
        const size_t hash = hexToHash(path.stem().string());
        const uint8_t fileTreePadding = fileTree.get()[hash]._padding;
        decodedData.resize(decodedData.size() - fileTreePadding);
    }
    saveBytesToFile(decodedData, path);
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


void Blobs::closeAllBlobFiles(){
    for(auto& [path, blob]: _blobs)
        blob.closeBlobFile();
}


void Blobs::addIfMissing(const fs::path& path){
    if(_blobs.find(path.string()) == _blobs.end())
        _blobs.emplace(path.string(), path.string());
}


void Blobs::tryInitEncoder(){
    // RS encoder is initialized one time when a blob is first created
    // This is because RS encoder is expensive to initialize
    if(nullptr == _pRSEncoder.get())
    {
        _pRSEncoder = std::make_unique<Schifra8BitAdapter>();
        _pRSEncoder->init();
    }
}



void testRSEncode(){
    std::cout << "## RSEncode\n";
    Log::erase();

    const fs::path toEncode = fs::current_path().append("test/scratch/sampleFile.txt");
    fs::path beforeEncoding = fs::current_path().append("test/scratch/sampleFile.txt");
    writeRandomFile(toEncode);
    beforeEncoding += "_beforeEncoding";
    LOG_INFO("Encoding...");
    Blobs blobs;
    blobs.encode(toEncode);

    fs::rename(toEncode, beforeEncoding);
    LOG_INFO("Decoding...");
    blobs.decode(toEncode);
    const auto dataIn = loadFileAsBytes(beforeEncoding);
    auto dataOut = loadFileAsBytes(toEncode);
    dataOut.resize(dataIn.size());  // decoding will have extra padding that we don't care about
    LOG_ASSERT(dataIn == dataOut, "Encoded and decoded data mismatch");

    std::cout << "Test passed\n";
}


void testBlobs(){
    std::cout << "\n### testBlobs\n";
    testRSEncode();
}

