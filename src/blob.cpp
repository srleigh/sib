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


std::unique_ptr<iReedSolomon> Blob::_pRSEncoder;


Blob::Blob(){
    tryInitEncoder();
}


Blob::Blob(const fs::path& path){
    tryInitEncoder();
    _path = path;
}


Blob::Blob(const fs::path& syncFolder, const uint32_t accountNum, const uint64_t hash, const uint8_t shard){
    tryInitEncoder();
    auto myPath = syncFolder;
    myPath = myPath.append(".sib/blob");
    myPath /= std::to_string(accountNum);
    myPath /= hashToHex(hash) + "_" + std::to_string(shard);
    _path = myPath;
}


void Blob::compress(const fs::path& fromPath){
    Compression::compress(fromPath, _path);
}


void Blob::decompress(const fs::path& toPath){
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


std::vector<fs::path> Blob::encode(const size_t shards){
    std::vector<fs::path> shardsPathsOut;
    const std::vector<uint8_t> inData = loadFileAsBytes(_path);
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
        fs::path shardPath = _path;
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
        fs::path shardPath = _path;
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
    return _chunker.loadChunk(_path, chunkNum);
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


void Blob::tryInitEncoder(){
    // RS encoder is initialized one time when a blob is first created
    // This is because RS encoder is expensive to initialize
    if(nullptr == _pRSEncoder.get())
    {
        _pRSEncoder = std::make_unique<Schifra8BitAdapter>();
        _pRSEncoder->init();
    }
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


//void Blob::flushChunkFile(){
//    if(_blobFile.is_open()){
//        _blobFile.clear();
//        _blobFile.flush();
//    }
//}


void Blob::closeBlobFile(){
    if(_blobFile.is_open())
        _blobFile.close();
}



void testRSEncode(){
    std::cout << "## RSEncode\n";
    Log::erase();

    const fs::path toEncode = fs::current_path().append("test/scratch/sampleFile.txt");
    fs::path beforeEncoding = fs::current_path().append("test/scratch/sampleFile.txt");
    writeRandomFile(toEncode);
    beforeEncoding += "_beforeEncoding";
    LOG_INFO("Encoding...");
    Blob b(toEncode);
    b.encode();

    fs::rename(toEncode, beforeEncoding);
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

