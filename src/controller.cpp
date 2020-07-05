#include "controller.hpp"
#include "hash.hpp"
#include "schifra8BitAdapter.hpp"
#include "fileTree.hpp"
#include "iReedSolomon.hpp"
#include "log.hpp"
#include "util.hpp"
#include "peer.hpp"


#include <sys/stat.h>
#include <fstream>
#include <iterator>
#include <cstdlib>
#include <iostream>
#include <vector>
#include <filesystem>
#include <string>
#include <sstream>
#include <stack>
#include <map>


using namespace std;
namespace fs = filesystem;


Controller::Controller(){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
}


Controller::Controller(const std::filesystem::path& receiveFolder, const PeerId& myPeerId): _peer(receiveFolder, myPeerId){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
}


void Controller::compressFile(const fs::path& fPath, const fs::path outPath){
    LOG_INFO("Compressing " + fPath.string() + " to " + outPath.string());
    string command = "7z a " + outPath.string() + " " + fPath.string() + " > nul";
    system(command.c_str());
}


void Controller::decompressFile(const fs::path& fPath, const fs::path outPath){
    LOG_INFO("Decompressing " + fPath.string() + " to " + outPath.string());
    string command = "7z e " + fPath.string() + " -o" + outPath.string() + " > nul";
    system(command.c_str());
}


void Controller::saveDir(const fs::path& inPath, const fs::path outPath){
    LOG_INFO("Saving directory: " + inPath.string() + " to: " + outPath.string());
    FileTree fileTree{inPath};
    for (const auto& [hash, fileInfo]: fileTree.get()){
        const auto& path = fileInfo._path;
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hash); 
        compressFile(path, hashedPath);
        hashedPath += ".7z";
        fileTree.setPadding(hash, filePadding(hashedPath));
    }
    fileTree.writeToFile(inPath, outPath);
}


void Controller::loadDir(const fs::path& inPath, const fs::path outPath){
    LOG_INFO("Loading directory: " + inPath.string() + " to: " + outPath.string());
    FileTree fileTree;
    fileTree.loadFromFile(inPath);
    LOG_INFO(fileTree.toString());
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        const auto& path = fileInfo._path;
        auto compressPath = inPath;
        compressPath /= hashToHex(hashInt) + ".7z";
        auto decompressPath = outPath;
        decompressPath /= path.parent_path();
        decompressFile(compressPath, decompressPath);
    }
    LOG_INFO("Loading complete");
}


bool Controller::dirEqual(const fs::path& inPath, const fs::path outPath){
    LOG_INFO("In:");
    FileTree fileTreeIn{inPath};
    LOG_INFO(fileTreeIn.toString());
    LOG_INFO("Out:");
    FileTree fileTreeOut{outPath};
    LOG_INFO(fileTreeOut.toString());
    return fileTreeIn.compare(fileTreeOut, inPath, outPath);
}


void Controller::rSEncode(const fs::path& inPath, const size_t shards){
    vector<uint8_t> inData = loadFileAsBytes(inPath);
    iReedSolomon::Error e{iReedSolomon::Error::None};
    const auto blocks = _pRSEncoder->encode(inData, e);
    size_t numElementsCopied = 0;
    vector<vector<uint8_t>> shardVec(shards);
    const size_t blockSize = blocks[0].size();
    LOG_DBG(blockSize);
    for (int shard = 0; shard<shards; shard++){
        LOG_DBG(shard);
        size_t numElementsToCopy;
        if(shard == (shards-1)) {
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
                shardVec[shard].push_back(b[bIdx]);
            }
        }
        numElementsCopied += numElementsToCopy;
        fs::path shardPath = inPath;
        shardPath += "_" + std::to_string(shard);
        LOG_DBG(shardVec[shard].size());
        saveBytesToFile(shardVec[shard], shardPath);
    }
}


void Controller::rSDecode(const fs::path& inPath, const size_t shards){
    const size_t blockSize = 255U;
    RSBlocks blocks;
    size_t numElementsCopied = 0U;
    for (int shard = 0; shard<shards; shard++){
        fs::path shardPath = inPath;
        shardPath += "_" + std::to_string(shard);
        const vector<uint8_t> shardData = loadFileAsBytes(shardPath);
        LOG_DBG(shardData.size());
        size_t numElementsToCopy;
        if(shard == (shards-1)) {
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
    vector<uint8_t> decodedData = _pRSEncoder->decode(blocks, e);
    LOG_ASSERT(e == iReedSolomon::Error::None, "Decoding failed");

    FileTree fileTree;
    fileTree.loadFromFile(inPath.parent_path());
    size_t hash = hexToHash(inPath.stem().string());
    uint8_t padding = fileTree.get()[hash]._padding;
    decodedData.resize(decodedData.size() - padding);
    saveBytesToFile(decodedData, inPath);
}


void Controller::sendShard(const std::filesystem::path& p){
    _peer.sendFile(p);
}


void Controller::receiveShard(const std::filesystem::path& inPath){

}


void Controller::cycle(unsigned int cycles){
    _peer.cycle(cycles);
}






void testSendShard(){
    cout << "## SendShard\n";
    Log::erase();


    const auto receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    PeerId p1Id("127.0.0.1", 9003U, 1U);
    p1Id._accountNum = 2U;
    Controller ctrl1(receiveFolderP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    Controller ctrl2(receiveFolderP2, p2Id);

    ctrl1.addPeerId(p2Id);
    ctrl2.addPeerId(p1Id);

    fs::path fileToSend = receiveFolderP1;
    fileToSend /= "2/7_1";
    ctrl1.cleanChunks();
    ctrl2.cleanChunks();

    ctrl1.sendShard(fileToSend);

    for (int i=0; i<100; i++){
        ctrl1.cycle(1);
        ctrl2.cycle(1);
    }

    fs::path receivedFile = receiveFolderP2;
    receivedFile /= "2";
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    // cleanup temp files
    fs::remove(receivedFile);
    ctrl1.cleanChunks();
    ctrl2.cleanChunks();

    cout << "Test passed\n";
}



void testSaveAndLoadDir(){
    cout << "## SaveAndLoadDir\n";
    Log::erase();

    // - record files in "test" folder to a json "table of contents"
    // - compress files and save to folder "compressed"
    // - unzip "table of contents"
    // - unzip all files from "compressed" folder to "decompressed" folder
    // - original "test" folder and "decompressed" folder should be identical
    const fs::path fromDir = fs::current_path().append("../test/testDir");
    const fs::path intermediateDir = fs::current_path().append("../test/scratch/compressed");
    const fs::path toDir = fs::current_path().append("../test/scratch/decompressed");
    fs::remove_all(intermediateDir);
    fs::remove_all(toDir);

    Controller ctrl; 
    ctrl.saveDir(fromDir, intermediateDir);
    ctrl.loadDir(intermediateDir, toDir);
    LOG_ASSERT(ctrl.dirEqual(fromDir, toDir), "Folders not equivalent");

    cout << "Test passed\n";
}


void testRSEncode(){
    cout << "## RSEncode\n";
    Log::erase();

    const fs::path toEncode = fs::current_path().append("../test/scratch/compressed/451f13287e732e35.7z");
    fs::path beforeEncoding = fs::current_path().append("../test/scratch/compressed/451f13287e732e35.7z");
    beforeEncoding += "_beforeEncoding";
    Controller ctrl;
    LOG_INFO("Encoding...");
    ctrl.rSEncode(toEncode);
    //LOG_ASSERT(false," ");
    fs::rename(toEncode, beforeEncoding);
    LOG_INFO("Decoding...");
    ctrl.rSDecode(toEncode);
    const auto dataIn = loadFileAsBytes(beforeEncoding);
    const auto dataOut = loadFileAsBytes(toEncode);
    LOG_ASSERT(dataIn == dataOut, "Encoded and decoded data mismatch");

    cout << "Test passed\n";
}


void testSyncThreePeers(){
    cout << "## SyncThreePeers\n";
    Log::erase();

    const auto receiveFolderP4 = fs::current_path().append("../test/p4/blob");
    PeerId p4Id("127.0.0.1", 9014U);
    p4Id._accountNum = 4U;
    p4Id._peerNum = 4U;
    Controller ctrl4(receiveFolderP4, p4Id);

    const auto receiveFolderP5 = fs::current_path().append("../test/p5/blob");
    auto shards = std::bitset<8U>();
    shards.set();
    PeerId p5Id("127.0.0.1", 9015U, shards);  // peer 5 stores all shards.  Other peers store none
    p5Id._accountNum = 4U;
    p5Id._peerNum = 5U;
    Controller ctrl5(receiveFolderP5, p5Id);

    const auto receiveFolderP6 = fs::current_path().append("../test/p6/blob");
    PeerId p6Id("127.0.0.1", 9016U);
    p6Id._accountNum = 4U;
    p6Id._peerNum = 6U;
    Controller ctrl6(receiveFolderP6, p6Id);

    ctrl4.addPeerId(p5Id);
    ctrl5.addPeerId(p4Id);
    ctrl5.addPeerId(p6Id);
    ctrl6.addPeerId(p5Id);

    ctrl4.saveDir(fs::current_path().append("../test/p4/sync"), receiveFolderP4);


    cout << "Test passed\n";
}


void testController(){
    cout << "\n### testController\n";
    testSaveAndLoadDir();
    testRSEncode();
    testSendShard();
    testSyncThreePeers();
}

