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
#include <thread>


using namespace std;
namespace fs = filesystem;

std::atomic<bool> Controller::_shouldCycleThreaded;

Controller::Controller(){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
}


Controller::Controller(const std::filesystem::path& receiveFolder, const PeerId& myPeerId): _peer(receiveFolder, myPeerId){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
}


void Controller::compressFile(const fs::path& fPath, const fs::path& outPath){
    LOG_INFO("Compressing " + fPath.string() + " to " + outPath.string());
    string command = "7z a " + outPath.string() + " " + fPath.string() + " > nul";
    system(command.c_str());
}


void Controller::decompressFile(const fs::path& fPath, const fs::path& outPath){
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

    // Compress, encrypt, save file tree as well
    fileTree.writeToFile(inPath, outPath);
    fs::path fileTreeCompressInPath = outPath;
    fileTreeCompressInPath /= "fileTree.json";
    fs::path fileTreeCompressOutPath = outPath;
    std::string fileTreeHash = hashToHex(hashFile(fileTreeCompressInPath));
    fileTreeCompressOutPath /= fileTreeHash;
    compressFile(fileTreeCompressInPath, fileTreeCompressOutPath);

    createHeadFile(fileTreeCompressOutPath);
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


void Controller::rSDecode(const fs::path& inPath, const size_t shards, const ssize_t padding){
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
    if(padding >= 0){
        decodedData.resize(decodedData.size() - padding);
    }
    else if(fileTree.loadFromFile(inPath.parent_path())){
        // remove padding if we find fileTree.json with the padding info
        const size_t hash = hexToHash(inPath.stem().string());
        const uint8_t fileTreePadding = fileTree.get()[hash]._padding;
        decodedData.resize(decodedData.size() - fileTreePadding);
    }
    saveBytesToFile(decodedData, inPath);
}


void Controller::sendShard(const std::filesystem::path& p){
    _peer.sendFile(p);
}


void Controller::sendFile(const std::filesystem::path& p){
    for (int shard = 0; shard < MAX_SHARDS; shard++){
        std::filesystem::path shardPath = p;
        shardPath += "_" + std::to_string(shard);
        LOG_INFO("Sending shard: " + shardPath.string());
        sendShard(shardPath);
        cycle(5U);
    }
}


void Controller::requestShard(const std::filesystem::path& p){
    _peer.requestFile(p);
}


void Controller::requestFile(const std::filesystem::path& p){
    for (int shard = 0; shard < MAX_SHARDS; shard++){
        std::filesystem::path shardPath = p;
        shardPath += "_" + std::to_string(shard);
        LOG_INFO("Requesting shard: " + shardPath.string());
        requestShard(shardPath);
        cycle(5U);
    }
}


void Controller::cycle(unsigned int cycles){
    _peer.cycle(cycles);
}


void Controller::cycleNonBlocking(){
    _shouldCycleThreaded = true;
    _myThread = std::thread ([this]{
            while(_shouldCycleThreaded){
                cycle();    
            }
        });
}


void Controller::join(){
    _shouldCycleThreaded = false;
    _myThread.join();
}


void Controller::downloadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath){
    std::filesystem::path headFile = inPath;
    headFile /= "4/1";
    requestFile(headFile);
    cycle(50);
    rSDecode(headFile, 8U, 0U);  // Head file always has 0 padding
    const auto [fileTreeHash, fileTreePadding]  = readHeadFile(headFile);

    std::filesystem::path fileTreePath = inPath;
    fileTreePath /= "4/" + fileTreeHash;
    requestFile(fileTreePath);
    cycle(50);
    rSDecode(fileTreePath, 8U, fileTreePadding);
    std::filesystem::path fileTreePathDecompressIn = fileTreePath;
    fileTreePathDecompressIn += ".7z";
    std::filesystem::path fileTreePathDecompressOut = fileTreePath.parent_path();
    std::filesystem::rename(fileTreePath, fileTreePathDecompressIn); 
    decompressFile(fileTreePathDecompressIn, fileTreePathDecompressOut);

    FileTree fileTree;
    fileTree.loadFromFile(fileTreePathDecompressOut);
    LOG_INFO(fileTree.toString());
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        std::filesystem::path decodePath = inPath;
        decodePath /= "4/" + hashToHex(hashInt);
        requestFile(decodePath);
        cycle(50U);
        rSDecode(decodePath);
        std::filesystem::path decodePathWithExt = decodePath;
        decodePathWithExt += ".7z";
        std::filesystem::rename(decodePath, decodePathWithExt);
    }

    loadDir(fileTreePathDecompressOut, outPath);

    LOG_ASSERT(false, "");
}


void Controller::uploadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath){
    saveDir(inPath, outPath);
    for (const auto& entry : filesystem::directory_iterator(outPath)) {
        const auto filenameStr = entry.path().filename().string();
        if (!entry.is_regular_file())
            continue;
        if (filenameStr.find("fileTree.json") != string::npos)
            continue;
        LOG_INFO("Encoding: " + entry.path().string());
        rSEncode(entry.path());
        sendFile(entry.path());
    }
}


void Controller::createHeadFile(const fs::path& fileTreeCompressOutPath){
    // File 1 is unencrypted text file and only content is hash of fileTree, and the padding of fileTree
    const std::string fileTreeHash = fileTreeCompressOutPath.filename();
    vector<uint8_t> headContents;
    for (auto c : fileTreeHash)
        headContents.push_back(static_cast<uint8_t>(c));
    headContents.push_back(static_cast<uint8_t>(','));
    fs::path fileTreeCompressOutPathWithExt = fileTreeCompressOutPath;
    fileTreeCompressOutPathWithExt += ".7z";
    for (auto c : std::to_string(filePadding(fileTreeCompressOutPathWithExt)))
        headContents.push_back(static_cast<uint8_t>(c));
    fs::path headPath = fileTreeCompressOutPath.parent_path();
    headPath /= "1";
    saveBytesToFile(headContents, headPath);
    // Do manual padding on this file because we don't store the padding for this file anywhere
    while(filePadding(headPath) != 0){
        headContents = loadFileAsBytes(headPath);
        headContents.push_back(static_cast<uint8_t>(' '));
        saveBytesToFile(headContents, headPath);
    }
}


std::pair<std::string, size_t> Controller::readHeadFile(const fs::path& headFilePath){
    const vector<uint8_t> headContents = loadFileAsBytes(headFilePath);
    std::string fileTreeHash;
    std::string fileTreePadding;
    bool noCommaYet = true;
    for (auto c : headContents){
        if (static_cast<char>(c) == ' ')
            break;
        if (static_cast<char>(c) == ','){
            noCommaYet = false;
            continue;
        }
        if(noCommaYet){
            fileTreeHash += static_cast<char>(c);
        }
        else{
            fileTreePadding += static_cast<char>(c);
        }
    }
    return {fileTreeHash, std::stoi(fileTreePadding)};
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
    // Peer 4 has a file
    // Peer 5 stores all shards of that file
    // Peer 6 loads file from Peer 5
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

    fs::remove_all(receiveFolderP4);
    fs::remove_all(receiveFolderP5);
    fs::remove_all(receiveFolderP6);

    ctrl5.cycleNonBlocking();

    ctrl4.uploadDir(fs::current_path().append("../test/p4/sync"), receiveFolderP4);
    for (int i = 0; i < 40; i++){
        ctrl4.cycle();
    }

    ctrl6.downloadDir(receiveFolderP6, fs::current_path().append("../test/p6/sync"));
    for (int i = 0; i < 40; i++){
        ctrl6.cycle();
    }

    ctrl5.join();


//    LOG_ASSERT(false, "died");
    cout << "Test passed\n";
}


void testController(){
    cout << "\n### testController\n";
    testSaveAndLoadDir();
    testRSEncode();
    testSendShard();
    testSyncThreePeers();
}

