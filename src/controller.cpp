#include "controller.hpp"
#include "hash.hpp"
#include "schifra8BitAdapter.hpp"
#include "fileTree.hpp"
#include "iReedSolomon.hpp"
#include "log.hpp"
#include "util.hpp"
#include "chunker.hpp"


#include <sys/stat.h>
#include <fstream>
#include <iterator>
#include <cstdlib>
#include <iostream>
#include <vector>
#include <filesystem>
#include <string>
#include <sstream>


using namespace std;
namespace fs = filesystem;

Controller::Controller(){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
    _nextDownloadHash = "";
}


Controller::Controller(const std::filesystem::path& receiveFolder){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
    _nextDownloadHash = "";
}


void Controller::beginDownload(){
    _nextDownloadHash = "1";
}


FileList Controller::cycle(const FileList& receivedFiles){
    FileList toDownload;
    if (_nextDownloadHash == "1"){
        toDownload.push_back(_nextDownloadHash);
        _nextDownloadHash = "";
    }

    fs::path headFilePath;
    fs::path fileTreePath;
    std::string fileTreeHash = "";
    size_t fileTreePadding;

    if(receivedFiles.size() !=0 && getHeadFile(receivedFiles[0].parent_path(), headFilePath)){
        std::tie(fileTreeHash, fileTreePadding) = readHeadFile(headFilePath);
        fileTreePath = receivedFiles[0].parent_path();
        fileTreePath /= fileTreeHash;
    }

    for (const auto& r : receivedFiles){
        if(isHeadFile(r)){
            LOG_INFO("Is head file");
            std::tie(fileTreeHash, fileTreePadding) = readHeadFile(r);
            LOG_INFO(fileTreeHash);
            for (int shard = 0; shard < 8; shard++){
                const auto filename = fileTreeHash + "_" + std::to_string(shard);
                toDownload.push_back(filename);
            }
        }
        else if (r == fileTreePath){
            // We now have a head file and fileTree
            const auto paths = getAllPathsInFileTree(fileTreePath, fileTreePadding);
            for (const auto& p : paths){
                toDownload.push_back(p);
                LOG_INFO("Request from file tree: " + p.string());
            }
        }
        else if(r != headFilePath){
            auto syncFolder = r.parent_path().parent_path();
            syncFolder /= "sync";
            auto baseFilePath = r.parent_path();
            baseFilePath /= hashToHex(fileNameHash(r));
            LOG_INFO("Received complete file: " + baseFilePath.string());
            loadOneFile(baseFilePath, syncFolder);
        }
    }

    return toDownload;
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
    FileTree fileTree(inPath);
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


void Controller::loadOneFile(const fs::path& inPath, const fs::path outPath){
    rSDecode(inPath, 8U);
    auto compressPath = inPath;
    compressPath += ".7z";
    auto decompressPath = outPath;
    fs::copy_file(inPath, compressPath);
    decompressFile(compressPath, decompressPath);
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


std::vector<std::filesystem::path> Controller::rSEncode(const fs::path& inPath, const size_t shards){
    std::vector<std::filesystem::path> shardsPathsOut;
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
        shardsPathsOut.push_back(shardPath);
    }
    return shardsPathsOut;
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


std::vector<std::filesystem::path> Controller::getAnyFilesToDownload(){
    const std::vector<std::filesystem::path> ret = _filesToDownload;
    _filesToDownload.clear();
    return ret;
}


std::vector<std::filesystem::path> Controller::getAnyFilesToUpload(){
    const std::vector<std::filesystem::path> ret = _filesToUpload;
    _filesToUpload.clear();
    return ret;
}

std::vector<std::filesystem::path> Controller::getAllPathsInFileTree(const std::filesystem::path& fileTreePath, const size_t fileTreePadding){
    rSDecode(fileTreePath, 8U, fileTreePadding);
    std::filesystem::path fileTreePathDecompressIn = fileTreePath;
    fileTreePathDecompressIn += ".7z";
    std::filesystem::path fileTreePathDecompressOut = fileTreePath.parent_path();
    std::filesystem::rename(fileTreePath, fileTreePathDecompressIn); 
    LOG_INFO("fileTreePath: " + fileTreePath.string());
    decompressFile(fileTreePathDecompressIn, fileTreePathDecompressOut);

    FileTree fileTree;
    fileTree.loadFromFile(fileTreePathDecompressOut);
    LOG_INFO(fileTree.toString());
    std::vector<std::filesystem::path> filePathsOut;
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        std::filesystem::path decodePath = fileTreePath.parent_path();
        decodePath /= "4/" + hashToHex(hashInt);
        for (int shard = 0; shard < 8; shard++){
            std::filesystem::path shardPath = decodePath; 
            shardPath += "_" + std::to_string(shard);
            filePathsOut.push_back(shardPath);
        }
    }
    return filePathsOut;
}


//void Controller::downloadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath){
//    std::filesystem::path headFile = inPath;
//    headFile /= "4/1";
//    requestFile(headFile);
//    cycle(50);
//    rSDecode(headFile, 8U, 0U);  // Head file always has 0 padding
//    const auto [fileTreeHash, fileTreePadding]  = readHeadFile(headFile);
//
//    std::filesystem::path fileTreePath = inPath;
//    fileTreePath /= "4/" + fileTreeHash;
//    requestFile(fileTreePath);
//    cycle(50);
//    rSDecode(fileTreePath, 8U, fileTreePadding);
//    std::filesystem::path fileTreePathDecompressIn = fileTreePath;
//    fileTreePathDecompressIn += ".7z";
//    std::filesystem::path fileTreePathDecompressOut = fileTreePath.parent_path();
//    std::filesystem::rename(fileTreePath, fileTreePathDecompressIn); 
//    decompressFile(fileTreePathDecompressIn, fileTreePathDecompressOut);
//
//    FileTree fileTree;
//    fileTree.loadFromFile(fileTreePathDecompressOut);
//    LOG_INFO(fileTree.toString());
//    for (const auto& [hashInt, fileInfo]: fileTree.get()){
//        std::filesystem::path decodePath = inPath;
//        decodePath /= "4/" + hashToHex(hashInt);
//        requestFile(decodePath);
//        cycle(50U);
//        rSDecode(decodePath);
//        std::filesystem::path decodePathWithExt = decodePath;
//        decodePathWithExt += ".7z";
//        std::filesystem::rename(decodePath, decodePathWithExt);
//    }
//
//    loadDir(fileTreePathDecompressOut, outPath);
//
//    LOG_ASSERT(false, "");
//}


void Controller::uploadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath){
    saveDir(inPath, outPath);
    FileTree fileTree;
    fileTree.loadFromFile(outPath);
    LOG_INFO(fileTree.toString());
    const auto doEncode = [&](const auto& hashInt){
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hashInt); 
        fs::path shardBase = hashedPath;
        LOG_INFO("Encoding: " + hashedPath.string());
        hashedPath += ".7z";
        std::filesystem::rename(hashedPath, shardBase);
        rSEncode(shardBase);
        for (int shard = 0; shard < 8; shard++){
            fs::path shardPath = shardBase;
            shardPath += "_" + std::to_string(shard);
            _filesToUpload.push_back(shardPath);
        }
    };

    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        doEncode(hashInt);
    }

    auto fileTreePath = outPath;
    fileTreePath /= "fileTree.json";
    const auto fileTreeHash = hashFile(fileTreePath);
    doEncode(fileTreeHash);

    // copy head file for every shard so every peer will have a copy
    auto headPath = outPath;
    headPath /= "1";
    for (int shard = 0; shard < 8; shard++){
        auto headShard = headPath;
        headShard += "_" + std::to_string(shard);
        fs::copy_file(headPath, headShard);
        _filesToUpload.push_back(headShard);
    }
}


bool Controller::getHeadFile(const std::filesystem::path& searchPath, std::filesystem::path& headFilePath){
    for (int shard = 0; shard < 8; shard++){
        headFilePath = searchPath;
        headFilePath /= "1_" + std::to_string(shard);
        if (std::filesystem::exists(headFilePath))
            return true;
    }
    headFilePath = "";
    return false;
}


bool Controller::isHeadFile(const std::filesystem::path& headFilePath){
    return (fileNameHash(headFilePath) == 1U);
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




//void testSendShard(){
//    cout << "## SendShard\n";
//    Log::erase();
//
//
//    const auto receiveFolderP1 = fs::current_path().append("../test/p1/blob");
//    PeerId p1Id("127.0.0.1", 9003U, 1U);
//    p1Id._accountNum = 2U;
//    Controller ctrl1(receiveFolderP1, p1Id);
//
//    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
//    PeerId p2Id("127.0.0.1", 9004U, 1U);
//    p2Id._accountNum = 2U;
//    Controller ctrl2(receiveFolderP2, p2Id);
//
//    ctrl1.addPeerId(p2Id);
//    ctrl2.addPeerId(p1Id);
//
//    fs::path fileToSend = receiveFolderP1;
//    fileToSend /= "2/7_1";
//    ctrl1.cleanChunks();
//    ctrl2.cleanChunks();
//
//    ctrl1.sendShard(fileToSend);
//
//    for (int i=0; i<100; i++){
//        ctrl1.cycle(1);
//        ctrl2.cycle(1);
//    }
//
//    fs::path receivedFile = receiveFolderP2;
//    receivedFile /= "2";
//    receivedFile /= fileToSend.stem();
//    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
//    LOG_ASSERT(filesAreSame, "Send file does not match received");
//
//    // cleanup temp files
//    fs::remove(receivedFile);
//    ctrl1.cleanChunks();
//    ctrl2.cleanChunks();
//
//    cout << "Test passed\n";
//}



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



void testController(){
    cout << "\n### testController\n";
    testSaveAndLoadDir();
    testRSEncode();
//    testSendShard();
}

