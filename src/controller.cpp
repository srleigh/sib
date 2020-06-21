#include "controller.hpp"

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

#include "hash.hpp"
#include "uploadDownload.hpp"
#include "schifra8BitAdapter.hpp"
#include "fileTree.hpp"
#include "iReedSolomon.hpp"
#include "log.hpp"
#include "util.hpp"


Controller::Controller(){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
    _pRSEncoder->init();
}


void Controller::compressFile(const fs::path fPath, const fs::path outPath){
    cout << "Compressing " << fPath.string() << " to " << outPath.string() << std::endl;
    string command = "7z a " + outPath.string() + " " + fPath.string() + " > nul";
    system(command.c_str());
}


void Controller::decompressFile(const fs::path fPath, const fs::path outPath){
    cout << "Decompressing " << fPath.string() << " to " << outPath.string() << std::endl;
    string command = "7z e " + fPath.string() + " -o" + outPath.string() + " > nul";
    system(command.c_str());
}


void Controller::saveDir(const fs::path inPath, const fs::path outPath){
    cout << "Saving directory: " << inPath.string() << " to: " << outPath.string() << endl;
    FileTree fileTree{inPath};
    for (const auto& [hash, fileInfo]: fileTree.get()){
        const auto& path = fileInfo._path;
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hash); 
        compressFile(path, hashedPath);
    }

    fileTree.writeToFile(inPath, outPath);
}


void Controller::loadDir(const fs::path inPath, const fs::path outPath){
    cout << "Loading directory: " << inPath.string() << " to: " << outPath.string() << endl;
    FileTree fileTree;
    fileTree.loadFromFile(inPath);
    fileTree.print();
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        const auto& path = fileInfo._path;
        auto compressPath = inPath;
        compressPath /= hashToHex(hashInt) + ".7z";
        auto decompressPath = outPath;
        decompressPath /= path.parent_path();
        decompressFile(compressPath, decompressPath);
    }
    cout << "Loading complete" << endl;
}


bool Controller::dirEqual(const fs::path inPath, const fs::path outPath){
    cout << "In:\n";
    FileTree fileTreeIn{inPath};
    fileTreeIn.print();
    cout << "Out:\n";
    FileTree fileTreeOut{outPath};
    fileTreeOut.print();
    return fileTreeIn.compare(fileTreeOut, inPath, outPath);
}


void Controller::rSEncode(const fs::path inPath){
    vector<uint8_t> inData = loadFileAsBytes(inPath);
    iReedSolomon::Error e{iReedSolomon::Error::None};
    const auto blocks = _pRSEncoder->encode(inData, e);
    constexpr int numShards{8};
    size_t numElementsCopied = 0;
    array<vector<uint8_t>, numShards> shards;
    const size_t blockSize = blocks[0].size();
    LOG_DBG(blockSize);
    for (int shard = 0; shard<numShards; shard++){
        LOG_DBG(shard);
        size_t numElementsToCopy;
        if(shard == (numShards-1)) {
            // last shard has to take any remainder
            numElementsToCopy = blockSize - numElementsCopied;
        }
        else {
            numElementsToCopy = blockSize / numShards;
        }
        LOG_DBG(numElementsCopied);
        LOG_DBG(numElementsToCopy);
        for (const auto& b : blocks){
            for (size_t bIdx = numElementsCopied;
                    bIdx <numElementsCopied + numElementsToCopy;
                    bIdx++){
                shards[shard].push_back(b[bIdx]);
            }
        }
        numElementsCopied += numElementsToCopy;

        fs::path shardPath = inPath;
        shardPath += "_" + std::to_string(shard);
        saveBytesToFile(shards[shard], shardPath);
    }
}



void testSaveAndLoadDir(){
    cout << endl;
    cout << "## testSaveAndLoadDir" << endl;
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
}


void testRSEncode(){
    cout << endl;
    cout << "## testRSEncode" << endl;

    const fs::path intermediateDir = fs::current_path().append("../test/scratch/compressed/1f08150c1f190570.7z");
    Controller ctrl;
    ctrl.rSEncode(intermediateDir);
}


void testController(){
    cout << endl;
    cout << "### testController\n";
    testSaveAndLoadDir();
    testRSEncode();
}

