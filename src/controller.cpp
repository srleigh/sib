#include "controller.hpp"
#include "hash.hpp"
#include "fileTree.hpp"
#include "log.hpp"
#include "util.hpp"
#include "blob.hpp"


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
    _nextDownloadHash = "";
}


Controller::Controller(const std::filesystem::path& receiveFolder){
    _nextDownloadHash = "";
}


void Controller::beginDownload(){
    _nextDownloadHash = "1";
}


std::vector<Blob> Controller::cycle(const std::vector<Blob>& receivedFiles){
    std::vector<Blob> toDownload;
    if(_nextDownloadHash == "")
        return toDownload;
    if (_nextDownloadHash == "1"){
        Blob b("1_0");
        toDownload.push_back(b);
        _nextDownloadHash = "2";
    }

    fs::path headFilePath;
    fs::path fileTreePath;
    std::string fileTreeHash = "";
    size_t fileTreePadding;

    if(receivedFiles.size() !=0 && getHeadFile(receivedFiles[0].path().parent_path(), headFilePath)){
        std::tie(fileTreeHash, fileTreePadding) = readHeadFile(headFilePath);
        fileTreePath = receivedFiles[0].path().parent_path();
        fileTreePath /= fileTreeHash;

        Blob fileTreeBlob(fileTreePath);
        if (fileTreeBlob.allShardsFullyReceived()){
            LOG_INFO("Checking if all downloads are complete");
            bool allDownloaded = true;
            const auto paths = getAllPathsInFileTree(fileTreePath, fileTreePadding);
            for (const auto& p : paths){
                LOG_INFO("Checking path: " + p.string());
                Blob b(p);
                if(!b.allShardsFullyReceived()){
                    allDownloaded = false;
                    break;
                }
            }
            if (allDownloaded){
                _nextDownloadHash = "";
                return toDownload;
            }
        }
        LOG_INFO("Still waiting for more downloads");
    }

    for (const auto& r : receivedFiles){
        if(isHeadFile(r.path())){
            LOG_INFO("Is head file");
            auto headFileShardPath = r.path();
            headFileShardPath += "_0";
            fs::copy_file(headFileShardPath, r.path());
            std::tie(fileTreeHash, fileTreePadding) = readHeadFile(r.path());
            LOG_INFO(fileTreeHash);
            Blob b(fileTreeHash);
            for (const auto& p: b.getShardPaths())
                toDownload.push_back(p);
        }
        else if (r.path() == fileTreePath){
            // We now have a head file and fileTree
            const auto paths = getAllPathsInFileTree(fileTreePath, fileTreePadding);
            for (const auto& p : paths){
                toDownload.push_back(p);
                LOG_INFO("Request from file tree: " + p.string());
            }
        }
        else if(r.path() != headFilePath){
            const FileTree fileTree = getFileTree(fileTreePath, fileTreePadding);
            LOG_INFO("Received complete file: " + r.baseBlob().path().string());
            LOG_INFO("FileTree: " + fileTree.toString());
            LOG_INFO("r.hash: " + std::to_string(r.hash()));
            const FileInfo fileInfo = fileTree.get()[r.hash()];
            LOG_INFO("fileInfo._path[0]" + fileInfo._paths[0].string());
            for (const auto& p: fileInfo._paths){
                LOG_INFO("p: " + p.string());
                auto loadFilePath = r.path().parent_path().parent_path().parent_path();
                loadFilePath /= "sync";
                LOG_INFO("loadFilePath: " + loadFilePath.string() + " p: " + p.string());
                loadFilePath /= p;
                loadOneFile(r.baseBlob(), loadFilePath);
            }
        }
    }

    return toDownload;
}


void Controller::saveDir(const fs::path& inPath, const fs::path outPath){
    LOG_INFO("Saving directory: " + inPath.string() + " to: " + outPath.string());
    FileTree fileTree(inPath);
    for (const auto& [hash, fileInfo]: fileTree.get()){
        const auto& path = fileInfo._paths[0];
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hash); 
        Blob b(hashedPath);
        b.compress(path);
        hashedPath += ".7z";
        fileTree.setPadding(hash, filePadding(hashedPath));
    }

    // Compress, encrypt, save file tree as well
    fileTree.writeToFile(inPath, outPath);
    fs::path fileTreeCompressInPath = outPath;
    fileTreeCompressInPath /= "fileTree.json";
    fs::path fileTreeCompressOutPath = outPath;
    const std::string fileTreeHash = hashToHex(hashFile(fileTreeCompressInPath));
    fileTreeCompressOutPath /= fileTreeHash;
    Blob b(fileTreeCompressOutPath);
    b.compress(fileTreeCompressInPath);

    createHeadFile(fileTreeCompressOutPath);
}


void Controller::loadDir(const fs::path& inPath, const fs::path outPath){
    LOG_INFO("Loading directory: " + inPath.string() + " to: " + outPath.string());
    FileTree fileTree;
    fileTree.loadFromFile(inPath);
    LOG_INFO(fileTree.toString());
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        for (const auto& path: fileInfo._paths){
            auto compressPath = inPath;
            compressPath /= hashToHex(hashInt) + ".7z";
            auto decompressPath = outPath;
            decompressPath /= path;
            Blob b(compressPath);
            b.decompress(decompressPath);
        }
    }
    LOG_INFO("Loading complete");
}


void Controller::loadOneFile(const Blob& blob, const fs::path outPath){
    blob.decode(8U);
    auto compressPath = blob.path();
    compressPath += ".7z";
    auto decompressPath = outPath;
    if(fs::exists(compressPath))
        fs::remove(compressPath);
    fs::copy_file(blob.path(), compressPath);
    Blob b(compressPath);
    b.decompress(decompressPath);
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


FileTree Controller::getFileTree(const std::filesystem::path& fileTreePath, const size_t fileTreePadding){
    Blob b1(fileTreePath);
    b1.decode(8U, fileTreePadding);
    std::filesystem::path fileTreePathDecompressIn = fileTreePath;
    fileTreePathDecompressIn += ".7z";
    std::filesystem::path fileTreePathDecompressOut = fileTreePath.parent_path();
    fileTreePathDecompressOut /= "fileTree.json";
    std::filesystem::rename(fileTreePath, fileTreePathDecompressIn); 
    LOG_INFO("fileTreePath: " + fileTreePath.string());
    Blob b(fileTreePathDecompressIn);
    b.decompress(fileTreePathDecompressOut);

    FileTree fileTree;
    fileTree.loadFromFile(fileTreePathDecompressOut.parent_path());
    LOG_INFO(fileTree.toString());
    return fileTree;
}


std::vector<std::filesystem::path> Controller::getAllPathsInFileTree(const std::filesystem::path& fileTreePath, const size_t fileTreePadding){
    Blob b1(fileTreePath);
    b1.decode(8U, fileTreePadding);
    std::filesystem::path fileTreePathDecompressIn = fileTreePath;
    fileTreePathDecompressIn += ".7z";
    std::filesystem::path fileTreePathDecompressOut = fileTreePath.parent_path();
    fileTreePathDecompressOut /= "fileTree.json";
    std::filesystem::rename(fileTreePath, fileTreePathDecompressIn); 
    LOG_INFO("fileTreePath: " + fileTreePath.string());
    Blob b(fileTreePathDecompressIn);
    b.decompress(fileTreePathDecompressOut);

    FileTree fileTree;
    fileTree.loadFromFile(fileTreePathDecompressOut.parent_path());
    LOG_INFO(fileTree.toString());
    std::vector<std::filesystem::path> filePathsOut;
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        std::filesystem::path decodePath = fileTreePath.parent_path();
        decodePath /= "4/" + hashToHex(hashInt);
        Blob b(decodePath);
        for(const auto& p: b.getShardPaths())
            filePathsOut.push_back(p);
    }
    return filePathsOut;
}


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
        Blob b(shardBase);
        b.encode();
        for(const auto& p: b.getShardPaths())
            _filesToUpload.push_back(p);
    };

    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        doEncode(hashInt);
    }

    auto fileTreePath = outPath;
    fileTreePath /= "fileTree.json";
    const auto fileTreeHash = hashFile(fileTreePath);
    doEncode(fileTreeHash);

    // Head file has shard 0 meaning it will go to all peers
    auto headPath = outPath;
    headPath /= "1";
    auto headShard = headPath;
    headShard += "_0";
    fs::copy_file(headPath, headShard);
    _filesToUpload.push_back(headShard);
}


bool Controller::getHeadFile(const std::filesystem::path& searchPath, std::filesystem::path& headFilePath){
    headFilePath = searchPath;
    headFilePath /= "1_0";
    return std::filesystem::exists(headFilePath);
}


bool Controller::isHeadFile(const std::filesystem::path& headFilePath){
    return (Blob(headFilePath).hash() == 1U);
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
    LOG_INFO(headFilePath.string());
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
    
    fs::remove_all(fromDir);
    fs::remove_all(intermediateDir);
    fs::remove_all(toDir);
    fs::create_directories(fromDir);
    fs::create_directories(intermediateDir);
    fs::create_directories(toDir);
    writeSmallFile(fromDir.string() + "/levela.txt");
    writeSmallFile(fromDir.string() + "/subDir/levelb.txt");

    fs::remove_all(intermediateDir);
    fs::remove_all(toDir);

    Controller ctrl; 
    ctrl.saveDir(fromDir, intermediateDir);
    ctrl.loadDir(intermediateDir, toDir);
    LOG_ASSERT(ctrl.dirEqual(fromDir, toDir), "Folders not equivalent");

    cout << "Test passed\n";
}



void testController(){
    cout << "\n### testController\n";
    testSaveAndLoadDir();
}

