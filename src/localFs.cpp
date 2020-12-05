#include "localFs.hpp"
#include "fileUtil.hpp"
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
#include <string>
#include <sstream>

using namespace std;


void LocalFs::beginDownload(){
    _nextDownloadHash = 1U;
}


void LocalFs::processNewHeadFile(const fs::path& headFilePath, std::vector<Blob>& toDownload){
    LOG_INFO("Processing new head file");
    auto headFileShardPath = createPath({headFilePath.string() + "_0"});
    if(fs::exists(headFilePath)){
        LOG_USRMSG("Overwriting head file.  Usecase not yet handled");
        return;
    }
    LOG_ASSERT(fs::exists(headFileShardPath), "Tried to copy file, but file doesn't exist: " + headFileShardPath.string());
    fs::copy_file(headFileShardPath, headFilePath);
    const auto [fileTreeHash, fileTreePadding, peerNum] = readHeadFile(headFilePath);
    LOG_INFO("Filetree hash: " + fileTreeHash);
    Blob b(fileTreeHash);
    toDownload.push_back(createPath(b.path(), "_0"));
    // Request all shards of fileTree
    //for (const auto& p: b.getShardPaths())
    //    toDownload.push_back(p);
}


std::vector<Blob> LocalFs::cycle(const std::vector<Blob>& receivedFiles, const fs::path& syncFolder){
    std::vector<Blob> toDownload;
    if(_nextDownloadHash == 0U)
        return toDownload;
    if (_nextDownloadHash == 1U){
        Blob b("1_0");
        toDownload.push_back(b);
        _nextDownloadHash = 2U;
    }
    if(receivedFiles.size() == 0)
        return toDownload;

    fs::path headFilePath;
    fs::path fileTreePath;
    size_t fileTreePadding;

    if(getHeadFile(receivedFiles[0].path().parent_path(), headFilePath)){
        std::string fileTreeHash;
        uint32_t peerNum;
        std::tie(fileTreeHash, fileTreePadding, peerNum) = readHeadFile(headFilePath);
        fileTreePath = receivedFiles[0].path().parent_path();
        fileTreePath /= fileTreeHash;

        if(verifyFileTree(createPath(fileTreePath, "_0"), fileTreePadding)){
            _nextDownloadHash = 0U;
            return toDownload;
        }
        LOG_INFO("Still waiting for more downloads");
    }

    for (const auto& r : receivedFiles){
        if(isHeadFile(r.path())){
            processNewHeadFile(r.path(), toDownload);
        }
        else if (r.path() == fileTreePath){
            LOG_INFO("Just received file tree: " + r.path().filename().string());
            const auto paths = getAllPathsInFileTree(createPath(fileTreePath, "_0"), fileTreePadding);
            for (const auto& p : paths){
                toDownload.push_back(p);
                LOG_INFO("Request from file tree: " + p.string());
            }
        }
        else if(r.path() != headFilePath){
            LOG_INFO("receive path: " + r.path().string());
            LOG_INFO("headfilepath: " + headFilePath.string());
            const FileTree fileTree = getFileTree(createPath(fileTreePath, "_0"), fileTreePadding);
            LOG_INFO("Received complete file: " + r.baseBlob().path().string());
            LOG_INFO("FileTree: " + fileTree.toString());
            LOG_INFO("r.hash: " + std::to_string(r.hash()));
            const FileInfo fileInfo = fileTree.get()[r.hash()];
            LOG_INFO("fileInfo._path[0]" + fileInfo._paths[0].string());
            for (const auto& p: fileInfo._paths){
                LOG_INFO("p: " + p.string());
                LOG_INFO("loadFilePath: " + syncFolder.string() + " p: " + p.string());
                auto loadFilePath = syncFolder;
                loadFilePath /= p;
                loadOneFile(r.baseBlob(), loadFilePath);
            }
        }
    }

    return toDownload;
}


void LocalFs::saveDir(const fs::path& inPath, const fs::path& outPath, const uint32_t peerNum){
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

    createHeadFile(fileTreeCompressOutPath, peerNum);
}


void LocalFs::loadDir(const fs::path& inPath, const fs::path& outPath){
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


void LocalFs::loadOneFile(const Blob& blob, const fs::path& outPath){
    blob.decode(8U);
    auto compressPath = blob.path();
    compressPath += ".7z";
    auto decompressPath = outPath;
    if(fs::exists(compressPath))
        fs::remove(compressPath);
    LOG_ASSERT(fs::exists(blob.path()), "Tried to copy file, but file doesn't exist:\n" + blob.path().string());
    fs::copy_file(blob.path(), compressPath);
    Blob b(compressPath);
    b.decompress(decompressPath);
}


bool LocalFs::dirEqual(const fs::path& inPath, const fs::path& outPath){
    LOG_INFO("In:");
    FileTree fileTreeIn{inPath};
    LOG_INFO(fileTreeIn.toString());
    LOG_INFO("Out:");
    FileTree fileTreeOut{outPath};
    LOG_INFO(fileTreeOut.toString());
    return fileTreeIn.compare(fileTreeOut, inPath, outPath);
}


FileTree LocalFs::getFileTree(const fs::path& fileTreePath, const size_t fileTreePadding){
    //Blob b1(fileTreePath);
    //b1.decode(8U, fileTreePadding);
    fs::path fileTreePathDecompressIn = fileTreePath;
    fileTreePathDecompressIn += ".7z";
    fs::path fileTreePathDecompressOut = fileTreePath.parent_path();
    fileTreePathDecompressOut /= "fileTree.json";
    LOG_ASSERT(fs::exists(fileTreePath), "Tried to copy file, but file doesn't exist:\n" + fileTreePath.string());
    fs::copy(fileTreePath, fileTreePathDecompressIn, fs::copy_options::overwrite_existing); 
    LOG_INFO("fileTree name: " + fileTreePath.filename().string());
    Blob b(fileTreePathDecompressIn);
    b.decompress(fileTreePathDecompressOut);

    FileTree fileTree;
    fileTree.loadFromFile(fileTreePathDecompressOut.parent_path());
    LOG_INFO(fileTree.toString());
    return fileTree;
}


std::vector<fs::path> LocalFs::getAllPathsInFileTree(const fs::path& fileTreePath, const size_t fileTreePadding){
    FileTree fileTree = getFileTree(fileTreePath, fileTreePadding);
    LOG_INFO(fileTree.toString());
    std::vector<fs::path> filePathsOut;
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        const auto decodePath = createPath(fileTreePath.parent_path(), "/4/", hashToHex(hashInt));
        Blob b(decodePath);
        for(const auto& p: b.getShardPaths())
            filePathsOut.push_back(p);
    }
    return filePathsOut;
}


std::vector<fs::path> LocalFs::uploadDir(const fs::path& inPath, const fs::path& outPath, const uint32_t peerNum){
    saveDir(inPath, outPath, peerNum);
    FileTree fileTree;
    fileTree.loadFromFile(outPath);
    LOG_INFO(fileTree.toString());
    std::vector<fs::path> filesToUpload;
    const auto doEncode = [&](const auto& hashInt){
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hashInt); 
        fs::path shardBase = hashedPath;
        LOG_INFO("Encoding: " + hashedPath.filename().string());
        hashedPath += ".7z";
        LOG_ASSERT(fs::exists(hashedPath), "Tried to move file, but file doesn't exist:\n" + hashedPath.string());
        fs::rename(hashedPath, shardBase);
        Blob b(shardBase);
        b.encode();
        for(const auto& p: b.getShardPaths())
            filesToUpload.push_back(p);
    };

    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        doEncode(hashInt);
    }

    {
        //auto fileTreePath = outPath;
        //fileTreePath /= "fileTree.json";
        const auto fileTreeHash = hashFile(createPath(outPath, "/fileTree.json"));
        //doEncode(fileTreeHash);
        const auto fileTreeCompressPath = createPath(outPath, "/", hashToHex(fileTreeHash), ".7z");
        const auto fileTreeShardPath = createPath(outPath, "/", hashToHex(fileTreeHash), "_0");
        if(fs::exists(fileTreeShardPath)){
            LOG_USRMSG("Overwriting fileTree");
            fs::remove(fileTreeShardPath);
        }
        LOG_ASSERT(fs::exists(fileTreeCompressPath), "Tried to copy file, but file doesn't exist:\n" + fileTreeCompressPath.string());
        fs::copy_file(fileTreeCompressPath, fileTreeShardPath);
        filesToUpload.push_back(fileTreeShardPath);
    }

    {
        // Head file has shard 0 meaning it will go to all peers
        auto headPath = outPath;
        headPath /= "1";
        auto headShard = headPath;
        headShard += "_0";
        if(fs::exists(headShard)){
            LOG_USRMSG("Overwriting head file");
            fs::remove(headShard);
        }
        LOG_ASSERT(fs::exists(headPath), "Tried to copy file, but file doesn't exist:\n" + headPath.string());
        fs::copy_file(headPath, headShard);
        filesToUpload.push_back(headShard);
    }
    return filesToUpload;
}


bool LocalFs::getHeadFile(const fs::path& searchPath, fs::path& headFilePath){
    headFilePath = searchPath;
    headFilePath /= "1_0";
    return fs::exists(headFilePath);
}


bool LocalFs::isHeadFile(const fs::path& headFilePath){
    return (Blob(headFilePath).hash() == 1U);
}


void LocalFs::createHeadFile(const fs::path& fileTreeCompressOutPath, const uint32_t peerNum){
    // File 1 is unencrypted text file and only content is hash of fileTree, padding of fileTree, and peerNum of uploader
    const std::string fileTreeHash = fileTreeCompressOutPath.filename();
    vector<uint8_t> headContents;
    for (auto c : fileTreeHash)
        headContents.push_back(static_cast<uint8_t>(c));
    headContents.push_back(static_cast<uint8_t>(','));

    fs::path fileTreeCompressOutPathWithExt = fileTreeCompressOutPath;
    fileTreeCompressOutPathWithExt += ".7z";
    for (auto c : std::to_string(filePadding(fileTreeCompressOutPathWithExt)))
        headContents.push_back(static_cast<uint8_t>(c));
    headContents.push_back(static_cast<uint8_t>(','));

    for (auto c : std::to_string(peerNum))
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


std::tuple<std::string, size_t, uint32_t> LocalFs::readHeadFile(const fs::path& headFilePath){
    LOG_INFO(headFilePath.string());
    const vector<uint8_t> headContents = loadFileAsBytes(headFilePath);
    std::string fileTreeHash;
    std::string fileTreePadding;
    std::string peerNum;
    uint8_t commas = 0U;
    for (auto c : headContents){
        if (static_cast<char>(c) == ' ')
            break;
        if (static_cast<char>(c) == ','){
            commas++;
            continue;
        }
        if(commas == 0U){
            fileTreeHash += static_cast<char>(c);
        }
        else if(commas == 1U){
            fileTreePadding += static_cast<char>(c);
        }
        else if(commas == 2U){
            peerNum += static_cast<char>(c);
        }
    }
    return {fileTreeHash, std::stoi(fileTreePadding), std::stoi(peerNum)};
}


bool LocalFs::verify(const fs::path& syncFolder, const uint64_t fileTreeHashVerify, const std::bitset<MAX_SHARDS> shards){
    const auto headFilePath = createPath(syncFolder, "/.sib/blob/1/1_0");
    if (!fs::exists(headFilePath)){
        LOG_INFO("Tried verify, but found no head file");
        return false;
    }
    const auto [fileTreeHash, fileTreePadding, peerNum] = readHeadFile(headFilePath);
    if(fileTreeHashVerify != hexToHash(fileTreeHash)){
        LOG_INFO("Tried verify, but found no file tree");
        return false;
    }
    const auto fileTreeBlobPath = createPath(syncFolder, "/.sib/blob/1/", fileTreeHash);
    return verifyFileTree(fileTreeBlobPath, fileTreePadding, shards);
}


uint64_t LocalFs::getHeadHash(const fs::path& syncFolder){
    const auto headFilePath = createPath(syncFolder, "/.sib/blob/1/1_0");
    LOG_ASSERT(fs::exists(headFilePath), "Could not find head file");
    const auto [hash, _1, _2] = readHeadFile(headFilePath);
    return hexToHash(hash);
}


bool LocalFs::verifyFileTree(const fs::path& fileTreePath, const size_t fileTreePadding, const std::bitset<MAX_SHARDS> shards){
    Blob fileTreeBlob(fileTreePath);
    if(!fileTreeBlob.allShardsFullyReceived())
        return false;
    const auto paths = getAllPathsInFileTree(fileTreePath, fileTreePadding);
    for (const auto& p : paths){
        for (int s = 0; s < MAX_SHARDS; s++){
            if(!shards[s])
                continue;
            const auto shardPath = createPath(p, "_", std::to_string(s));
            Blob b(shardPath);
            if(!b.shardFullyReceived())
                return false;
        }
    }
    return true;
}


void testSaveAndLoadDir(){
    cout << "## SaveAndLoadDir\n";
    Log::erase();

    // - record files in "test" folder to a json "table of contents"
    // - compress files and save to folder "compressed"
    // - unzip "table of contents"
    // - unzip all files from "compressed" folder to "decompressed" folder
    // - original "test" folder and "decompressed" folder should be identical
    const fs::path fromDir = fs::current_path().append("test/testDir");
    const fs::path intermediateDir = fs::current_path().append("test/scratch/compressed");
    const fs::path toDir = fs::current_path().append("test/scratch/decompressed");
    
    fs::remove_all(fromDir);
    fs::remove_all(intermediateDir);
    fs::remove_all(toDir);
    fs::create_directories(fromDir);
    fs::create_directories(intermediateDir);
    fs::create_directories(toDir);
    writeRandomFile(fromDir.string() + "/levela.txt");
    writeRandomFile(fromDir.string() + "/subDir/levelb.txt");

    fs::remove_all(intermediateDir);
    fs::remove_all(toDir);

    LocalFs ctrl; 
    ctrl.saveDir(fromDir, intermediateDir, 1U);
    ctrl.loadDir(intermediateDir, toDir);
    LOG_ASSERT(ctrl.dirEqual(fromDir, toDir), "Folders not equivalent");

    cout << "Test passed\n";
}



void testLocalFs(){
    cout << "\n### testLocalFs\n";
    testSaveAndLoadDir();
}

