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
#include <set>

using namespace std;


void LocalFs::beginDownload(){
    _nextDownloadHash = DownloadingState::RequestHead;
    _downloadAllShards = true;
    _downloadBlobIdx = 0U;
}


PathChunkPeer LocalFs::processNewHeadFile(const fs::path& headFilePath){
    LOG_INFO("Processing new head file");
    const auto headFileShardPath = createPath(headFilePath, "_0");
    if(fs::exists(headFilePath))
        LOG_INFO("Overwriting head file");
    LOG_ASSERT(fs::exists(headFileShardPath), "Tried to copy file, but file doesn't exist: " + headFileShardPath.string());
    fs::copy_file(headFileShardPath, headFilePath, fs::copy_options::overwrite_existing);
    const auto [fileTreeHash, fileTreePadding, peerNum] = readHeadFile(headFilePath);
    LOG_INFO("Filetree hash: " + fileTreeHash);
    Blob b(fileTreeHash);
    return {createPath(b.path(), "_0"), 0, -1};
}


void LocalFs::processNewChunks(const std::vector<UdpPayloadChunk>& receivedChunks, const fs::path& syncFolder){
    std::vector<Blob> receivedFiles;
    for(const auto& payload : receivedChunks){
        vector<uint8_t> data(payload._chunk.begin(), payload._chunk.end());

        const auto basePath = createPath(syncFolder, "/.sib/blob/1/", hashToHex(payload._fileHash));
        const auto receivedShardPath = createPath(basePath, "_", std::to_string(payload._shardNum));
        _blobs.saveChunk(receivedShardPath, data, payload._chunkNum, payload._len);

        bool allShardsReceived = true;
        if(payload._shardNum == 0){
            allShardsReceived = (std::filesystem::exists(receivedShardPath) &&
                _blobs.shardFullyReceived(receivedShardPath));
        } else{
            for (int shard = 8; shard >0; shard--){  // backwards because high shards more likely come last
                if (!_blobs.shardFullyReceived(createPath(basePath, "_", std::to_string(shard)))){
                    allShardsReceived = false;
                    break;
                }
            }
        }
        if(allShardsReceived){
            LOG_INFO("Fully received file: " + basePath.filename().string());
            receivedFiles.push_back(basePath);
        }
    }

    if(receivedFiles.size() == 0)
        return;

    fs::path headFilePath;
    fs::path fileTreePath;
    size_t fileTreePadding;

    if(getHeadFile(receivedFiles[0].path().parent_path(), headFilePath)){
        std::string fileTreeHash;
        uint32_t peerNum;
        std::tie(fileTreeHash, fileTreePadding, peerNum) = readHeadFile(headFilePath);
        fileTreePath = receivedFiles[0].path().parent_path();
        fileTreePath /= fileTreeHash;
    }

    for (const auto& r : receivedFiles){
        if(isHeadFile(r.path())){
            _nextDownloadHash = DownloadingState::RequestFileTree;
        }
        else if (r.path() == fileTreePath){
            _nextDownloadHash = DownloadingState::RequestBlobInitialChunks;
        }
        else if(r.path() != headFilePath){
            const auto& fileTree = getFileTree(createPath(fileTreePath, "_0"), fileTreePadding);
            LOG_INFO("Received complete file: " + r.baseBlob().path().filename().string());
            const FileInfo fileInfo = fileTree.get()[r.hash()];
            LOG_INFO("fileInfo._path[0]" + fileInfo._paths[0].string());
            for (const auto& p: fileInfo._paths){
                const auto loadFilePath = createPath(syncFolder, "/", p.string());
                loadOneFile(r.baseBlob(), loadFilePath);
            }
        }
    }

    if(verifyFileTree(createPath(fileTreePath, "_0"), fileTreePadding)){
        _nextDownloadHash = DownloadingState::None;
    }
    else{
        LOG_INFO("Still waiting for more downloads");
    }
    return;
}


PathChunkPeer LocalFs::getNextDownload(const fs::path& syncFolder, const std::bitset<8U> myShards){
    LOG_INFO("_nextDownloadHash: " + std::to_string(static_cast<int>(_nextDownloadHash)));
    PathChunkPeer toDownload;
    const auto headFilePath = createPath(syncFolder, "/.sib/blob/1/1");
    if (_nextDownloadHash == DownloadingState::RequestHead){
        Blob b("1_0");
        toDownload = PathChunkPeer(b.path(), 0, -1);
        _nextDownloadHash = DownloadingState::WaitForHead;
    }
    if(_nextDownloadHash == DownloadingState::RequestFileTree){
        toDownload = PathChunkPeer(processNewHeadFile(headFilePath));
        _downloadBlobIdx = 0U;
        _nextDownloadHash = DownloadingState::WaitForFileTree;
        _downloadShards.clear();
    }
    if(_nextDownloadHash == DownloadingState::RequestBlobInitialChunks){
        const auto [fileTreeHash, fileTreePadding, peerNum] = readHeadFile(headFilePath);
        const auto fileTreePath = createPath(syncFolder, "/.sib/blob/1/", fileTreeHash);

        if(_downloadShards.size() == 0){
            const auto paths = getAllPathsInFileTree(createPath(fileTreePath, "_0"), fileTreePadding);
            for(const auto p : paths){
                if((_downloadAllShards && !myShards[_blobs.shard(p) - 1]) || 
                   (!_downloadAllShards && myShards[_blobs.shard(p) - 1])){
                    _downloadShards.push_back(p);
                }
            }
        }

        if(_downloadBlobIdx >= _downloadShards.size()){
            _nextDownloadHash = DownloadingState::RequestBlobs;
            _downloadBlobIdx = 0U;
            _downloadBlobChunkNum = 1U;
            return {};
        }
        const auto b = Blob(_downloadShards[_downloadBlobIdx]);
        toDownload = PathChunkPeer(b.path(), 0, _downloadAllShards ? -1 : peerNum);
        LOG_INFO("Request from file tree: " + b.path().filename().string() +
                ", from peer: " + std::to_string(_downloadAllShards ? -1 : peerNum));
        _downloadBlobIdx++;
    }
    if(_nextDownloadHash == DownloadingState::RequestBlobs){
        const auto [fileTreeHash, fileTreePadding, peerNum] = readHeadFile(headFilePath);
        if(_downloadBlobIdx >= _downloadShards.size()){
            _nextDownloadHash = DownloadingState::None;
            _downloadBlobIdx = 0U;
            _downloadBlobChunkNum = 1U;
            _downloadAllShards = false;
            _downloadShards.clear();
            return {};
        }
        const auto path = _downloadShards[_downloadBlobIdx];
        if(_blobs.getNumChunks(path) < 0){
            LOG_INFO("Waiting for first chunk to arrive");
        }
        else if(_downloadBlobChunkNum < _blobs.getNumChunks(path)){
            toDownload = PathChunkPeer(Blob(path).path(), _downloadBlobChunkNum, _downloadAllShards ? -1 : peerNum);
            LOG_INFO("Trying to download blob: " + path.filename().string()
                    + ", chunkNum: " + std::to_string(_downloadBlobChunkNum));
            _downloadBlobChunkNum++;
        }
        else{
            _downloadBlobIdx++;
            _downloadBlobChunkNum = 1U;
        }
    }
    return toDownload;
}


void LocalFs::saveDir(const fs::path& inPath, const fs::path& outPath, const uint32_t peerNum){
    LOG_INFO("Saving directory:\nFrom: " + inPath.string() + "\nTo  : " + outPath.string());
    FileTree fileTree(inPath);
    for (const auto& [hash, fileInfo]: fileTree.get()){
        const auto& path = fileInfo._paths[0];
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hash); 
        _blobs.compress(hashedPath, path);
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
    _blobs.compress(fileTreeCompressOutPath, fileTreeCompressInPath);

    createHeadFile(fileTreeCompressOutPath, peerNum);
}


void LocalFs::loadDir(const fs::path& inPath, const fs::path& outPath){
    LOG_INFO("Loading directory: " + inPath.string() + " to: " + outPath.string());
    FileTree fileTree;
    fileTree.loadFromFile(inPath);
    LOG_INFO(fileTree.toString());
    for (const auto& [hashInt, fileInfo]: fileTree.get()){
        for (const auto& path: fileInfo._paths){
            const auto compressPath = createPath(inPath, "/", hashToHex(hashInt), ".7z");
            const auto decompressPath = createPath(outPath, "/", path.string());
            _blobs.decompress(compressPath, decompressPath);
        }
    }
    LOG_INFO("Loading complete");
}


void LocalFs::loadOneFile(const Blob& blob, const fs::path& outPath){
    const auto blobPath = blob.path();
    _blobs.decode(blobPath, 8U);
    const auto compressPath = createPath(blobPath, ".7z");
    if(fs::exists(compressPath))
        fs::remove(compressPath);
    LOG_ASSERT(fs::exists(blobPath), "Tried to copy file, but file doesn't exist:\n" + blobPath.string());
    fs::copy_file(blobPath, compressPath);
    _blobs.decompress(compressPath, outPath);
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
    fs::path fileTreePathDecompressIn = fileTreePath;
    fileTreePathDecompressIn += ".7z";
    fs::path fileTreePathDecompressOut = fileTreePath.parent_path();
    fileTreePathDecompressOut /= "fileTree.json";
    LOG_ASSERT(fs::exists(fileTreePath), "Tried to copy file, but file doesn't exist:\n" + fileTreePath.string());
    fs::copy(fileTreePath, fileTreePathDecompressIn, fs::copy_options::overwrite_existing); 
    LOG_INFO("fileTree name: " + fileTreePath.filename().string());
    _blobs.decompress(fileTreePathDecompressIn, fileTreePathDecompressOut);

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
        const auto decodePath = createPath(fileTreePath.parent_path(), "/", hashToHex(hashInt));
        for(const auto& p: _blobs.getShardPaths(decodePath))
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
        _blobs.encode(shardBase);
        for(auto& p: _blobs.getShardPaths(shardBase))
            _blobs.setAllChunks(p, ChunkStatus::Received);
    };

    for (const auto& [hashInt, fileInfo]: fileTree.get())
        doEncode(hashInt);

    {
        const auto fileTreeHash = hashFile(createPath(outPath, "/fileTree.json"));
        const auto fileTreeCompressPath = createPath(outPath, "/", hashToHex(fileTreeHash), ".7z");
        const auto fileTreeShardPath = createPath(outPath, "/", hashToHex(fileTreeHash), "_0");
        if(fs::exists(fileTreeShardPath)){
            LOG_USRMSG("Overwriting fileTree");
            fs::remove(fileTreeShardPath);
        }
        LOG_ASSERT(fs::exists(fileTreeCompressPath), "Tried to copy file, but file doesn't exist:\n" + fileTreeCompressPath.string());
        fs::copy_file(fileTreeCompressPath, fileTreeShardPath);
        _blobs.setAllChunks(fileTreeShardPath, ChunkStatus::Received);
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
    return (_blobs.hash(headFilePath) == 1U);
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
    const auto fileTreeBlobPath = createPath(syncFolder, "/.sib/blob/1/", fileTreeHash, "_0");
    return verifyFileTree(fileTreeBlobPath, fileTreePadding, shards);
}


uint64_t LocalFs::getHeadHash(const fs::path& syncFolder){
    const auto headFilePath = createPath(syncFolder, "/.sib/blob/1/1_0");
    LOG_ASSERT(fs::exists(headFilePath), "Could not find head file");
    const auto [hash, _unused1, _unused2] = readHeadFile(headFilePath);
    return hexToHash(hash);
}


void LocalFs::clean(const fs::path& syncFolder, const std::bitset<MAX_SHARDS> myShards){
    std::set<std::string> pathsToKeep;
    const auto headFilePath = createPath(syncFolder, "/.sib/blob/1/1_0");
    pathsToKeep.insert(headFilePath.filename().string());
    pathsToKeep.insert(createPath(headFilePath, "_chunks").filename().string());
    if(!fs::exists(headFilePath))
        LOG_ASSERT(false, "Cleaning and expected to have head file");
    const auto [fileTreeHash, fileTreePadding, peerNum] = readHeadFile(headFilePath);
    const auto fileTreePath = createPath(syncFolder, "/.sib/blob/1/", fileTreeHash, "_0");
    pathsToKeep.insert(fileTreePath.filename().string());
    pathsToKeep.insert(createPath(fileTreePath, "_chunks").filename().string());
    const auto blobPaths = getAllPathsInFileTree(fileTreePath, fileTreePadding);
    for(const auto& p : blobPaths){
        if(myShards[_blobs.shard(p)-1]){
            pathsToKeep.insert(p.filename().string());
            pathsToKeep.insert(createPath(p, "_chunks").filename().string());
        }
    }

    for (const auto& f : fs::directory_iterator(createPath(syncFolder, "/.sib/blob/1/"))) {
        const auto filenameStr = f.path().filename().string();
        if(pathsToKeep.find(filenameStr) == pathsToKeep.end())
            fs::remove(f.path());
    }

}


std::array<uint8_t, CHUNK_BYTES> LocalFs::loadChunk(const fs::path& path, const size_t chunkNum){
    return _blobs.loadChunk(path, chunkNum);
}


bool LocalFs::verifyFileTree(const fs::path& fileTreePath, const size_t fileTreePadding, const std::bitset<MAX_SHARDS> shards){
    if(!_blobs.shardFullyReceived(fileTreePath)){
        LOG_INFO("File tree not fully received");
        return false;
    }
    const auto paths = getAllPathsInFileTree(fileTreePath, fileTreePadding);
    for (const auto& p : paths){
        const auto shard = _blobs.shard(p);
        if(!shards[shard-1])
            continue;  // this peer should not store this shard anyways
        if(!_blobs.shardFullyReceived(p)){
            LOG_INFO("Blob shard not fully received: " + p.filename().string());
            //LOG_INFO(Chunker::printChunkData(p));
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


void testSaveAndLoadFile(){
    cout << "## SaveAndLoadFile\n";
    Log::erase();

    const auto testDir = cwd().append("test/");
    const auto testFile = cwd().append("test/test.txt");
    
    fs::remove_all(testDir);
    fs::create_directories(testDir);
    const std::vector<uint8_t> dataIn = {1,2,3,4,5};
    saveBytesToFile(dataIn, testFile, 0U);
    const auto dataOut = loadFileAsBytes(testFile);
    const std::vector<uint8_t> dataModify = {6,7};
    saveBytesToFile(dataModify, testFile, 2U);
    const std::vector<uint8_t> dataExpect = {1,2,6,7,5};
    const auto dataOutModify = loadFileAsBytes(testFile);

    LOG_INFO("Expected data" + pprintContainerBytes(dataExpect));
    LOG_INFO("Actual data" + pprintContainerBytes(dataOutModify));

    LOG_ASSERT(dataExpect.size() == dataOutModify.size(), "Loaded data different size than saved");
    for (int i = 0; i < dataExpect.size(); i++)
        LOG_ASSERT(dataExpect[i] == dataOutModify[i], "Loaded data different contents than saved");

    fs::remove_all(testDir);
    cout << "Test passed\n";
}


void testLocalFs(){
    cout << "\n### testLocalFs\n";
    testSaveAndLoadFile();
    testSaveAndLoadDir();
}

