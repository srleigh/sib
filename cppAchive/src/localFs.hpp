#pragma once

#include "blob.hpp"
#include "blobs.hpp"
#include "fileTree.hpp"
#include "peerId.hpp"
#include "udpPayloads.hpp"

#include <filesystem>
#include <cstdint>
#include <vector>
#include <bitset>

namespace fs = std::filesystem;

using PathChunkPeer = std::tuple<fs::path, size_t, uint32_t>;

/** Manage local file system */
class LocalFs{
  public:
    void beginDownload();

    void processNewChunks(const std::vector<UdpPayloadChunk>& receivedChunks, const fs::path& syncFolder);

    PathChunkPeer getNextDownload(const fs::path& syncFolder, const std::bitset<8U> myShards);

    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const fs::path& inPath, const fs::path& outPath, uint32_t peerNum);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const fs::path& inPath, const fs::path& outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const fs::path& inPath, const fs::path& outPath);

    std::vector<fs::path> uploadDir(const fs::path& inPath, const fs::path& outPath, uint32_t peerNum);

    /** Find filetree with matching hash and verify all files recursively are stored */
    bool verify(const fs::path& syncFolder, uint64_t fileTreehash, std::bitset<MAX_SHARDS> shards);
    
    uint64_t getHeadHash(const fs::path& syncFolder);

    void clean(const fs::path& syncFolder, const std::bitset<MAX_SHARDS> myShards);

    std::array<uint8_t, CHUNK_BYTES> loadChunk(const fs::path& path, size_t chunkNum);

  private:
    FileTree getFileTree(const fs::path& fileTreePath, size_t fileTreePadding);

    bool verifyFileTree(const fs::path& fileTreePath, size_t fileTreePadding, std::bitset<MAX_SHARDS> shards = std::bitset<MAX_SHARDS>{"11111111"});

    /** Decode, decompress, and copy blob to outPath */
    void loadOneFile(const Blob& blob, const fs::path& outPath);

    std::vector<fs::path> getAllPathsInFileTree(const fs::path& fileTreePath, size_t fileTreePadding);

    /** Returns hash of fileTree, and padding of fileTree */
    std::tuple<std::string, size_t, uint32_t> readHeadFile(const fs::path& headFilePath);

    void createHeadFile(const fs::path& fileTreeCompressOutPath, uint32_t peerNum);

    bool isHeadFile(const fs::path& headFilePath);

    bool getHeadFile(const fs::path& searchPath, fs::path& headFilePath);

    PathChunkPeer processNewHeadFile(const fs::path& headFilePath);

    enum class DownloadingState: uint16_t {
        None = 0U,
        RequestHead = 1U,
        WaitForHead = 2U,
        RequestFileTree = 3U,
        WaitForFileTree = 4U,
        RequestBlobInitialChunks = 5U,
        RequestBlobs = 6U
    };

    bool _downloadAllShards = false;

    size_t _downloadBlobIdx;

    size_t _downloadBlobChunkNum;

    std::vector<fs::path> _downloadShards;

    DownloadingState _nextDownloadHash = DownloadingState::None;

    Blobs _blobs;
};


void testLocalFs();

