#pragma once

#include "iReedSolomon.hpp"
#include "peer.hpp"

#include <filesystem>
#include <memory>
#include <cstdint>
#include <atomic>
#include <thread>


class Controller{
  public:
    Controller();

    Controller(const std::filesystem::path& receiveFolder, const PeerId& myPeerId);

    /** Compress a file using 7z */
    void compressFile(const std::filesystem::path& fPath, const std::filesystem::path& outPath);

    /** Decompress a file using 7z */
    void decompressFile(const std::filesystem::path& fPath, const std::filesystem::path& outPath);


    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    void rSEncode(const std::filesystem::path& inPath, size_t shards = MAX_SHARDS);

    /** Find local shards of the given file and decode it
     *
     * Padding is added before encoding, and the amount of padding is stored in the file tree.  If the file tree is not
     * available, then no padding will be removed after decoding.
     */
    void rSDecode(const std::filesystem::path& inPath, size_t shards = MAX_SHARDS, ssize_t padding = -1);

    /** Send a shard to a peer */
    void sendShard(const std::filesystem::path& p);

    void sendFile(const std::filesystem::path& p);

    /** Request a shard from a peer
     *
     *  Will look at last number of path to find shardNum, and query peer that should store those shards
     **/
    void requestShard(const std::filesystem::path& p);

    void requestFile(const std::filesystem::path& p);

    void cycle(unsigned int cycles = 1U);

    void cycleNonBlocking();

    /** Will also stop all other non-blocking cycling Controllers */
    void join();

    void addPeerId(const PeerId& peerId){ _peer.addPeerId(peerId); }

    void cleanChunks(){ _peer.cleanChunks(); }

    void downloadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath);

    void uploadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath);


  private:
    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    std::unique_ptr<iReedSolomon> _pRSEncoder;
   
    Peer _peer; 

    static std::atomic<bool> _shouldCycleThreaded;

    std::thread _myThread;

    void createHeadFile(const std::filesystem::path& fileTreeCompressOutPath);

    std::pair<std::string, size_t> readHeadFile(const std::filesystem::path& headFilePath);
};


void testController();

