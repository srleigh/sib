#pragma once

#include "iReedSolomon.hpp"
#include "peer.hpp"

#include <filesystem>
#include <memory>
#include <cstdint>


class Controller{
  public:
    Controller();

    Controller(const std::filesystem::path& receiveFolder, const PeerId& myPeerId);

    // Compress a file using 7z
    void compressFile(const std::filesystem::path& fPath, const std::filesystem::path outPath);

    // Decompress a file using 7z
    void decompressFile(const std::filesystem::path& fPath, const std::filesystem::path outPath);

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

    void rSDecode(const std::filesystem::path& inPath, size_t shards = MAX_SHARDS);

    /** Send a shard to a peer */
    void sendShard(const std::filesystem::path& p);

    /** Receive a shard from a peer */
    void receiveShard(const std::filesystem::path& p);

    void cycle(unsigned int cycles);

    void addPeerId(const PeerId& peerId){ _peer.addPeerId(peerId); }

    void cleanChunks(){ _peer.cleanChunks(); }

  private:
    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    std::unique_ptr<iReedSolomon> _pRSEncoder;
   
    Peer _peer; 
};


void testController();

