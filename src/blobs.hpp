#pragma once

#include "blob.hpp"
#include <unordered_map>
#include <string>
#include <filesystem>
        
namespace fs = std::filesystem;

class Blobs{
  public:
    Blobs();
      
    uint8_t shard(const fs::path& path);

    bool shardFullyReceived(const fs::path& path);

    void compress(const fs::path& path, const fs::path& fromPath);

    void decompress(const fs::path& path, const fs::path& toPath);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    std::vector<fs::path> encode(const fs::path& path, size_t shards = 8U);

    /** Find local shards of the given file and decode it
     *
     * Padding is added before encoding, and the amount of padding is stored in the file tree.  If the file tree is not
     * available, then no padding will be removed after decoding.
     */
    void decode(const fs::path& path, const size_t shards = 8U, const ssize_t padding = -1);

    void setAllChunks(const fs::path& path, ChunkStatus status);

    std::vector<fs::path> getShardPaths(const fs::path& path);

    uint64_t hash(const fs::path& path);

    ssize_t getNumChunks(const fs::path& path);

    void saveChunk(const fs::path& path, const std::vector<uint8_t>& data,
            size_t chunkNum, uint64_t totalLen);

    std::array<uint8_t, CHUNK_BYTES> loadChunk(const fs::path& path, int chunkNum);

  private:
    void closeAllBlobFiles();

    void addIfMissing(const fs::path& path);

    void tryInitEncoder();
    
    std::unordered_map<std::string, Blob> _blobs;

    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    static std::unique_ptr<iReedSolomon> _pRSEncoder;
};


void testBlobs();
