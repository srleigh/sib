#pragma once

#include "iReedSolomon.hpp"
#include "chunker.hpp"
#include <filesystem>
#include <memory>
#include <vector>

namespace fs = std::filesystem;

class Blob{
  public:
    Blob();

    Blob(const fs::path& path);

    Blob(const fs::path& syncFolder, uint32_t accoutNum, uint64_t hash, uint8_t shard);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    std::vector<fs::path> encode(size_t shards = 8U);

    /** Find local shards of the given file and decode it
     *
     * Padding is added before encoding, and the amount of padding is stored in the file tree.  If the file tree is not
     * available, then no padding will be removed after decoding.
     */
    void decode(size_t shards = 8U, ssize_t padding = -1) const;

    /** Compress a file using 7z */
    void compress(const fs::path& fromPath);

    /** Decompress a file using 7z */
    void decompress(const fs::path& toPath);

    void saveChunk(const std::vector<uint8_t>& data, size_t chunkNum, uint64_t totalLen);

    std::vector<fs::path> getShardPaths();

    uint8_t shard() const;

    uint64_t hash() const;

    void removeChunkFile();

    void setAllChunks(ChunkStatus status);

    void setChunkFileBit(ChunkStatus status, size_t chunkNum, uint64_t bytes);

    Chunk loadChunk(uint32_t chunkNum);

    ssize_t getNumChunks();

    fs::path path() const { return _path; }

    bool shardFullyReceived();

    Blob baseBlob() const;

  private:
    void tryInitEncoder();

    void confirmBlobFileOpen();

    void closeBlobFile();

    fs::path _path;   

    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    static std::unique_ptr<iReedSolomon> _pRSEncoder;

    Chunker _chunker;

    std::fstream _blobFile;
};


void testBlob();

