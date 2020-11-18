#pragma once

#include "iReedSolomon.hpp"
#include "chunker.hpp"

#include <filesystem>
#include <memory>
#include <vector>


class Blob{
  public:
    Blob();

    Blob(const std::filesystem::path& path);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    std::vector<std::filesystem::path> encode(size_t shards = 8U);

    /** Find local shards of the given file and decode it
     *
     * Padding is added before encoding, and the amount of padding is stored in the file tree.  If the file tree is not
     * available, then no padding will be removed after decoding.
     */
    void decode(size_t shards = 8U, ssize_t padding = -1) const;

    /** Compress a file using 7z */
    void compress(const std::filesystem::path& fromPath);

    /** Decompress a file using 7z */
    void decompress(const std::filesystem::path& toPath);

    std::vector<std::filesystem::path> getShardPaths();

    uint8_t shard() const;

    uint64_t hash() const;

    void removeChunkFile();

    void setChunkFileBit(ChunkStatus status, size_t chunkNum, uint64_t bytes);

    std::pair<ssize_t, Chunk> getChunkToSend();

    Chunk getChunk(uint32_t chunkNum);

    size_t getNumChunks() const;

    std::filesystem::path path() const { return _path; }

    bool allShardsFullyReceived();

    bool allShardsFullySent();

    Blob baseBlob() const;

  private:
    std::filesystem::path _path;   

    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    static std::unique_ptr<iReedSolomon> _pRSEncoder;
};


void testBlob();

