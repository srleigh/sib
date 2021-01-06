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

    void closeBlobFile();

  private:
    void confirmBlobFileOpen();

    fs::path _path;   

    Chunker _chunker;

    std::fstream _blobFile;
};


void testBlob();

