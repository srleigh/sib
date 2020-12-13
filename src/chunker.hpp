#pragma once

#include <filesystem>
#include <cstdint>
#include <array>
#include <utility>
#include <fstream>

namespace fs = std::filesystem;

constexpr size_t CHUNK_BYTES = 400U;  // amount of file data sent in udp message

enum class ChunkStatus: uint8_t{
    None = 0U,
    Received = 1U
};

using Chunk = std::array<uint8_t, CHUNK_BYTES>;

/**  Maintain file chunks */
class Chunker{
  public:
    void setAllChunks(const fs::path& p, ChunkStatus status);

    void setChunkFileBit(const fs::path& p, const ChunkStatus status,
            size_t chunkNum, uint64_t bytes);

    Chunk loadChunk(const fs::path& p, uint32_t chunkNum);

    ssize_t getNumChunks(const fs::path& p);

    void removeChunkFile(const fs::path& p);

    bool allShardsFullyStatus(const fs::path& p, const ChunkStatus status);

    bool everyChunkStatus(const fs::path& p, const ChunkStatus status);

    std::string printChunkData(const fs::path& p);

  private:
    fs::path chunkPath(const fs::path& p);

    bool hasChunkFile(const fs::path& p);

    void initChunkFile(const fs::path& p, size_t bytes = 0U);

    void confirmChunkFileOpen(const fs::path& p);

    void flushChunkFile();

    void closeChunkFile();

    std::fstream _chunkFile;
};

