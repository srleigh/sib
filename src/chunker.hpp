#pragma once

#include <filesystem>
#include <cstdint>
#include <array>
#include <utility>


constexpr size_t CHUNK_BYTES = 400U;  // amount of file data sent in udp message

enum class ChunkStatus: uint8_t{
    None = 0U,
    Received = 1U,
    Sent = 1U << 1  // todo remove this
};

using Chunk = std::array<uint8_t, CHUNK_BYTES>;

/**  Maintain file chunks */
class Chunker{
  public:
    static void setChunkFileBit(const std::filesystem::path& p, const ChunkStatus status, size_t chunkNum, uint64_t bytes);

    static std::pair<ssize_t, Chunk> getChunkToSend(const std::filesystem::path& p);

    static Chunk getChunk(const std::filesystem::path& p, uint32_t chunkNum);

    static size_t getNumChunks(const std::filesystem::path& p);

    static std::string printChunkData(const std::filesystem::path& p);

    static std::filesystem::path chunkPath(const std::filesystem::path& p);

    static void removeChunkFile(const std::filesystem::path& p);

    static bool allShardsFullyStatus(const std::filesystem::path& p, const ChunkStatus status);

  private:
    static bool everyChunkStatus(const std::filesystem::path& p, const ChunkStatus status);

    static bool hasChunkFile(const std::filesystem::path& p);

    static void initChunkFile(const std::filesystem::path& p, size_t bytes = 0U);

};

