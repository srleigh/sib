#pragma once

#include <filesystem>
#include <cstdint>
#include <array>
#include <utility>


constexpr size_t CHUNK_BYTES = 400U;  // amount of file data sent in udp message

enum class ChunkStatus: uint8_t{
    None = 0U,
    Received = 1U,
    Sent = 1U << 1
};

using Chunk = std::array<uint8_t, CHUNK_BYTES>;

/**  Maintain file chunks */
class Chunker{
  public:
    bool hasChunkFile(const std::filesystem::path& p);

    void initChunkFile(const std::filesystem::path& p, size_t bytes = 0U);

    void setChunkFileBit(const std::filesystem::path& p, const ChunkStatus status, size_t chunkNum, uint64_t bytes);

    std::pair<ssize_t, Chunk> getChunkToSend(const std::filesystem::path& p);

    std::string printChunkData(const std::filesystem::path& p);

    std::filesystem::path chunkPath(const std::filesystem::path& p);

    void removeChunkFile(const std::filesystem::path& p);

    bool isFullyReceived(const std::filesystem::path& p);

    bool allShardsFullyReceived(const std::filesystem::path& p);
};

