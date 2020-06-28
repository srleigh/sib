#pragma once


#include <filesystem>
#include <cstdint>
#include <array>
#include <utility>

constexpr size_t CHUNK_BYTES = 400U;

using Chunk = std::array<uint8_t, CHUNK_BYTES>;

/**  Maintain file chunks */
class Chunker{
  public:
    bool hasChunkFile(const std::filesystem::path& p);

    void initChunkFile(const std::filesystem::path& p, size_t bytes = 0U);

    void setChunkFileBit(const std::filesystem::path& p, uint8_t val, size_t chunkNum, uint64_t bytes);

    std::pair<ssize_t, Chunk> getChunkToSend(const std::filesystem::path& p);

    std::string printChunkData(const std::filesystem::path& p);
};
