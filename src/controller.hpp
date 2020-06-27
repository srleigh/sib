#pragma once

#include "iReedSolomon.hpp"

#include <filesystem>
#include <memory>
#include <cstdint>

class Controller{
  public:
    Controller();

    // Compress a file using 7z
    void compressFile(const std::filesystem::path fPath, const std::filesystem::path outPath);

    // Decompress a file using 7z
    void decompressFile(const std::filesystem::path fPath, const std::filesystem::path outPath);

    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const std::filesystem::path inPath, const std::filesystem::path outPath);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const std::filesystem::path inPath, const std::filesystem::path outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const std::filesystem::path inPath, const std::filesystem::path outPath);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    void rSEncode(const std::filesystem::path inPath, size_t shards = 8U);

    void rSDecode(const std::filesystem::path inPath, size_t shards = 8U);

  private:
    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    std::unique_ptr<iReedSolomon> _pRSEncoder;
};


void testController();

