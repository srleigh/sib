#pragma once

#include <filesystem>
#include <memory>
#include "iReedSolomon.hpp"

namespace fs = std::filesystem;

class Controller{
  public:
    Controller();

    // Compress a file using 7z
    void compressFile(const fs::path fPath, const fs::path outPath);

    // Decompress a file using 7z
    void decompressFile(const fs::path fPath, const fs::path outPath);

    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const fs::path inPath, const fs::path outPath);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const fs::path inPath, const fs::path outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const fs::path inPath, const fs::path outPath);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    void rSEncode(const fs::path inPath, size_t shards = 8U);

    void rSDecode(const fs::path inPath, size_t shards = 8U);

  private:
    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    std::unique_ptr<iReedSolomon> _pRSEncoder;
};


void testController();

