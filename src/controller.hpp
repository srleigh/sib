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

    // Compress all files in a directory to the outPath
    void saveDir(const fs::path inPath, const fs::path outPath);

    // Decompress all compressed files from inPath to outPath
    void loadDir(const fs::path inPath, const fs::path outPath);

    // Compare that contents to two directories are equal
    bool dirEqual(const fs::path inPath, const fs::path outPath);

  private:
    std::unique_ptr<iReedSolomon> _pRSEncoder;
};


void testSaveAndLoadDir();

void testController();


