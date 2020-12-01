#pragma once

#include "blob.hpp"
#include "fileTree.hpp"

#include <filesystem>
#include <cstdint>
#include <vector>

namespace fs = std::filesystem;

using FileList = std::vector<fs::path>;

/** Manage local file system */
class LocalFs{
  public:

    LocalFs();

    void beginDownload();

    std::vector<Blob> cycle(const std::vector<Blob>& receivedFiles, const fs::path& syncFolder);

    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const fs::path& inPath, const fs::path& outPath, uint32_t peerNum);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const fs::path& inPath, const fs::path& outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const fs::path& inPath, const fs::path& outPath);

    /** Decode, decompress, and copy blob to outPath */
    void loadOneFile(const Blob& blob, const fs::path& outPath);

    FileTree getFileTree(const fs::path& fileTreePath, size_t fileTreePadding);

    FileList getAllPathsInFileTree(const fs::path& fileTreePath, size_t fileTreePadding);

    std::vector<fs::path> uploadDir(const fs::path& inPath, const fs::path& outPath, uint32_t peerNum);

    bool getHeadFile(const fs::path& searchPath, fs::path& headFilePath);

    bool isHeadFile(const fs::path& headFilePath);

    void createHeadFile(const fs::path& fileTreeCompressOutPath, uint32_t peerNum);

    /** Returns hash of fileTree, and padding of fileTree */
    std::tuple<std::string, size_t, uint32_t> readHeadFile(const fs::path& headFilePath);

  private:

    void processNewHeadFile(const fs::path& headFilePath, std::vector<Blob>& toDownload);

    std::string _nextDownloadHash;
};


void testController();

