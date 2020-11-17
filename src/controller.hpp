#pragma once

#include "blob.hpp"
#include "fileTree.hpp"

#include <filesystem>
#include <cstdint>
#include <vector>

using FileList = std::vector<std::filesystem::path>;

/** Manage local file system */
class Controller{
  public:

    Controller();

    Controller(const std::filesystem::path& syncFolder);

    void beginDownload();

    std::vector<Blob> cycle(const std::vector<Blob>& receivedFiles);

    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Decode, decompress, and copy blob to outPath */
    void loadOneFile(const Blob& blob, const std::filesystem::path outPath);

    FileList getAnyFilesToDownload();

    FileList getAnyFilesToUpload();
    
    FileTree getFileTree(const std::filesystem::path& fileTreePath, size_t fileTreePadding);

    FileList getAllPathsInFileTree(const std::filesystem::path& fileTreePath, size_t fileTreePadding);

    void uploadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath);

    bool getHeadFile(const std::filesystem::path& searchPath, std::filesystem::path& headFilePath);

    bool isHeadFile(const std::filesystem::path& headFilePath);

    void createHeadFile(const std::filesystem::path& fileTreeCompressOutPath);

    /** Returns hash of fileTree, and padding of fileTree */
    std::pair<std::string, size_t> readHeadFile(const std::filesystem::path& headFilePath);

  private:

void processNewHeadFile(const std::filesystem::path& headFilePath, std::vector<Blob>& toDownload);

    FileList _filesToUpload;

    FileList _filesToDownload;

    std::string _nextDownloadHash;

    std::filesystem::path _syncFolder;
};


void testController();

