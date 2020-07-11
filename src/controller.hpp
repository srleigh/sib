#pragma once

#include "iReedSolomon.hpp"

#include <filesystem>
#include <memory>
#include <cstdint>
#include <vector>

using FileList = std::vector<std::filesystem::path>;

class Controller{
  public:

    Controller();

    Controller(const std::filesystem::path& receiveFolder);

    void beginDownload();

    FileList cycle(const FileList& receivedFiles);

    /** Compress a file using 7z */
    void compressFile(const std::filesystem::path& fPath, const std::filesystem::path& outPath);

    /** Decompress a file using 7z */
    void decompressFile(const std::filesystem::path& fPath, const std::filesystem::path& outPath);


    /** Compress all files in a directory to the outPath
     *
     * Will also save file names and hashes into a json file there
     */
    void saveDir(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Decompress all compressed files from inPath to outPath */
    void loadDir(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** Compare that contents to two directories are equal */
    bool dirEqual(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    void loadOneFile(const std::filesystem::path& inPath, const std::filesystem::path outPath);

    /** RS encode a file into blocks
     *
     * Split each block into roughly equal sized shards
     */
    FileList rSEncode(const std::filesystem::path& inPath, size_t shards = 8U);

    /** Find local shards of the given file and decode it
     *
     * Padding is added before encoding, and the amount of padding is stored in the file tree.  If the file tree is not
     * available, then no padding will be removed after decoding.
     */
    void rSDecode(const std::filesystem::path& inPath, size_t shards = 8U, ssize_t padding = -1);

    FileList getAnyFilesToDownload();

    FileList getAnyFilesToUpload();
    
    FileList getAllPathsInFileTree(const std::filesystem::path& fileTreePath, size_t fileTreePadding);

//    void downloadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath);

    void uploadDir(const std::filesystem::path& inPath, const std::filesystem::path& outPath);

    bool getHeadFile(const std::filesystem::path& searchPath, std::filesystem::path& headFilePath);

    bool isHeadFile(const std::filesystem::path& headFilePath);

    void createHeadFile(const std::filesystem::path& fileTreeCompressOutPath);

    /** Returns hash of fileTree, and padding of fileTree */
    std::pair<std::string, size_t> readHeadFile(const std::filesystem::path& headFilePath);

  private:
    /** Pointer to a Reed-Solomon encoder.
     * 
     * Pointer to interface to make it easy to switch to other encoders.
     */
    std::unique_ptr<iReedSolomon> _pRSEncoder;

    FileList _filesToUpload;

    FileList _filesToDownload;

    std::string _nextDownloadHash;
};


void testController();

