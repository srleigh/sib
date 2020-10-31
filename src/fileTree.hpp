#pragma once

#include <filesystem>
#include <map>
#include <string>
#include <cstdint>
#include <vector>


struct FileInfo{
    FileInfo() = default;
    FileInfo(const std::filesystem::path path, const uint8_t padding): _padding{padding}{
        _paths.push_back(path); 
    }

    std::vector<std::filesystem::path> _paths;  // full paths to all files with this hash
    uint8_t _padding;  // how much padding is required to the file to reach 255 block sizes
};

// hash, full path
using FTMap = std::map<size_t, FileInfo>;


/** Encodes and processes a file tree
 *
 * Info encoded:
 *   - relative paths
 *   - file names
 *   - hashes of file contents
 *
 * Can be used with file contents to rebuild a file tree.
 * Can also be used to compare two directories.
 * */
class FileTree{
  public:
      FileTree() = default;
      FileTree(const std::filesystem::path dirPath);

      /** Get a hash and path to each file in the given path */
      void build(const std::filesystem::path dirPath);

      FTMap get() const;

      void setPadding(size_t hash, uint8_t padding);

      std::string toString() const;

      void writeToFile(const std::filesystem::path basePath, const std::filesystem::path outPath);

      /** Read a file tree from json file
       *
       * @return true if success
       */
      bool loadFromFile(const std::filesystem::path inPath);
        
      /** Compare that two directories are the same */
      bool compare(const FileTree& other, std::filesystem::path basePathMine, std::filesystem::path basePathOther) const;

  private:
      FTMap _fTMap;
};


