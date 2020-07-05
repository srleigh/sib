#pragma once

#include <filesystem>
#include <map>
#include <string>
#include <cstdint>


struct FileInfo{
    FileInfo() = default;
    FileInfo(const std::filesystem::path path, const uint8_t padding): _path{path}, _padding{padding}{}

    std::filesystem::path _path;  // full path to the file
    uint8_t _padding;             // how much padding is required to the file to reach 255 block sizes
};

// hash, full path
using FTMap = std::map<size_t, FileInfo>;


class FileTree{
  public:
      FileTree() = default;
      FileTree(const std::filesystem::path dirPath);

      /** Get a hash and path to each file in the given path */
      void build(const std::filesystem::path dirPath);

      FTMap get() const;

      void setPadding(size_t hash, uint8_t padding);

      std::string toString() const;

      /** Writes the file tree to a file named 1.json
       *
       * This name is also a valid hash number, so we can send it as any other shard
       */
      void writeToFile(const std::filesystem::path basePath, const std::filesystem::path outPath);

      void loadFromFile(const std::filesystem::path inPath);
        
      /** Compare that two directories are the same */
      bool compare(const FileTree& other, std::filesystem::path basePathMine, std::filesystem::path basePathOther) const;

  private:
      FTMap _fTMap;
};


