#pragma once

#include <filesystem>
#include <map>

using namespace std;
namespace fs = filesystem;

// hash, full path
using FTMap = map<size_t, fs::path>;

class FileTree{
  public:
      FileTree() = default;
      FileTree(const fs::path dirPath);

      /** Get a hash and path to each file in the given path */
      void build(const fs::path dirPath);

      FTMap get() const;

      void print() const;

      void writeToFile(const fs::path basePath, const fs::path outPath);

      void loadFromFile(const fs::path inPath);

      bool compare(const FileTree& other, fs::path basePathMine, fs::path basePathOther) const;

  private:
      FTMap _fTMap;
};
