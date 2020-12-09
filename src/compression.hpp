#pragma once

#include <filesystem>

namespace fs = std::filesystem;

class Compression{
  public:
    static void compress(const fs::path& from, const fs::path& to);

    static void decompress(const fs::path& from, const fs::path& to);
  private:
    static void compress7z(const fs::path& from, const fs::path& to);

    static void decompress7z(const fs::path& from, const fs::path& to);

    static void compressL4z(const fs::path& from, const fs::path& to);

    static void decompressL4z(const fs::path& from, const fs::path& to);

    /** High compression */
    static void compressL4zHC(const fs::path& from, const fs::path& to);

    static void decompressL4zHC(const fs::path& from, const fs::path& to);
};

