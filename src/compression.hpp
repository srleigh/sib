#pragma once

#include <filesystem>

namespace fs = std::filesystem;

class Compression{
  public:
      static void compress(const fs::path& from, const fs::path& to);

      static void decompress(const fs::path& from, const fs::path& to);
};

