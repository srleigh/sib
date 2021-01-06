#include "compression.hpp"
#include "log.hpp"
#include "fileUtil.hpp"
#include "lz4.h"
#include "lz4hc.h"

#include <vector>


void Compression::compress(const fs::path& from, const fs::path& to){
    LOG_INFO("Compressing " + from.filename().string() + " to " + to.filename().string());
    fs::create_directories(to.parent_path());
    //Compression::compress7z(from, to);
    //Compression::compressL4z(from, to);
    Compression::compressL4zHC(from, to);
}


void Compression::decompress(const fs::path& from, const fs::path& to){
    LOG_INFO("Decompressing " + from.filename().string() + " to " + to.filename().string());
    const auto temp = createPath(from, ".decompressTemp");
    if(fs::exists(temp))
        fs::remove(temp);
    //Compression::decompress7z(from, temp);
    Compression::decompressL4z(from, temp);
    fs::create_directories(to.parent_path());
    if(fs::exists(to))
        fs::remove(to);
    fs::copy(temp, to);
    fs::remove(temp);
}


void Compression::compress7z(const fs::path& from, const fs::path& to){
    std::string command = "7z a " + to.string() + " " + from.string() + " > nul";
    const int ret = system(command.c_str());
    LOG_ASSERT(ret == 0, "Compression error");
}


void Compression::decompress7z(const fs::path& from, const fs::path& to){
    std::string command = "7z e " + from.string() + " -so > " + to.string();
    const int ret = system(command.c_str());
    LOG_ASSERT(ret == 0, "Decompression error");
}


void Compression::compressL4z(const fs::path& from, const fs::path& to){
    const auto fromData = loadFileAsBytes(from);
    const size_t fromSize = fromData.size();
    const char* fromDataRaw = reinterpret_cast<const char*>(fromData.data());
    const size_t maxToSize = LZ4_compressBound(fromSize);
    std::vector<uint8_t> toData(maxToSize);
    char* toDataRaw = reinterpret_cast<char*>(toData.data());
    const int toBytesWritten = LZ4_compress_default(fromDataRaw, toDataRaw, fromSize, maxToSize);
    LOG_ASSERT(toBytesWritten > 0, "Compression error.  L4z Error code: " + std::to_string(toBytesWritten));
    toData.resize(toBytesWritten);
    saveBytesToFile(toData, to);
    fs::rename(to, createPath(to,".7z"));
}


void Compression::decompressL4z(const fs::path& from, const fs::path& to){
    const auto fromData = loadFileAsBytes(from);
    const size_t fromSize = fromData.size();
    const char* fromDataRaw = reinterpret_cast<const char*>(fromData.data());
    const size_t maxToSize = 1024 * 1024 * 100;  // 100MB
    std::vector<uint8_t> toData(maxToSize);
    char* toDataRaw = reinterpret_cast<char*>(toData.data());
    const int toBytesWritten = LZ4_decompress_safe(fromDataRaw, toDataRaw, fromSize, maxToSize);
    LOG_ASSERT(toBytesWritten > 0, "Compression error.  L4z Error code: " + std::to_string(toBytesWritten));
    toData.resize(toBytesWritten);
    saveBytesToFile(toData, to);
}


void Compression::compressL4zHC(const fs::path& from, const fs::path& to){
    const auto fromData = loadFileAsBytes(from);
    const size_t fromSize = fromData.size();
    const char* fromDataRaw = reinterpret_cast<const char*>(fromData.data());
    const size_t maxToSize = LZ4_compressBound(fromSize);
    std::vector<uint8_t> toData(maxToSize);
    char* toDataRaw = reinterpret_cast<char*>(toData.data());
    constexpr int compressionLevel = LZ4HC_CLEVEL_MAX;
    const int toBytesWritten = LZ4_compress_HC(fromDataRaw, toDataRaw, fromSize, maxToSize, compressionLevel);
    LOG_ASSERT(toBytesWritten > 0, "Compression error.  L4z Error code: " + std::to_string(toBytesWritten));
    toData.resize(toBytesWritten);
    saveBytesToFile(toData, to);
    fs::rename(to, createPath(to,".7z"));
}


void Compression::decompressL4zHC(const fs::path& from, const fs::path& to){
    Compression::decompressL4z(from, to);
}
