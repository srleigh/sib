#include "compression.hpp"
#include "log.hpp"
#include "fileUtil.hpp"

void Compression::compress(const fs::path& from, const fs::path& to){
    LOG_INFO("Compressing " + from.filename().string() + " to " + to.filename().string());
    fs::create_directories(to.parent_path());
    const auto temp = createPath(to, ".compressTemp");
    if(fs::exists(temp))
        fs::remove(temp);
    fs::copy(from, temp);
    std::string command = "7z a " + to.string() + " " + from.string() + " > nul";
    fs::remove(temp);
    const int ret = system(command.c_str());
    LOG_ASSERT(ret == 0, "Compression error");
}

void Compression::decompress(const fs::path& from, const fs::path& to){
    LOG_INFO("Decompressing " + from.filename().string() + " to " + to.filename().string());
    const auto temp = createPath(from, ".decompressTemp");
    if(fs::exists(temp))
        fs::remove(temp);
    std::string command = "7z e " + from.string() + " -so > " + temp.string();
    const int ret = system(command.c_str());
    LOG_ASSERT(ret == 0, "Decompression error");
    fs::create_directories(to.parent_path());
    if(fs::exists(to))
        fs::remove(to);
    fs::copy(temp, to);
    fs::remove(temp);
}

