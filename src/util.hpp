#pragma once

#include <filesystem>
#include <vector>
#include <iterator>
#include <fstream>

inline std::vector<uint8_t> loadFileAsBytes(std::filesystem::path p){
    std::ifstream f(p.string(), std::ios::binary);
    std::istream_iterator<uint8_t> start(f);
    std::istream_iterator<uint8_t> end;
    std::vector<uint8_t> out(start,end);
    return out;
}

inline void saveBytesToFile(std::vector<uint8_t> data, std::filesystem::path p){
    std::ofstream myFile;
    myFile.open(p.string());
    for(const uint8_t element : data)
        myFile << element;
    myFile.close();
}

inline uint8_t filePadding(std::filesystem::path p, const size_t blockSize = 255U){
    const auto data = loadFileAsBytes(p);
    return data.size() % blockSize;
}
