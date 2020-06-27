#pragma once

#include "log.hpp"

#include <filesystem>
#include <vector>
#include <iterator>
#include <fstream>
#include <iostream>


inline std::vector<uint8_t> loadFileAsBytes(std::filesystem::path p){
    const size_t length = std::filesystem::file_size(p);
    std::ifstream f{p.string(), std::ios::binary};
    if (!f)
        LOG_ASSERT(false, "Can't open file: " + p.string());
    std::vector<uint8_t> out(length);
    f.read(reinterpret_cast<char*>(&out[0]), out.size());
    return out;
}


inline void saveBytesToFile(std::vector<uint8_t> data, std::filesystem::path p, const size_t offset = 0){
    std::ofstream myFile(p.string(), std::ios::binary);
    myFile.seekp(offset);
    for(const uint8_t element : data)
        myFile << element;
}


inline uint8_t filePadding(std::filesystem::path p, const size_t dataLength = 127U){
    const auto data = loadFileAsBytes(p);
    const uint8_t out = dataLength - (data.size() % dataLength);
    if (out == dataLength)
        return 0U;
    return out;
}


inline bool fileCompare(std::filesystem::path p1, std::filesystem::path p2){
    const auto data1 = loadFileAsBytes(p1);
    const auto data2 = loadFileAsBytes(p2);
    return ((data1.size() == data2.size()) && (data1 == data2));
}
