#pragma once

#include "log.hpp"

#include <filesystem>
#include <vector>
#include <iterator>
#include <fstream>
#include <iostream>


inline std::vector<uint8_t> loadFileAsBytes(std::filesystem::path p){
    std::ifstream f{p.string(), std::ios::binary};
    if (!f)
        LOG_ASSERT(false, "Can't open file: " + p.string());

    f.seekg (0, f.end);
    const size_t length = f.tellg();
    f.seekg (0, f.beg);
    LOG_DBG(length);

    std::vector<uint8_t> out(length);
    f.read(reinterpret_cast<char*>(&out[0]), out.size());
    return out;
}


inline void saveBytesToFile(std::vector<uint8_t> data, std::filesystem::path p){
    std::ofstream myFile(p.string(), std::ios::binary);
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
