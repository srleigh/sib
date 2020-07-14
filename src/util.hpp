#pragma once

#include "log.hpp"
#include "hash.hpp"

#include <filesystem>
#include <vector>
#include <iterator>
#include <fstream>
#include <iostream>
#include <cstdint>


template<typename T>
inline std::string pprintContainerBytes(const T& container){
    const auto padded = [](std::string s) -> std::string{
        std::string padding = std::string(3 - s.size(), ' ');
        return padding + s;
    }; 
    std::string out;
    size_t i = 0U; 
    for (const auto& ele : container){
        if (i%20 == 0)
            out += "\n" + padded(std::to_string(i)) + ": ";

        out += " " + padded(std::to_string(static_cast<unsigned int>(ele)));
        i++;
    }
    return out;
}


inline std::vector<uint8_t> loadFileAsBytes(std::filesystem::path p){
    const size_t length = std::filesystem::file_size(p);
    std::ifstream f(p.string(), std::ios::binary | std::ios::in);
    if (!f)
        LOG_ASSERT(false, "Can't open file: " + p.string());
    f.seekg(0U);
    std::vector<uint8_t> out(length);
    f.read(reinterpret_cast<char*>(&out[0]), out.size());
    return out;
}


inline void createDirsRecursive(const std::filesystem::path& p){
    std::filesystem::create_directories(p);
}

inline void saveBytesToFile(std::vector<uint8_t> data, std::filesystem::path p, const size_t offset = 0){
    std::vector<uint8_t> oldData;
    // For some reason when I try to modify file it often truncates.  So I just copy whole old file for now
    if(std::filesystem::exists(p))
        oldData = loadFileAsBytes(p);

    std::filesystem::create_directories(p.parent_path());  // create folders if not exist
    std::ofstream myFile(p.string(), std::ios::binary | std::ios::out);

    myFile.seekp(0U);
    for (const auto& ele: oldData)
        myFile << ele;

    myFile.seekp(offset);
    for(const uint8_t element : data)
        myFile << element;
    myFile.close();
}


inline uint8_t filePadding(std::filesystem::path p, const size_t dataLength = 127U){
    const auto data = loadFileAsBytes(p);
    const uint8_t out = dataLength - (data.size() % dataLength);
    if (out == dataLength)
        return 0U;
    return out;
}


inline bool fileCompare(std::filesystem::path p1, std::filesystem::path p2){
    if(!std::filesystem::exists(p1)){
        LOG_ERROR("File doesn't exists: " + p1.string());
        return false;
    }
    if(!std::filesystem::exists(p2)){
        LOG_ERROR("File doesn't exists: " + p2.string());
        return false;
    }

    const auto data1 = loadFileAsBytes(p1);
    const auto data2 = loadFileAsBytes(p2);
    return ((data1.size() == data2.size()) && (data1 == data2));
}


inline uint32_t fileNamePeer(const std::filesystem::path& p){
    std::string pathStr = p.string();
    const size_t lastSlash = pathStr.find_last_of('/');
    const size_t secondLastSlash = pathStr.find_last_of('/', lastSlash);
    const std::string peerName = pathStr.substr(secondLastSlash, lastSlash);
    LOG_INFO("peerName: " + peerName);
    return std::stoi(peerName);
}


inline void writeSmallFile(const std::filesystem::path& p){
    LOG_INFO("Writing small file to: " + p.string());
    auto parent = p.parent_path();
    createDirsRecursive(parent);
    const std::string s = "This is a small sample file";
    std::vector<uint8_t> bytes;
    for (const auto c: s)
        bytes.push_back(static_cast<uint8_t>(c));
    saveBytesToFile(bytes, p);
}


