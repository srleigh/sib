#pragma once

#include <filesystem>
#include <vector>
#include <cstdint>


std::filesystem::path cwd();

std::filesystem::path createPath(const std::vector<std::string> parts);

template<typename ...Args>
std::filesystem::path createPath(const std::filesystem::path& start, Args&&... args){
    return {start.string() + (... + args)};
}

std::vector<uint8_t> loadFileAsBytes(const std::filesystem::path& p,
        const size_t offset = 0U,
        const size_t maxBytes = std::numeric_limits<size_t>::max());

std::vector<uint8_t> loadFileAsBytes(std::fstream& f,
        const size_t offset = 0U,
        const int maxBytes = std::numeric_limits<int>::max());

void saveBytesToFile(std::vector<uint8_t> data, std::filesystem::path p, const size_t offset = 0);

void saveBytesToFile(std::vector<uint8_t> data, std::fstream& f, const size_t offset = 0);

void createDirsRecursive(const std::filesystem::path& p);

uint8_t filePadding(std::filesystem::path p, const size_t dataLength = 127U);

bool fileCompare(std::filesystem::path p1, std::filesystem::path p2);

uint32_t fileNamePeer(const std::filesystem::path& p);

void writeRandomFile(const std::filesystem::path& p, size_t numBytes = 25U);

