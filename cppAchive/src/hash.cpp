#include "hash.hpp"
#include "fileUtil.hpp"
#include "util.hpp"
#include "log.hpp"

#include <sstream>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <vector>
#include <string>
#include <iterator>

using namespace std;

// Convert a hash as an integer into hex
string hashToHex(const uint64_t hash){
    stringstream ss;
    ss << std::hex << hash;
    return ss.str();
}


uint64_t hexToHash(const string& hex){
    return stoul(hex, 0, 16);
}


// Compute a primitive hash of file's contents
//
// Note: this hash function sucks
uint64_t hashFile(const filesystem::path& fPath){
    vector<uint8_t> binData = loadFileAsBytes(fPath);
    int offset = 0;
    uint64_t hashOut = 0U;
    for (const uint8_t b : binData){
        uint64_t h = hash<uint8_t>{}(b);
        hashOut = hashOut ^ (h << offset);
        offset +=8;
        if (offset >= sizeof(uint64_t)*8)
            offset = 0;
    }

    LOG_INFO(fPath.filename().string() + " hash dec: " + std::to_string(hashOut) + " hex: " + hashToHex(hashOut));
    return hashOut;
}

