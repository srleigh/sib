#include "fileUtil.hpp"
#include "log.hpp"
#include "hash.hpp"
#include <iterator>
#include <fstream>
#include <iostream>

namespace fs = std::filesystem;


fs::path cwd(){
    return fs::current_path();
}


fs::path createPath(const std::vector<std::string> parts){
    fs::path out{parts[0]};
    for (size_t i = 1; i<parts.size(); i++){
        out.append(parts[i]); 
    }
    return out;
}


std::vector<uint8_t> loadFileAsBytes(const fs::path& p, const size_t offset, const int maxBytes){
//    LOG_ASSERT(fs::exists(p), "Tried to get file size, but file doesn't exist:\n" + p.string());
//    const size_t length = fs::file_size(p);
    std::ifstream f(p.string(), std::ios::binary | std::ios::in);
    if (!f)
        LOG_ASSERT(false, "Can't open file: " + p.string());
    f.seekg(0, f.end);
    const int length = f.tellg();
    f.seekg(offset);
    std::vector<uint8_t> out(std::min(length, maxBytes));
    f.read(reinterpret_cast<char*>(out.data()), out.size());
    out.resize(f.gcount());  // resize vector to number of bytes read
    return out;
}


std::vector<uint8_t> loadFileAsBytes(std::fstream& f, const size_t offset, const int maxBytes){
    LOG_ASSERT(f.is_open(), "Tried to read from closed file");
    f.clear();
    f.seekg (0, f.end);
    const int length = f.tellg();
    LOG_ASSERT(length > 0, "Can't read from file");
    f.seekg(offset);
    std::vector<uint8_t> out(std::min(length, maxBytes));
    f.read(reinterpret_cast<char*>(out.data()), out.size());
    out.resize(f.gcount());  // resize vector to number of bytes read
    return out;
}


void createDirsRecursive(const fs::path& p){
    fs::create_directories(p);
}


void saveBytesToFile(std::vector<uint8_t> data, fs::path p, const size_t offset){
    fs::create_directories(p.parent_path());  // create folders if not exist
    std::ofstream myFile;
    if(std::filesystem::exists(p)){
        myFile.open(p.string(), std::ios::binary | std::ios::in | std::ios::out);
    }else{
        myFile.open(p.string(), std::ios::binary | std::ios::out);
    }
    myFile.seekp(offset);
    myFile.write(reinterpret_cast<char*>(data.data()), data.size());
    myFile.close();
}


void saveBytesToFile(std::vector<uint8_t> data, std::fstream& f, const size_t offset){
    f.clear();
    f.seekp(offset);
    f.write(reinterpret_cast<char*>(data.data()), data.size());
}


uint8_t filePadding(fs::path p, const size_t dataLength){
    const auto data = loadFileAsBytes(p);
    const uint8_t out = dataLength - (data.size() % dataLength);
    if (out == dataLength)
        return 0U;
    return out;
}


bool fileCompare(fs::path p1, fs::path p2){
    if(!fs::exists(p1)){
        LOG_ERROR("File doesn't exists: " + p1.string());
        return false;
    }
    if(!fs::exists(p2)){
        LOG_ERROR("File doesn't exists: " + p2.string());
        return false;
    }

    const auto data1 = loadFileAsBytes(p1);
    const auto data2 = loadFileAsBytes(p2);
    return ((data1.size() == data2.size()) && (data1 == data2));
}


uint32_t fileNamePeer(const fs::path& p){
    std::string pathStr = p.string();
    const size_t lastSlash = pathStr.find_last_of('/');
    const size_t secondLastSlash = pathStr.find_last_of('/', lastSlash);
    const std::string peerName = pathStr.substr(secondLastSlash, lastSlash);
    LOG_INFO("peerName: " + peerName);
    return std::stoi(peerName);
}


void writeRandomFile(const fs::path& p, const size_t numBytes){
    LOG_INFO("Writing random file to: " + p.string());
    auto parent = p.parent_path();
    createDirsRecursive(parent);
    std::vector<uint8_t> bytes;
    for (int i=0; i< numBytes; i++){
        if ((i%100) == 0){
            bytes.push_back(13);  // write new line
            bytes.push_back(10);
        }
        // make random data so it doesn't compress well
        const uint8_t b = (rand()%10) + 48;  // translate to ascii digits
        bytes.push_back(b);
    }
    saveBytesToFile(bytes, p);
}
