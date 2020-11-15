#include "fileUtil.hpp"
#include "log.hpp"
#include "hash.hpp"
#include <iterator>
#include <fstream>
#include <iostream>


std::filesystem::path cwd(){
    return std::filesystem::current_path();
}

std::filesystem::path createPath(const std::vector<std::string> parts){
    std::filesystem::path out{parts[0]};
    for (size_t i = 1; i<parts.size(); i++){
        out.append(parts[i]); 
    }
    return out;
}

std::vector<uint8_t> loadFileAsBytes(std::filesystem::path p){
    const size_t length = std::filesystem::file_size(p);
    std::ifstream f(p.string(), std::ios::binary | std::ios::in);
    if (!f)
        LOG_ASSERT(false, "Can't open file: " + p.string());
    f.seekg(0U);
    std::vector<uint8_t> out(length);
    f.read(reinterpret_cast<char*>(&out[0]), out.size());
    return out;
}


void createDirsRecursive(const std::filesystem::path& p){
    std::filesystem::create_directories(p);
}

void saveBytesToFile(std::vector<uint8_t> data, std::filesystem::path p, const size_t offset){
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


uint8_t filePadding(std::filesystem::path p, const size_t dataLength){
    const auto data = loadFileAsBytes(p);
    const uint8_t out = dataLength - (data.size() % dataLength);
    if (out == dataLength)
        return 0U;
    return out;
}


bool fileCompare(std::filesystem::path p1, std::filesystem::path p2){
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


uint32_t fileNamePeer(const std::filesystem::path& p){
    std::string pathStr = p.string();
    const size_t lastSlash = pathStr.find_last_of('/');
    const size_t secondLastSlash = pathStr.find_last_of('/', lastSlash);
    const std::string peerName = pathStr.substr(secondLastSlash, lastSlash);
    LOG_INFO("peerName: " + peerName);
    return std::stoi(peerName);
}


void writeRandomFile(const std::filesystem::path& p, const size_t numBytes){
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
