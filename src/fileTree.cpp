
#include "fileTree.hpp"
#include "hash.hpp"
#include "util.hpp"
#include "log.hpp"
#include "fileUtil.hpp"
#include "json/single_include/nlohmann/json.hpp"

#include <stack>
#include <sstream>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <string>
#include <algorithm>

using namespace std;
namespace fs = filesystem;
using nlohmann::json;


json fileTreeToJson(const FTMap& fileTree, const fs::path basePath){
    json j;
    for (const auto& [hash, fileInfo]: fileTree){
        std::vector<std::string> paths;
        for (const auto& path: fileInfo._paths){
            const auto relPath = fs::relative(path, basePath);
            paths.push_back(relPath);
        }
        const auto& padding = fileInfo._padding;
        j[hashToHex(hash)] = {{"paths", paths}, {"padding", padding}};
    }
    return j;
}

FTMap jsonToFileTree(const json& j){
    FTMap fTMap;
    for (const auto& [hashHex, fileInfo]: j.items()){
        const size_t hashInt = hexToHash(hashHex);
        const uint8_t padding{fileInfo["padding"]};
        for (const auto& path: fileInfo["paths"]){
            if(fTMap.count(hashInt) == 0){
                fTMap[hashInt] = FileInfo{path, padding};
            } else{
                fTMap[hashInt]._paths.push_back(path);
            }
        }
        LOG_DBG(hashInt);
    }
    return fTMap;
}


FileTree::FileTree(const fs::path dirPath){
    build(dirPath);
}


/** Get a hash and path to each file in the given path */
void FileTree::build(const fs::path dirPath){
    LOG_INFO("Starting building filetree");
    LOG_INFO(dirPath.string());
    _fTMap.clear();
    stack<string> dirsToTraverse;
    dirsToTraverse.push(dirPath);
    while(dirsToTraverse.size() !=0){
        string dirToTraverse = dirsToTraverse.top();
        dirsToTraverse.pop();
        for (const auto& entry : filesystem::directory_iterator(dirToTraverse)) {
            const auto filenameStr = entry.path().filename().string();
            if (entry.is_directory() && (entry.path() == createPath({dirPath.string(), ".sib"}))) {
                // do nothing, ignore .sib folder
            }
            else if (entry.is_directory()) {
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
                if(_fTMap.count(hashFile(entry.path())) == 0){
                    _fTMap[hashFile(entry.path())] = FileInfo(entry.path(), 0U);
                }else{
                    _fTMap[hashFile(entry.path())]._paths.push_back(entry.path());
                }
            }
            else{
                LOG_ERROR("Unknown file type: " + filenameStr);
            }
        }
    }
    LOG_INFO("Done building filetree");
}


string FileTree::toString () const {
    string out;
    out+= "# File Tree Contents\n";
    for (const auto& [hash, fileInfo]: _fTMap){
        for (const auto& path : fileInfo._paths){
            out+= hashToHex(hash) + ": " + path.string() + "\n";
        }
    }
    out += "\n";
    return out;
}


FTMap FileTree::get() const {
    return _fTMap;
}


void FileTree::setPadding(size_t hash, uint8_t padding)
{
    _fTMap[hash]._padding = padding;
}


void FileTree::writeToFile(const fs::path basePath, const fs::path outPath){
    json j = fileTreeToJson(_fTMap, basePath);
    ofstream myFile;
    fs::path myFilePath = outPath;
    myFilePath /= "fileTree.json";
    myFile.open(myFilePath.string());
    myFile << j;
    myFile.close();
    LOG_INFO("Saving complete");
}


bool FileTree::loadFromFile(const fs::path inPath){
    json j;
    fs::path fTree = inPath;
    fTree /= "fileTree.json";
    if(!std::filesystem::exists(fTree))
        return false;
    ifstream f(fTree.string().c_str());
    f >> j;

    _fTMap.clear();
    _fTMap = jsonToFileTree(j);
    LOG_INFO("Load from file finished");
    return true;
}


bool FileTree::compare(const FileTree& other, fs::path basePathMine, fs::path basePathOther) const{
    const auto hasRelPath = [](const fs::path& compare, const fs::path& basePath, const std::vector<fs::path>& paths){
       for (const auto& p: paths){
            const auto relPathOther = fs::relative(p, basePath);
            if(relPathOther == compare)
                return true;
       }
       return false;
    };

    const FTMap fTOther = other.get();
    for (const auto& [hashInt, fileInfo]: fTOther){
        const auto it = _fTMap.find(hashInt);
        if (it == _fTMap.end()){
            LOG_INFO("Hash in other not found in mine.  Hash: " + hashToHex(hashInt));
            return false;
        }
        const auto& myFileInfo = (*it);
        for (const auto& path: myFileInfo.second._paths){
            const auto relPathMine = fs::relative(path, basePathMine);
            if(!hasRelPath(relPathMine, basePathOther, fileInfo._paths)){
                LOG_INFO("Relative paths not matching.  Mine: " + relPathMine.string());
                return false;
            }
        }
    }
    return true;
}





