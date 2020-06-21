
#include "fileTree.hpp"
#include "hash.hpp"
#include "util.hpp"
#include "json/single_include/nlohmann/json.hpp"

#include <stack>
#include <sstream>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <string>

using namespace std;
namespace fs = filesystem;
using nlohmann::json;

/** Save map of files hashes and file paths to json format
 *
 * Simply a flat array of hash-path pairs 
 */
json fileTreeToJson(const FTMap& fileTree, const fs::path basePath){
    json j;
    for (const auto& [hash, fileInfo]: fileTree){
        const auto& path = fileInfo._path;
        const auto& padding = fileInfo._padding;
        const auto relPath = fs::relative(path, basePath);
        j[hashToHex(hash)] = {{"path", relPath.string()}, {"padding", padding}};
    }
    cout << j << endl;
    return j;
}

FTMap jsonToFileTree(const json& j){
    FTMap fTMap;
    for (const auto& [hashHex, fileInfo]: j.items()){
        const size_t hashInt = stoul(hashHex, 0, 16);
        const fs::path path{fileInfo["path"]};
        const uint8_t padding{fileInfo["padding"]};
        cout << "hash int: " << hashInt << endl;
        fTMap[hashInt] = FileInfo{path, padding};
    }
    return fTMap;
}


FileTree::FileTree(const fs::path dirPath){
    build(dirPath);
}

/** Get a hash and path to each file in the given path */
void FileTree::build(const fs::path dirPath){
    _fTMap.clear();
    stack<string> dirsToTraverse;
    dirsToTraverse.push(dirPath);
    while(dirsToTraverse.size() !=0){
        string dirToTraverse = dirsToTraverse.top();
        dirsToTraverse.pop();
        for (const auto& entry : filesystem::directory_iterator(dirToTraverse)) {
            const auto filenameStr = entry.path().filename().string();
            if (entry.is_directory()) {
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
                _fTMap[hashFile(entry.path())] = FileInfo(entry.path(), filePadding(entry.path()));
            }
            else
                cout << "??    " << filenameStr << '\n';
        }
    }
}

void FileTree::print() const {
    cout << endl;
    cout << "# File Tree Contents\n";
    for (const auto& [hash, fileInfo]: _fTMap){
        const auto& path = fileInfo._path;
        cout << hashToHex(hash) << ": " << path.string() << endl;
    }
    cout << endl;
}

FTMap FileTree::get() const {
    return _fTMap;
}

void FileTree::writeToFile(const fs::path basePath, const fs::path outPath){
    json j = fileTreeToJson(_fTMap, basePath);
    ofstream myFile;
    fs::path myFilePath = outPath;
    myFilePath /= "fileTree.json";
    myFile.open(myFilePath.string());
    myFile << j;
    myFile.close();
    cout << "Saving complete" << endl;
}

void FileTree::loadFromFile(const fs::path inPath){
    json j;
    fs::path fTree = inPath;
    fTree /= "fileTree.json";
    ifstream f(fTree.string().c_str());
    f >> j;
    cout << j << endl;

    _fTMap.clear();
    _fTMap = jsonToFileTree(j);
    cout << "Load from file finished\n";
}

bool FileTree::compare(const FileTree& other, fs::path basePathMine, fs::path basePathOther) const{
    const FTMap fTOther = other.get();
    for (const auto& [hashInt, fileInfo]: fTOther){
        const auto& path = fileInfo._path;
        const auto it = _fTMap.find(hashInt);
        if (it == _fTMap.end()){
            cout << "Hash in other not found in mine.  Hash: " << hashToHex(hashInt) << endl;
            return false;
        }
        const auto relPathMine = fs::relative((*it).second._path, basePathMine);
        const auto relPathOther = fs::relative(path, basePathOther);
        if(relPathMine != relPathOther){
            cout << "Relative paths not matching.  Mine: " << relPathMine.string() << " Other: " << relPathOther.string() << "\n";
            return false;
        }
    }
    return true;
}





