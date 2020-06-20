
#include "fileTree.hpp"
#include "hash.hpp"
#include "json/single_include/nlohmann/json.hpp"

#include <stack>
#include <sstream>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <string>

using nlohmann::json;

/** Save map of files hashes and file paths to json format
 *
 * Simply a flat array of hash-path pairs 
 */
json fileTreeToJson(const FTMap& fileTree, const fs::path basePath){
    json j;
    for (const auto& [hash, path]: fileTree){
        const auto relPath = fs::relative(path, basePath);
        j[hashToHex(hash)] = relPath.string();
    }
    cout << j << endl;
    return j;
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
//                cout << "dir:  " << filenameStr << '\n';
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
 //               cout << "file: " << filenameStr << '\n';
                _fTMap[hashFile(entry.path())] = entry.path();
            }
            else
                cout << "??    " << filenameStr << '\n';
        }
    }
}

void FileTree::print() const {
    cout << endl;
    cout << "File Tree Contents\n";
    cout << "------------------\n";
    for (const auto& [hash, path]: _fTMap)
        cout << hashToHex(hash) << ": " << path.string() << endl;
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
    _fTMap.clear();
    json j;
    {
        fs::path fTree = inPath;
        fTree /= "fileTree.json";
        ifstream f(fTree.string().c_str());
        f >> j;
        f.close();
    }
    cout << j << endl;
    for (const auto& [hashHex, path]: j.items()){
        size_t hashInt = stoul(hashHex, 0, 16);
        cout << "hash int: " << hashInt << endl;
        _fTMap[hashInt] = fs::path(path);
    }
    cout << "Load from file finished\n";
}

bool FileTree::compare(const FileTree& other, fs::path basePathMine, fs::path basePathOther) const{
    const FTMap fTOther = other.get();
    for (const auto& [hashInt, path]: fTOther){
        const auto it = _fTMap.find(hashInt);
        if (it == _fTMap.end()){
            cout << "Hash in other not found in mine.  Hash: " << hashToHex(hashInt) << endl;
            return false;
        }
        const auto relPathMine = fs::relative((*it).second, basePathMine);
        const auto relPathOther = fs::relative(path, basePathOther);
        if(relPathMine != relPathOther){
            cout << "Relative paths not matching.  Mine: " << relPathMine.string() << " Other: " << relPathOther.string() << "\n";
            return false;
        }
    }
    return true;
}





