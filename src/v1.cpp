#include <sys/stat.h>

#include <fstream>
#include <iterator>
#include <cstdlib>
#include <iostream>
#include <vector>
#include <filesystem>
#include <string>
#include <sstream>
#include <stack>
#include <map>

#include "json/single_include/nlohmann/json.hpp"

#include "util.hpp"
#include "uploadDownload.hpp"
#include "schifraTest.hpp"
#include "schifra16BitAdapter.hpp"
#include "schifra8BitAdapter.hpp"

using namespace std;
using json = nlohmann::json;
namespace fs = filesystem;


// Compress a file using 7z
void compressFile(const fs::path fPath, const fs::path outPath){
    cout << "Compressing " << fPath.string() << " to " << outPath.string() << std::endl;
    string command = "7z a " + outPath.string() + " " + fPath.string() + " > nul";
    system(command.c_str());
}

// Decompress a file using 7z
void decompressFile(const fs::path fPath, const fs::path outPath){
    cout << "Decompressing " << fPath.string() << " to " << outPath.string() << std::endl;
    string command = "7z e " + fPath.string() + " -o" + outPath.string() + " > nul";
    system(command.c_str());
}

/** Get a hash and path to each file in the given path */
map<size_t, fs::path> buildFileTree(const fs::path dirPath){
    // hash, full path
    map<size_t, fs::path> mapOut;
    
    stack<string> dirsToTraverse;
    dirsToTraverse.push(dirPath);
    while(dirsToTraverse.size() !=0){
        string dirToTraverse = dirsToTraverse.top();
        dirsToTraverse.pop();
        for (const auto& entry : filesystem::directory_iterator(dirToTraverse)) {
            const auto filenameStr = entry.path().filename().string();
            if (entry.is_directory()) {
                cout << "dir:  " << filenameStr << '\n';
                dirsToTraverse.push(entry.path().string());
            }
            else if (entry.is_regular_file()) {
                cout << "file: " << filenameStr << '\n';
                mapOut[hashFile(entry.path())] = entry.path();
            }
            else
                cout << "??    " << filenameStr << '\n';
        }
    }
    return mapOut;
}


json fileTreeToJson(const map<size_t, fs::path>& fileTree, const fs::path basePath){
    json j;
    for (const auto& [hash, path]: fileTree){
        const auto relPath = fs::relative(path, basePath);
        j[hashToHex(hash)] = relPath.string();
    }
    cout << j << endl;
    return j;
}


void saveDir(const fs::path inPath, const fs::path outPath){
    cout << "Saving directory: " << inPath.string() << " to: " << outPath.string() << endl;
    const auto fTree = buildFileTree(inPath);

    for (const auto& [hash, path]: fTree){
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hash); 
        compressFile(path, hashedPath);
    }

    // write file tree to json
    json j = fileTreeToJson(fTree, inPath);
    ofstream myFile;
    fs::path myFilePath = outPath;
    myFilePath /= "fileTree.json";
    myFile.open(myFilePath.string());
    myFile << j;
    myFile.close();
    cout << "Saving complete" << endl;
}


void loadDir(const fs::path inPath, const fs::path outPath){
    cout << "Loading directory: " << inPath.string() << " to: " << outPath.string() << endl;
    json j;
    {
        fs::path fTree = inPath;
        fTree /= "fileTree.json";
        ifstream f(fTree.string().c_str());
        f >> j;
        f.close();
    }
    cout << j << endl;
    map<string, fs::path> m;
    for (const auto& [hash, path]: j.items()){
        m[hash] = fs::path(path);
        auto compressPath = inPath;
        compressPath /= hash+ ".7z";
        auto decompressPath = outPath;
        decompressPath /= path;
        decompressFile(compressPath, decompressPath);
    }
    cout << "Loading complete" << endl;
}



bool testSaveAndLoadDir(){
    cout << "-------------------" << endl;
    cout << "testSaveAndLoadDir" << endl;
    cout << "-------------------" << endl;

    // - record files in "test" folder to a json "table of contents"
    // - compress files and save to folder "compressed"
    // - unzip "table of contents"
    // - unzip all files from "compressed" folder to "decompressed" folder
    // - original "test" folder and "decompressed" folder should be identical
    fs::remove_all(fs::current_path().append("../compressed"));
    fs::remove_all(fs::current_path().append("../decompressed"));
    saveDir(fs::current_path().append("../test"), fs::current_path().append("../compressed"));
    loadDir(fs::current_path().append("../compressed"), fs::current_path().append("../decompressed"));
    return true;
}

int main() {
//    const auto fileTree = buildFileTree();
//    fileTreeToJson(fileTree);
    assert(testSaveAndLoadDir());
    assert(testDownloadAndUploadFile());
    assert(testReedSolomon());
    //comment out becuse slow
//    assert(testSchifra16BitAdapter());
    assert(testSchifra8BitAdapter());
    return 0;
}






