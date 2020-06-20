#include "controller.hpp"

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

#include "hash.hpp"
#include "uploadDownload.hpp"
#include "schifra8BitAdapter.hpp"
#include "fileTree.hpp"
#include "iReedSolomon.hpp"
#include "dbg.hpp"


Controller::Controller(){
    _pRSEncoder = make_unique<Schifra8BitAdapter>();
}


void Controller::compressFile(const fs::path fPath, const fs::path outPath){
    cout << "Compressing " << fPath.string() << " to " << outPath.string() << std::endl;
    string command = "7z a " + outPath.string() + " " + fPath.string() + " > nul";
    system(command.c_str());
}


void Controller::decompressFile(const fs::path fPath, const fs::path outPath){
    cout << "Decompressing " << fPath.string() << " to " << outPath.string() << std::endl;
    string command = "7z e " + fPath.string() + " -o" + outPath.string() + " > nul";
    system(command.c_str());
}


void Controller::saveDir(const fs::path inPath, const fs::path outPath){
    cout << "Saving directory: " << inPath.string() << " to: " << outPath.string() << endl;
    FileTree fileTree{inPath};
    for (const auto& [hash, path]: fileTree.get()){
        fs::path hashedPath = outPath;
        hashedPath /= hashToHex(hash); 
        compressFile(path, hashedPath);
    }

    fileTree.writeToFile(inPath, outPath);
}


void Controller::loadDir(const fs::path inPath, const fs::path outPath){
    cout << "Loading directory: " << inPath.string() << " to: " << outPath.string() << endl;
    FileTree fileTree;
    fileTree.loadFromFile(inPath);
    fileTree.print();
    for (const auto& [hashInt, path]: fileTree.get()){
        auto compressPath = inPath;
        compressPath /= hashToHex(hashInt) + ".7z";
        auto decompressPath = outPath;
        decompressPath /= path.parent_path();
        decompressFile(compressPath, decompressPath);
    }
    cout << "Loading complete" << endl;
}


bool Controller::dirEqual(const fs::path inPath, const fs::path outPath){
    cout << "In:\n";
    FileTree fileTreeIn{inPath};
    fileTreeIn.print();
    cout << "Out:\n";
    FileTree fileTreeOut{outPath};
    fileTreeOut.print();
    return fileTreeIn.compare(fileTreeOut, inPath, outPath);
}





void testSaveAndLoadDir(){
    cout << endl;
    cout << "testSaveAndLoadDir" << endl;
    cout << "-------------------------\n";

    // - record files in "test" folder to a json "table of contents"
    // - compress files and save to folder "compressed"
    // - unzip "table of contents"
    // - unzip all files from "compressed" folder to "decompressed" folder
    // - original "test" folder and "decompressed" folder should be identical
    const fs::path fromDir = fs::current_path().append("../test/testDir");
    const fs::path intermediateDir = fs::current_path().append("../test/scratch/compressed");
    const fs::path toDir = fs::current_path().append("../test/scratch/decompressed");
    fs::remove_all(intermediateDir);
    fs::remove_all(toDir);

    Controller ctrl; 
    ctrl.saveDir(fromDir, intermediateDir);
    ctrl.loadDir(intermediateDir, toDir);
    assert(ctrl.dirEqual(fromDir, toDir));
}

void testController(){
    cout << endl;
    cout << "-------------------------------------------------\n";
    cout << "testController\n";
    cout << "-------------------------------------------------\n";
    testSaveAndLoadDir();
}

