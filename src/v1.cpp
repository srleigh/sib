#include <curl/curl.h>
#include <fstream>
#include <iterator>
#include <cstdlib>
#include <iostream>
#include <vector>

using namespace std;

void hashFile(){
    cout << "Computing file hash" << std::endl;
    ifstream f( "testArchive.7z", std::ios::binary);
    istream_iterator<char> start(f);
    istream_iterator<char> end;
    vector<char> binData(start,end);

    size_t hashOut = 0U;
    for (const char c : binData){
        size_t h = hash<char>{}(c);
        hashOut = hashOut ^ (h << 1);
    }

    cout << "Hash: " << hashOut << std::endl;
}

void compressFile(){
    std::cout << "Compressing sampleFile.txt" << std::endl;
    std::system("7z a testArchive sampleFile.txt");
}

int main() {
    compressFile();
    hashFile();
    return 0;
}
