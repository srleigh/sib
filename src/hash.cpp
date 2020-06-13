#include "hash.hpp"

#include <sstream>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <vector>
#include <string>
#include <iterator>

using namespace std;

// Convert a hash as an integer into hex
string hashToHex(const size_t hash){
    stringstream ss;
    ss << std::hex << hash;
    return ss.str();
}


// Compute a primitive hash of file's contents
//
// Note: this hash function sucks
size_t hashFile(filesystem::path fPath){
    cout << "Computing file hash" << std::endl;
    ifstream f(fPath.string(), std::ios::binary);
    istream_iterator<char> start(f);
    istream_iterator<char> end;
    vector<char> binData(start,end);

    int offset = 0;
    size_t hashOut = 0U;
    for (const char c : binData){
        size_t h = hash<char>{}(c);
        hashOut = hashOut ^ (h << offset);
        offset +=8;
        if (offset >= sizeof(size_t)*8)
            offset = 0;
    }

    cout << "Hash dec: " << hashOut << endl;
    cout << "Hash hex: " << hashToHex(hashOut) << std::endl;
    return hashOut;
}
