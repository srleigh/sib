#include "json/single_include/nlohmann/json.hpp"

#include <curl/curl.h>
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

using namespace std;
using json = nlohmann::json;
namespace fs = filesystem;


// Upload a file using curl
void uploadFile(string uploadFileName){
    cout << "Uploading file" << endl;
    CURL *curl;
    curl = curl_easy_init();
    CURLcode res;
    struct stat file_info;
    curl_off_t speed_upload, total_time;
    FILE *fd;

    fd = fopen("testArchive.7z", "rb"); /* open file to upload */ 
    if(!fd)
        return; /* can't continue */ 

    /* to get the file size */ 
    if(fstat(fileno(fd), &file_info) != 0)
        return; /* can't continue */ 

    curl = curl_easy_init();
    if(!curl) {
        fclose(fd);
        return;
    }

    string uploadPath = "file://" + string(filesystem::current_path()) + "/" + uploadFileName + ".7z";
    cout << "Upload path: " << uploadPath << endl;
    /* upload to this place */ 
    curl_easy_setopt(curl, CURLOPT_URL, uploadPath.c_str());

    /* tell it to "upload" to the URL */ 
    curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);

    /* set where to read from (on Windows you need to use READFUNCTION too) */ 
    curl_easy_setopt(curl, CURLOPT_READDATA, fd);

    /* and give the size of the upload (optional) */ 
    curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE,
            (curl_off_t)file_info.st_size);

    /* enable verbose for easier tracing */ 
    curl_easy_setopt(curl, CURLOPT_VERBOSE, 1L);

    res = curl_easy_perform(curl);
    /* Check for errors */ 
    if(res != CURLE_OK) {
        fprintf(stderr, "curl_easy_perform() failed: %s\n",
                curl_easy_strerror(res));
    }
    else {
        /* now extract transfer info */ 
        curl_easy_getinfo(curl, CURLINFO_SPEED_UPLOAD_T, &speed_upload);
        //curl_easy_getinfo(curl, CURLINFO_TOTAL_TIME_T, &total_time);

        fprintf(stderr, "Speed: %" CURL_FORMAT_CURL_OFF_T " bytes/sec during %"
                CURL_FORMAT_CURL_OFF_T ".%06ld seconds\n",
                speed_upload,
                (total_time / 1000000), (long)(total_time % 1000000));
    }
    /* always cleanup */ 
    curl_easy_cleanup(curl);
    fclose(fd);
    return;
}


static size_t write_data(void *ptr, size_t size, size_t nmemb, void *stream)
{
    size_t written = fwrite(ptr, size, nmemb, (FILE *)stream);
    return written;
}


// Download a file using curl
void downloadFile(){
    cout << "Downloading file" << endl;
    CURL *curl_handle;
    static const char *pagefilename = "testArchiveDownload.7z";
    FILE *pagefile;

    curl_global_init(CURL_GLOBAL_ALL);

    /* init the curl session */ 
    curl_handle = curl_easy_init();

    /* set URL to get here */ 
    string downloadPath = "file://" + string(filesystem::current_path()) + "/testArchiveUpload.7z";
    curl_easy_setopt(curl_handle, CURLOPT_URL, downloadPath.c_str());

    /* Switch on full protocol/debug output while testing */ 
    curl_easy_setopt(curl_handle, CURLOPT_VERBOSE, 1L);

    /* disable progress meter, set to 0L to enable it */ 
    curl_easy_setopt(curl_handle, CURLOPT_NOPROGRESS, 1L);

    /* send all data to this function  */ 
    curl_easy_setopt(curl_handle, CURLOPT_WRITEFUNCTION, write_data);

    /* open the file */ 
    pagefile = fopen(pagefilename, "wb");
    if(pagefile) {

        /* write the page body to this file handle */ 
        curl_easy_setopt(curl_handle, CURLOPT_WRITEDATA, pagefile);

        /* get it! */ 
        curl_easy_perform(curl_handle);

        /* close the header file */ 
        fclose(pagefile);
    }

    /* cleanup curl stuff */ 
    curl_easy_cleanup(curl_handle);

    curl_global_cleanup();

    return;
}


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
    fs::remove_all(fs::current_path().append("compressed"));
    fs::remove_all(fs::current_path().append("decompressed"));
    saveDir(fs::current_path().append("test"), fs::current_path().append("compressed"));
    loadDir(fs::current_path().append("compressed"), fs::current_path().append("decompressed"));
    return true;
}

bool testDownloadAndUploadFile(){
    cout << "-------------------" << endl;
    cout << "testDownloadAndUploadFile" << endl;
    cout << "-------------------" << endl;

    string uploadFileName = hashToHex(hashFile(fs::current_path().append("test/sampleFile.txt")));
    uploadFile(uploadFileName);
    downloadFile();
    return true;
}

int main() {
//    const auto fileTree = buildFileTree();
//    fileTreeToJson(fileTree);
    assert(testSaveAndLoadDir());
    assert(testDownloadAndUploadFile());
    return 0;
}






