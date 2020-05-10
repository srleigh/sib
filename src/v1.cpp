
#include "json.hpp"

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

using namespace std;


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


string hashFile(){
    cout << "Computing file hash" << std::endl;
    ifstream f( "testArchive.7z", std::ios::binary);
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

    stringstream ss;
    ss << std::hex << hashOut;
    cout << "Hash dec: " << hashOut << std::endl;
    cout << "Hash hex: " << std::hex << hashOut << std::endl;
    return ss.str();
}


void compressFile(){
    std::cout << "Compressing sampleFile.txt" << std::endl;
    std::system("7z a testArchive sampleFile.txt");
}


void buildFileTree(){
    // hash, full path
}


int main() {
    compressFile();
    string uploadFileName = hashFile();
    uploadFile(uploadFileName);
    downloadFile();
    return 0;
}
