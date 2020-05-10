#include <curl/curl.h>
#include <sys/stat.h>

#include <fstream>
#include <iterator>
#include <cstdlib>
#include <iostream>
#include <vector>
#include <filesystem>

using namespace std;

void updateFile(){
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

    cout << filesystem::current_path() << endl;
    /* upload to this place */ 
//    curl_easy_setopt(curl, CURLOPT_URL,
//            "file:///home/dast/src/curl/debug/new");
//
//    /* tell it to "upload" to the URL */ 
//    curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
//
//    /* set where to read from (on Windows you need to use READFUNCTION too) */ 
//    curl_easy_setopt(curl, CURLOPT_READDATA, fd);
//
//    /* and give the size of the upload (optional) */ 
//    curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE,
//            (curl_off_t)file_info.st_size);
//
//    /* enable verbose for easier tracing */ 
//    curl_easy_setopt(curl, CURLOPT_VERBOSE, 1L);
//
//    res = curl_easy_perform(curl);
//    /* Check for errors */ 
//    if(res != CURLE_OK) {
//        fprintf(stderr, "curl_easy_perform() failed: %s\n",
//                curl_easy_strerror(res));
//
//    }
//    else {
//        /* now extract transfer info */ 
//        curl_easy_getinfo(curl, CURLINFO_SPEED_UPLOAD_T, &speed_upload);
//        curl_easy_getinfo(curl, CURLINFO_TOTAL_TIME_T, &total_time);
//
//        fprintf(stderr, "Speed: %" CURL_FORMAT_CURL_OFF_T " bytes/sec during %"
//                CURL_FORMAT_CURL_OFF_T ".%06ld seconds\n",
//                speed_upload,
//                (total_time / 1000000), (long)(total_time % 1000000));
//
//    }
//    /* always cleanup */ 
//    curl_easy_cleanup(curl);
    fclose(fd);
    return;
}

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
    updateFile();
    return 0;
}
