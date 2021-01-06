#include "swarm.hpp"
#include "testFixture.hpp"
#include "cxxopts.hpp"
#include <chrono>
#include <tuple>
#include <cstdlib>
#include <iomanip>


void printTimeSpeed(const std::chrono::duration<double> duration, const int fileTransferKB){
    const double speedMbps = fileTransferKB/1024.0/duration.count()*8;
    std::cout << std::setprecision(2) << std::setw(4) << std::fixed << duration.count() << "s (" << speedMbps << " Mbps)\n";
}


void runBenchmark(const int fileTransferKB, const bool onlyUpload = false){
    testSetup("Running benchmark...");
    Swarm s{4};
    writeRandomFile(s.get(0)._syncFolder.string() + "/sampleLarge.txt", fileTransferKB*1024);

    const auto startTime = std::chrono::steady_clock::now();
    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(10 * fileTransferKB);
    const auto uploadEndTime = std::chrono::steady_clock::now();
    if(onlyUpload){
        std::cout << "Upload time   : ";
        printTimeSpeed(uploadEndTime - startTime, fileTransferKB);
        testTearDown();
        return;
    }

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(10 * fileTransferKB);
    const auto endTime = std::chrono::steady_clock::now();

    std::cout << "Upload time   : ";
    printTimeSpeed(uploadEndTime - startTime, fileTransferKB);

    std::cout << "Download time : ";
    printTimeSpeed(endTime - uploadEndTime, fileTransferKB);

    std::cout << "Total time    : ";
    printTimeSpeed(endTime - startTime, fileTransferKB*2);  // mult 2 because transfer twice?

    // Test to make sure file was properly transfered
    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleLarge.txt";
    fs::path receivedFile = s.get(2)._syncFolder;
    receivedFile /= "sampleLarge.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "File not properly transfered.  Send file does not match received");

    testTearDown();
}


std::tuple<int,bool> parseArgs(int argc, const char* argv[]) {
    cxxopts::Options options("sib", "Backup files on friends' computers");
    options.add_options()
        ("s,size", "Size of file to transfer [KB]", cxxopts::value<int>()->default_value("300"))
        ("u,upload", "Only profile uploading")
        ("h,help", "Print usage")
        ;
    auto args = options.parse(argc, argv);

    if (args.count("help"))
    {
        std::cout << options.help() << std::endl;
        exit(0);
    }
    const int fileTransferKB = args["size"].as<int>();
    std::cout << "Benchmarking transfer file size: " << fileTransferKB << "KB\n";
    const bool onlyUpload = args.count("upload");
    if(onlyUpload)
	std::cout << "Only benchmarking uploading\n";
    Log::setLogLevel(LogLevel::UserMsg);
    return {fileTransferKB, onlyUpload};
}


int main(int argc, const char* argv[]) {
    const auto [fileTransferKB, onlyUpload] = parseArgs(argc, argv);
    runBenchmark(fileTransferKB, onlyUpload);
    return 0;
}

