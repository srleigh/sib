#include "swarm.hpp"
#include "testFixture.hpp"
#include <chrono>


int main(int argc, const char* argv[]) {
    testSetup("Running benchmark...");
    Swarm s{3};
    writeRandomFile(s.get(0)._syncFolder.string() + "/sampleLarge.txt", 200000);  // 0.5MB

    const auto startTime = std::chrono::high_resolution_clock::now();
    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(1500);

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(1500);
    const auto endTime = std::chrono::high_resolution_clock::now();

    const std::chrono::duration<double> diff = endTime - startTime;
    std::cout << "Total time:" << diff.count() << " s\n";

    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleLarge.txt";
    fs::path receivedFile = s.get(2)._syncFolder;
    receivedFile /= "sampleLarge.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    testTearDown();
    return 0;
}

