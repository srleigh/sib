#include "peerTest.hpp"
#include "peer.hpp"
#include "log.hpp"
#include "hash.hpp"
#include "util.hpp"

#include <cstdlib>

using namespace std;
namespace fs = filesystem;


void writeSmallFile(const fs::path& p){
    LOG_INFO("Writing small file to: " + p.string());
    auto parent = p.parent_path();
    createDirsRecursive(parent);
    const std::string s = "This is a small sample file";
    vector<uint8_t> bytes;
    for (const auto c: s)
        bytes.push_back(static_cast<uint8_t>(c));
    saveBytesToFile(bytes, p);
}


void writeLargeFile(const fs::path& p, const size_t numBytes){
    LOG_INFO("Writing large file to: " + p.string());
    auto parent = p.parent_path();
    createDirsRecursive(parent);
    vector<uint8_t> bytes;
    for (int i=0; i< numBytes; i++){
        if ((i%100) == 0){
            bytes.push_back(13);  // write new line
            bytes.push_back(10);
        }
        // make random data so it doesn't compress well
        const uint8_t b = (rand()%10) + 48;  // translate to ascii digits
        bytes.push_back(b);
    }
    saveBytesToFile(bytes, p);
}


std::list<Peer> createManyPeers(std::vector<std::bitset<8U>> peerShards){
    LOG_INFO("Creating " + std::to_string(peerShards.size()) + " peers");
    std::list<Peer> peers;
    std::vector<PeerId> peerIds;
    for (int pNum = 0; pNum < peerShards.size(); pNum++){
        const auto receiveFolder = fs::current_path().append("../test/p" + std::to_string(pNum) + "/blob");
        const auto syncDir = fs::current_path().append("../test/p" + std::to_string(pNum) + "/sync");
        createDirsRecursive(receiveFolder);
        createDirsRecursive(syncDir);
        fs::remove_all(receiveFolder);
        fs::remove_all(syncDir);
        PeerId pId("127.0.0.1", 9000 + pNum);
        pId._accountNum = 4U;
        pId._peerNum = pNum;
        pId._shards = peerShards[pNum];
        peers.emplace_back(receiveFolder, syncDir, pId);
        peerIds.push_back(pId);
    }
    
    LOG_INFO("Connecting all peers with each other");
    for (auto& p: peers){
        for (const auto& pid: peerIds){
            p.addPeerId(pid);
        }
    }
    return peers;
}


class Swarm{
  public:
    Swarm() = default;

    Swarm(std::vector<std::bitset<8U>> peerShards){
        _peers = createManyPeers(peerShards);
    }


    Peer& get(const size_t peerIdx){
        size_t i = 0;
        for (auto& p : _peers){
            if(i == peerIdx)
                return p;
            i++;
        }
        LOG_ASSERT(false, "Could not find peer in swarm");
        return *(_peers.begin());
    }


    void cycle(const size_t cycles){
        for(int i = 0; i < cycles; i++){
            for (auto& p: _peers){
                p.cycle();
            }
        }
    }

    ~Swarm(){
        for(auto& p: _peers){
            p.cleanChunks();
            fs::remove_all(p._receiveFolder);
            fs::remove_all(p._syncFolder);
        }
    }

    std::list<Peer> _peers;
};


void testPing(){
    cout << "## Ping" << endl;
    Log::erase();
    
    const fs::path receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    Peer p1(receiveFolderP1, 9002U);
    PeerId p1Id("127.0.0.1", 9002U);
    
    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    Peer p2(receiveFolderP2, 9001U);
    PeerId p2Id("127.0.0.1", 9001U);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    p1.sendPing(p2Id);
    for (int i=0; i<20; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    cout << "Test passed\n";
}


void testSendFileTwoPeers(){
    cout << "## SendFileTwoPeers" << endl;
    Log::erase();
    
    const auto receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    const auto syncDirP1 = fs::current_path().append("../test/p1/sync");
    createDirsRecursive(receiveFolderP1);
    createDirsRecursive(syncDirP1);
    PeerId p1Id("127.0.0.1", 9002U, 2);
    p1Id._accountNum = 2U;
    Peer p1(receiveFolderP1, syncDirP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    const auto syncDirP2 = fs::current_path().append("../test/p2/sync");
    createDirsRecursive(receiveFolderP2);
    createDirsRecursive(syncDirP2);
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    Peer p2(receiveFolderP2, syncDirP2, p2Id);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    const fs::path fileToSend = fs::current_path().append("../test/p1/blob/2/7_1");
    writeSmallFile(fileToSend);
    p1.cleanChunks();
    p2.cleanChunks();

    p1.sendFile(fileToSend);
    for (int i=0; i<200; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    fs::path receivedFile = receiveFolderP2;
    receivedFile /= "2";
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    // cleanup temp files
    fs::remove(receivedFile);
    p1.cleanChunks();
    p2.cleanChunks();

    cout << "Test passed\n";
}


void testRequestFile(){
    cout << "## RequestFile" << endl;
    Log::erase();
    
    const auto receiveFolderP1 = fs::current_path().append("../test/p1/blob");
    const auto syncDirP1 = fs::current_path().append("../test/p1/sync");
    PeerId p1Id("127.0.0.1", 9003U, 1U);
    p1Id._accountNum = 2U;
    p1Id._peerNum = 1U;
    Peer p1(receiveFolderP1, syncDirP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    const auto syncDirP2 = fs::current_path().append("../test/p2/sync");
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    p2Id._peerNum = 2U;
    Peer p2(receiveFolderP2, syncDirP2, p2Id);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    const fs::path fileToSend = fs::current_path().append("../test/p1/blob/2/7_1");
    p1.cleanChunks();
    p2.cleanChunks();

    p2.requestFile(fileToSend);
    for (int i=0; i<200; i++){
        p1.cycle(1);
        p2.cycle(1);
    }

    fs::path receivedFile = receiveFolderP2;
    receivedFile /= "2";
    receivedFile /= fileToSend.stem();
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    // cleanup temp files
    fs::remove(receivedFile);
    p1.cleanChunks();
    p2.cleanChunks();

    cout << "Test passed\n";
}


void testSyncThreePeers(){
    // Peer 0 has a file
    // Peer 1 stores all shards of that file
    // Peer 2 loads file from Peer 5
    cout << "## SyncThreePeers\n";
    Log::erase();
   
    std::vector<std::bitset<8U>> peerShards {std::bitset<8U>("00000000"), std::bitset<8U>("11111111"), std::bitset<8U>("00000000")};
    Swarm s(peerShards);
    writeSmallFile(s.get(0)._syncFolder.string() + "/sampleFile.txt");

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(50);

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(50);

    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleFile.txt";
    fs::path receivedFile = s.get(2)._syncFolder;
    receivedFile /= "sampleFile.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    cout << "Test passed\n";
}


void testSyncLargeFile(){
    // Peer 0 has a large file
    // Peer 1 stores all shards of that file
    // Peer 2 loads file from Peer 5
    cout << "## SyncLargeFile\n";
    Log::erase();
   
    std::vector<std::bitset<8U>> peerShards {std::bitset<8U>("00000000"), std::bitset<8U>("11111111"), std::bitset<8U>("00000000")};
    Swarm s(peerShards);
    writeLargeFile(s.get(0)._syncFolder.string() + "/sampleLarge.txt", 100000);  // 100k

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(500);

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(500);

    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleLarge.txt";
    fs::path receivedFile = s.get(2)._syncFolder;
    receivedFile /= "sampleLarge.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    cout << "Test passed\n";
}


void testManyPeers(){
    cout << "## ManyPeers\n";
    Log::erase();
   
    std::vector<std::bitset<8U>> peerShards {
        std::bitset<8U>("00000000"),
        std::bitset<8U>("00000000"),
        std::bitset<8U>("10000000"),
        std::bitset<8U>("01000000"),
        std::bitset<8U>("00100000"),
        std::bitset<8U>("00010000"),
        std::bitset<8U>("00001000"),
        std::bitset<8U>("00000111")};
    Swarm s(peerShards);
    writeSmallFile(s.get(0)._syncFolder.string() + "/sampleFile.txt");

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(50);

    s.get(1).processDownload(payload.toRawPacket());
    s.cycle(50);

    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleFile.txt";
    fs::path receivedFile = s.get(1)._syncFolder;
    receivedFile /= "sampleFile.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    cout << "Test passed\n";
}


// Currently doesn't work because tree contains duplicate files with identical hashes.  FileTree can't handle this (hashes are keys, so only last is kept)
void testFolders(){
    cout << "## Folders\n";
    Log::erase();
   
    std::vector<std::bitset<8U>> peerShards {
        std::bitset<8U>("00000000"),
        std::bitset<8U>("00000000"),
        std::bitset<8U>("11111111")};
    Swarm s(peerShards);
    std::vector<std::string> filenames = {std::string("/level1.txt"), std::string("/b/level2.txt"), std::string("/b/c/level3.txt")};
    for (const auto& f: filenames)
        writeSmallFile(s.get(0)._syncFolder.string() + f);

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    LOG_ASSERT(false, "***");
    s.cycle(50);

    s.get(1).processDownload(payload.toRawPacket());
    s.cycle(50);


    for (const auto& f: filenames){
        fs::path sendFile = s.get(0)._syncFolder;
        sendFile += f;
        fs::path receivedFile = s.get(1)._syncFolder;
        receivedFile += f;
        const bool filesAreSame = fileCompare(sendFile, receivedFile);
        LOG_ASSERT(filesAreSame, "Send file does not match received");
    }

    cout << "Test passed\n";
}


void testPeer(){
    cout << "\n### Peer" << endl;
    testPing();
    testSendFileTwoPeers();
    testRequestFile();
    testSyncThreePeers();
    testManyPeers();
//    testFolders();  // todo: fixme
    testSyncLargeFile();
}

