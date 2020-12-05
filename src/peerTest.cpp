#include "peerTest.hpp"
#include "fileUtil.hpp"
#include "peer.hpp"
#include "log.hpp"
#include "hash.hpp"
#include "util.hpp"
#include "testFixture.hpp"

#include <cstdlib>
#include <iostream>

using namespace std;
namespace fs = filesystem;


std::list<Peer> createManyPeers(std::vector<PeerId> peerIds){
    LOG_INFO("Creating " + std::to_string(peerIds.size()) + " peers");
    auto testFolder = fs::current_path().append("test");
    fs::remove_all(testFolder);
    std::list<Peer> peers;
    for (int pNum = 0; pNum < peerIds.size(); pNum++){
        const auto syncDir = cwd().append("test/p" + std::to_string(pNum) + "/sync");
        createDirsRecursive(syncDir);
        fs::remove_all(syncDir);
        createDirsRecursive(createPath({syncDir.string(), ".sib/blob"}));
        PeerId::writeToJson(peerIds, createPath({syncDir.string(), ".sib/2"}));
        peers.emplace_back(syncDir, pNum);
    }
    return peers;
}


class Swarm{
  public:
    Swarm() = default;

    Swarm(const int numPeers){
        auto peerIds = PeerId::createDefaultPeerIds(numPeers);
        _peers = createManyPeers(peerIds);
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
        for(int i = 0; i < cycles; i++)
            for (auto& p: _peers)
                p.cycle();
    }

    ~Swarm(){
        for(auto& p: _peers){
            p.cleanChunks();
            fs::remove_all(p._syncFolder);
        }
    }

    std::list<Peer> _peers;
};


void testPing(){
    testSetup("Ping");

    Swarm swarm{2};
    swarm.get(0).sendPing(swarm.get(1).getPeerId());
    swarm.cycle(20);

    testTearDown();
}


void testSendChunkTwoPeers(){
    testSetup("SendChunkTwoPeers");

    Swarm swarm{2};
    const auto fileToSend = createPath({swarm.get(0)._syncFolder.string(), ".sib/blob/1/7_1"});
    writeRandomFile(fileToSend);
    swarm.get(0).sendChunk(fileToSend, swarm.get(1).getPeerId(), 0);
    swarm.cycle(200);
    
    const auto receivedFile = createPath({swarm.get(1)._syncFolder.string(), ".sib/blob/1/7_1"});
    const bool filesAreSame = fileCompare(fileToSend, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    testTearDown();
}


void testSyncThreePeers(){
    // Peer 0 has a file
    // Peer 1 stores all shards of that file
    // Peer 2 loads file from Peer 1
    testSetup("SyncThreePeers");
   
    Swarm s{3};
    const auto sendFile = createPath(s.get(0)._syncFolder, "/sampleFile.txt");
    writeRandomFile(sendFile);

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(200);

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(200);

    const auto receivedFile = createPath(s.get(2)._syncFolder, "/sampleFile.txt");
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    testTearDown();
}


void testSyncLargeFile(){
    // Peer 0 has a large file
    // Peer 1 stores all shards of that file
    // Peer 2 loads file from Peer 1
    testSetup("SyncLargeFile");
   
    Swarm s{3};
    writeRandomFile(s.get(0)._syncFolder.string() + "/sampleLarge.txt", 100000);  // 100k

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(1500);

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(1500);

    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleLarge.txt";
    fs::path receivedFile = s.get(2)._syncFolder;
    receivedFile /= "sampleLarge.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    testTearDown();
}


void testManyPeers(){
    testSetup("ManyPeers");
   
    Swarm s{8};
    writeRandomFile(s.get(0)._syncFolder.string() + "/sampleFile.txt");

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(50);

    s.get(1).processDownload(payload.toRawPacket());
    s.cycle(100);

    fs::path sendFile = s.get(0)._syncFolder;
    sendFile /= "sampleFile.txt";
    fs::path receivedFile = s.get(1)._syncFolder;
    receivedFile /= "sampleFile.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    testTearDown();
}


void testFolders(){
    testSetup("Folders");
   
    Swarm s{3};
    std::vector<std::string> filenames = {std::string("/level1.txt"), std::string("/b/level2.txt"), std::string("/b/c/level3.txt")};
    for (const auto& f: filenames)
        writeRandomFile(s.get(0)._syncFolder.string() + f);

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(200);

    s.get(2).processDownload(payload.toRawPacket());
    s.cycle(200);

    for (const auto& f: filenames){
        fs::path sendFile = s.get(0)._syncFolder;
        sendFile += f;
        fs::path receivedFile = s.get(2)._syncFolder;
        receivedFile += f;
        const bool filesAreSame = fileCompare(sendFile, receivedFile);
        LOG_ASSERT(filesAreSame, "Send file does not match received");
    }

    testTearDown();
}


void testCreatePeerJson(){
    testSetup("CreatePeerJson");

    PeerId pId("127.0.0.1", 9002U);
    pId._accountNum = 4U;
    pId._peerNum = 1U;
    pId._shards = std::bitset<8U>{"11110011"};

    std::vector<PeerId> peerIds;
    peerIds.push_back(pId);
    const auto syncFolderP1 = cwd().append("test/p1");
    const auto peerIdFilePath = createPath({syncFolderP1.string(), ".sib/2"});
    PeerId::writeToJson(peerIds, peerIdFilePath);
    
    Peer p1{syncFolderP1, 1U};

    testTearDown();
}


void testVerify(){
    testSetup("Verify");

    Swarm s{3};
    writeRandomFile(s.get(0)._syncFolder.string() + "/sampleFile.txt");

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(200);

    s.get(0).sendVerify();
    LOG_ASSERT(!s.get(0).areAllShardsVerified(), "All shards are verified even though verification messages were never sent");
    s.cycle(200);

    LOG_ASSERT(s.get(0).areAllShardsVerified(), "Could not verify that all shards were saved");

    testTearDown();
}


void testClean(){
    testSetup("Clean");

    Swarm s{3};
    writeRandomFile(s.get(0)._syncFolder.string() + "/sampleFile.txt");

    UdpPayloadUploadDownloadDir payload;
    s.get(0).processUpload(payload.toRawPacket());
    s.cycle(200);

    int fileCountBefore = 0;
    for (const auto& f : fs::directory_iterator(createPath(s.get(0)._syncFolder, "/.sib/blob/1/")))
        fileCountBefore++;

    s.get(0).sendClean();
    s.cycle(200);

    int fileCountAfter = 0;
    for (const auto& f : fs::directory_iterator(createPath(s.get(0)._syncFolder, "/.sib/blob/1/")))
        fileCountAfter++;
    LOG_ASSERT(fileCountAfter < fileCountBefore, "No files were removed");

    testTearDown();
}


void testPeer(){
    cout << "\n### Peer\n";
    testCreatePeerJson();
    testPing();
    testSendChunkTwoPeers();
    testSyncThreePeers();
    testManyPeers();
    testFolders();
    testSyncLargeFile();
    testVerify();
    testClean();
}

