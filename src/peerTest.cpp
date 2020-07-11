#include "peerTest.hpp"
#include "peer.hpp"
#include "log.hpp"
#include "hash.hpp"
#include "util.hpp"

using namespace std;
namespace fs = filesystem;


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
    PeerId p1Id("127.0.0.1", 9002U, 2);
    p1Id._accountNum = 2U;
    Peer p1(receiveFolderP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    Peer p2(receiveFolderP2, p2Id);

    p1.addPeerId(p2Id);
    p2.addPeerId(p1Id);

    const fs::path fileToSend = fs::current_path().append("../test/p1/blob/2/7_1");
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
    PeerId p1Id("127.0.0.1", 9003U, 1U);
    p1Id._accountNum = 2U;
    p1Id._peerNum = 1U;
    Peer p1(receiveFolderP1, p1Id);

    const auto receiveFolderP2 = fs::current_path().append("../test/p2/blob");
    PeerId p2Id("127.0.0.1", 9004U, 1U);
    p2Id._accountNum = 2U;
    p2Id._peerNum = 2U;
    Peer p2(receiveFolderP2, p2Id);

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
    // Peer 4 has a file
    // Peer 5 stores all shards of that file
    // Peer 6 loads file from Peer 5
    cout << "## SyncThreePeers\n";
    Log::erase();

    LOG_INFO("Peer 4");
    const auto receiveFolderP4 = fs::current_path().append("../test/p4/blob");
    PeerId p4Id("127.0.0.1", 9014U);
    p4Id._accountNum = 4U;
    p4Id._peerNum = 4U;
    Peer p4(receiveFolderP4, p4Id);
    auto syncDir = fs::current_path().append("../test/p4/sync");
    p4._syncFolder = syncDir;

    LOG_INFO("Peer 5");
    const auto receiveFolderP5 = fs::current_path().append("../test/p5/blob");
    auto shards = std::bitset<8U>();
    shards.set();
    PeerId p5Id("127.0.0.1", 9015U, shards);  // peer 5 stores all shards.  Other peers store none
    p5Id._accountNum = 4U;
    p5Id._peerNum = 5U;
    Peer p5(receiveFolderP5, p5Id);

    LOG_INFO("Peer 6");
    const auto receiveFolderP6 = fs::current_path().append("../test/p6/blob");
    PeerId p6Id("127.0.0.1", 9016U);
    p6Id._accountNum = 4U;
    p6Id._peerNum = 6U;
    Peer p6(receiveFolderP6, p6Id);
    auto syncDir6 = fs::current_path().append("../test/p6/sync");
    p6._syncFolder = syncDir6;

    p4.addPeerId(p5Id);
    p5.addPeerId(p4Id);
    p5.addPeerId(p6Id);
    p6.addPeerId(p5Id);

    fs::remove_all(receiveFolderP4);
    fs::remove_all(receiveFolderP5);
    fs::remove_all(receiveFolderP6);
    fs::remove_all(syncDir6);

    UdpPayloadUploadDownloadDir payload;
    p4.processUpload(payload.toRawPacket());
    for (int cycles = 0; cycles < 50; cycles++){
        p4.cycle();
        p5.cycle();
    }

    p6.processDownload(payload.toRawPacket());
    for (int cycles = 0; cycles < 50; cycles++){
        p5.cycle();
        p6.cycle();
    }


    fs::path sendFile = syncDir;
    sendFile /= "sampleFile.txt";
    fs::path receivedFile = syncDir6;
    receivedFile /= "sampleFile.txt";
    const bool filesAreSame = fileCompare(sendFile, receivedFile);
    LOG_ASSERT(filesAreSame, "Send file does not match received");

    cout << "Test passed\n";
}


void testPeer(){
    cout << "\n### Peer" << endl;
    testPing();
    testSendFileTwoPeers();
    testRequestFile();
    testSyncThreePeers();
}

