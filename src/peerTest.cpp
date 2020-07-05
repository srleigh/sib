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



void testPeer(){
    cout << "\n### Peer" << endl;
    testPing();
    testSendFileTwoPeers();
    testRequestFile();
}

