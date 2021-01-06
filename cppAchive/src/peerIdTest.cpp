#include "peerIdTest.hpp"
#include "testFixture.hpp"
#include "peerId.hpp"
#include <iostream>
#include <fstream>


void testReadFromJson(){
    testSetup("ReadFromJson");
    const auto jsonPath = cwd().append("test/test.json");
    createDirsRecursive(cwd().append("test"));
    std::ofstream jsonFile(jsonPath, std::ios::out);
    jsonFile << R"([{"ip":"127.0.0.1", "port":10, "shards":"11110000", "peerNum":12},
                    {"ip":"127.0.0.2", "port":13, "shards":"00001111", "peerNum":14}])";
    jsonFile.close();
    const auto peerIds = PeerId::readFromJson(jsonPath);
    LOG_ASSERT(peerIds.size()==2, "Parsed peer IDs wrong size");
    LOG_ASSERT(peerIds[0]._port == 10, "Parsed port incorrect");
    LOG_ASSERT(!peerIds[0]._shards[0], "Parsed shard incorrect");  // string reads right to left
    LOG_ASSERT(peerIds[1]._peerNum == 14, "Parsed peerNum incorrect");
    LOG_ASSERT(peerIds[1]._shards[0], "Parsed shard incorrect");
    testTearDown();
}

void testWriteToJson(){
    testSetup("WriteToJson");
    const auto jsonPath = cwd().append("test/test.json");
    createDirsRecursive(cwd().append("test"));
    PeerId p1("127.0.0.3", 15, std::bitset<MAX_SHARDS>("10101010"), 16);
    std::vector<PeerId> pvecOut;
    pvecOut.push_back(p1);
    PeerId::writeToJson(pvecOut, jsonPath);

    const auto pvecIn = PeerId::readFromJson(jsonPath);
    LOG_ASSERT(pvecIn[0]._port == 15, "Parsed port incorrect");
    testTearDown();
}

void testPeerId(){
    std::cout << "\n### PeerId\n";
    testReadFromJson();
    testWriteToJson();
}
