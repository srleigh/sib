#include "swarm.hpp"
#include "log.hpp"
#include "fileUtil.hpp"
#include <list>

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


Swarm::Swarm(const int numPeers){
    auto peerIds = PeerId::createDefaultPeerIds(numPeers);
    _peers = createManyPeers(peerIds);
}


Peer& Swarm::get(const size_t peerIdx){
    size_t i = 0;
    for (auto& p : _peers){
        if(i == peerIdx)
            return p;
        i++;
    }
    LOG_ASSERT(false, "Could not find peer in swarm");
    return *(_peers.begin());
}


void Swarm::cycle(const size_t cycles){
    for(int i = 0; i < cycles; i++)
        for (auto& p: _peers)
            p.cycle();
}

Swarm::~Swarm(){
    for(auto& p: _peers){
        p.cleanChunks();
        fs::remove_all(p._syncFolder);
    }
}
