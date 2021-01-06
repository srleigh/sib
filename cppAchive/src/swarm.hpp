#pragma once
#include "peer.hpp"
#include <list>


std::list<Peer> createManyPeers(std::vector<PeerId> peerIds);

class Swarm{
  public:
    Swarm() = default;

    Swarm(const int numPeers);

    Peer& get(const size_t peerIdx);

    void cycle(const size_t cycles);

    ~Swarm();

    std::list<Peer> _peers;
};
