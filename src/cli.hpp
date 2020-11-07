#pragma once
#include <bitset>

int runServer(int receivePort, std::bitset<8U> shards, int peerNum, int accountNum, int cycles = 1U);
