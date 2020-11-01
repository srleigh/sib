#pragma once
#include <bitset>

int cli(const int receivePort, const std::bitset<8U> shards, const int peerNum, const int accountNum);

void testCli();
