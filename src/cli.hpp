#pragma once
#include <bitset>
#include <filesystem>

int runServer(int receivePort,
        std::bitset<8U> shards,
        int peerNum,
        int accountNum,
        const std::filesystem::path& receiveFolder,
        const std::filesystem::path& syncDir,
        int cycles = 1U);

int runClient(int receivePort, int peerPort, const std::string& command);
