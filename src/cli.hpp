#pragma once
#include "net.hpp"
#include <bitset>
#include <filesystem>
#include <vector>

int runServer(
        const PeerId& myPeerId,
        const std::filesystem::path& receiveFolder,
        const std::filesystem::path& syncDir,
        const std::vector<PeerId>& peers = {},
        int cycles = 1U);

int runClient(int receivePort, int peerPort, const std::string& command);
