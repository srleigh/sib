#include "cli.hpp"
#include "fileUtil.hpp"
#include "peer.hpp"
#include "log.hpp"
#include "util.hpp"
#include "cxxopts.hpp"

#include <iostream>
#include <thread>

int cliMain(int argc, const char* argv[]){
    cxxopts::Options options("sib", "Backup files on friends' computers");
    options.add_options()
        ("r,server", "start server")
        ("p,port", "Receiving port", cxxopts::value<int>()->default_value("9000"))
        ("s,shards", "Shards eg. 11110000", cxxopts::value<std::string>())
        ("c,command", "Command [exit, upload, ...]", cxxopts::value<std::string>())
        ("n,peer-num", "Peer number", cxxopts::value<int>()->default_value("1"))
        ("f,folder", "Sync folder", cxxopts::value<std::string>()->default_value("./sync"))
        ("l,log", "Log level", cxxopts::value<std::string>()->default_value("info"))
        ("h,help", "Print usage")
        ;
    auto args = options.parse(argc, argv);

    if (args.count("help"))
    {
        std::cout << options.help() << std::endl;
        return 0;
    } else if(args.count("server")){
        std::cout << "\nStarting server\n";
        std::cout << "Args\n";
        const int receivePort = args["port"].as<int>();
        std::cout << "  Receive port: " << receivePort << std::endl;
        const std::bitset<8U> shards{args["shards"].as<std::string>()};
        std::cout << "  Shards: " << shards.to_string() << std::endl;
        const int peerNum = args["peer-num"].as<int>();
        std::cout << "  Peer Num: " << peerNum << std::endl;
        const int accountNum = 1;
        const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");
        if(args["log"].as<std::string>() == "info"){
            //Log::alwaysFlush();
        }

        PeerId pId("127.0.0.1", receivePort);
        pId._accountNum = accountNum;
        pId._peerNum = peerNum;
        pId._shards = shards;
        return runServer(pId, syncDir, {}, 100000);
    } else{ 
        std::cout << "\nStarting client\n";
        std::cout << "Args\n";
        const std::string command = args["command"].as<std::string>();
        std::cout << "  Command: " << command << std::endl;
        const int receivePort = 9001;
        std::cout << "  Receive port: " << receivePort << std::endl;
        const int peerPort = args["port"].as<int>();
        std::cout << "  Peer port: " << peerPort << std::endl;
        const std::string peerIp = "127.0.0.1";
        std::cout << "  Peer Ip: " << peerIp << std::endl;
        return runClient(receivePort, peerPort, command);
    }
}

int runServer(
        const PeerId& myPeerId,
        const std::filesystem::path& syncDir,
        const std::vector<PeerId>& peers,
        const int cycles){
    Log::erase();
    LOG_INFO("Starting server...");
    LOG_INFO("Creating temp directories...");
    createDirsRecursive(syncDir);
    std::filesystem::remove_all(syncDir);

    LOG_INFO("Initializing peer...");
    Peer peer(syncDir, myPeerId);

    if (peers.size() == 0){
        std::vector<PeerId> defaultPeers;
        defaultPeers.emplace_back("127.0.0.1", 9511, std::bitset<MAX_SHARDS>("11000000"), 1);
        defaultPeers.emplace_back("127.0.0.1", 9512, std::bitset<MAX_SHARDS>("00110000"), 2);
        defaultPeers.emplace_back("127.0.0.1", 9513, std::bitset<MAX_SHARDS>("00001110"), 3);
        defaultPeers.emplace_back("127.0.0.1", 9514, std::bitset<MAX_SHARDS>("00000001"), 4);
        const auto peerIdJsonPath = createPath({syncDir.string() , ".sib", "peerIds.json"});
        PeerId::writeToJson(defaultPeers, peerIdJsonPath);
        for (const auto& p : defaultPeers)
            peer.addPeerId(p);
    }
    else{
        for (const auto& p : peers)
            peer.addPeerId(p);
    }

    LOG_INFO("Running peer...");
    for (int currentCycle = 0; currentCycle < cycles; currentCycle++){
        const int ret = peer.cycle();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (ret !=0){
            return ret;
        }
    }

    LOG_INFO("Closing...");
    return 0;
}


int runClient(const int receivePort, const int peerPort, const std::string& command){
    Client client(receivePort);
    PeerId pId("127.0.0.1", peerPort);
    client.setPeer(pId);
    if(command == "exit"){
        client.sendExitCommand();
    } else if (command == "upload"){
        client.sendUploadCommand();
    }
    return 0;
}


Client::Client(const int receivePort){
    _net.bindSockets(receivePort);
}


void Client::setPeer(const PeerId& peerId){
    _peerId = peerId;
}


void Client::sendUploadCommand(){
    UdpPayloadUploadDownloadDir payload;
    payload._command =  Command::UploadDir;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_INFO("Client sent upload command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_INFO("Client failed to send upload command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}

void Client::sendDownloadCommand(){
    UdpPayloadUploadDownloadDir payload;
    payload._command =  Command::DownloadDir;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_INFO("Client sent download command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_INFO("Client failed to send download command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}

void Client::sendExitCommand(){
    UdpPayloadExit payload;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_INFO("Client sent exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_INFO("Client failed to send exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}
