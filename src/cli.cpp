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
        ("s,server", "start server")
        ("p,port", "Receiving port", cxxopts::value<int>()->default_value("9000"))
        ("c,command", "Command [exit, upload, download]", cxxopts::value<std::string>())
        ("n,peer-num", "Peer number", cxxopts::value<int>()->default_value("0"))
        ("f,folder", "Sync folder", cxxopts::value<std::string>()->default_value("./sync"))
        ("l,log", "Log level [debug, info, usermsg, error, none]", cxxopts::value<std::string>()->default_value("usermsg"))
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
        const int peerNum = args["peer-num"].as<int>();
        std::cout << "  Peer Num: " << peerNum << std::endl;
        const auto syncDir = std::filesystem::path{args["folder"].as<std::string>()};
        std::cout << "  Sync dir: " << syncDir.string() << std::endl;
        const std::string logLevel = args["log"].as<std::string>();
        std::cout << "  Log level: " << logLevel << std::endl;

        if(logLevel == "debug"){
            Log::setLogLevel(LogLevel::Debug);
        }
        else if(logLevel == "info"){
            Log::setLogLevel(LogLevel::Info);
        }
        else if(logLevel == "usermsg"){
            Log::setLogLevel(LogLevel::UserMsg);
        }
        else if(logLevel == "error"){
            Log::setLogLevel(LogLevel::Error);
        }
        else if(logLevel == "none"){
            Log::setLogLevel(LogLevel::None);
        }
        if(logLevel != "none")
            Log::alwaysFlush();

        return runServer(peerNum, syncDir, {}, 100000);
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


int runServer(const int myPeerNum, const std::filesystem::path& syncDir,
        const std::vector<PeerId>& peerIds, const int cycles){
    Log::erase();
    LOG_USRMSG("Starting server...");
    LOG_USRMSG("Creating temp directories...");
    createDirsRecursive(createPath({syncDir.string(), ".sib"}));

    LOG_USRMSG("Initializing peer...");
    const auto peerIdJsonPath = createPath({syncDir.string() , ".sib", "2"});
    if(peerIds.size() != 0){
        PeerId::writeToJson(peerIds, peerIdJsonPath);
    }
    else if(std::filesystem::exists(peerIdJsonPath)){
        LOG_USRMSG("Found existing peer ID json");
    }
    else {
        LOG_USRMSG("Using testing default of four peers");
        auto defaultPeers = PeerId::createDefaultPeerIds(4);
        PeerId::writeToJson(defaultPeers, peerIdJsonPath);
    }
    Peer peer(syncDir, myPeerNum);

    LOG_USRMSG("Running peer...");
    for (int currentCycle = 0; currentCycle < cycles; currentCycle++){
        const int ret = peer.cycle();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (ret !=0)
            break;
    }

    LOG_USRMSG("Closing...");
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
    } else if (command == "download"){
        client.sendDownloadCommand();
    } else if (command == "verify"){
        client.sendVerifyCommand();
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
        LOG_USRMSG("Client sent upload command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_USRMSG("Client failed to send upload command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}


void Client::sendDownloadCommand(){
    UdpPayloadUploadDownloadDir payload;
    payload._command =  Command::DownloadDir;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_USRMSG("Client sent download command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_USRMSG("Client failed to send download command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}


void Client::sendVerifyCommand(){
    UdpPayloadVerify payload;
    payload._verifyStatus = UdpPayloadVerify::VerifyStatus::SendRequests;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_USRMSG("Client sent verify command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_USRMSG("Client failed to verify exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}


void Client::sendExitCommand(){
    UdpPayloadExit payload;
    auto rawPacket = payload.toRawPacket();
    const int bytesSent = _net.sendPacket(rawPacket, _peerId);
    if(bytesSent == MAX_UPD_PACKET_SIZE){
        LOG_USRMSG("Client sent exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
    else{
        LOG_USRMSG("Client failed to send exit command to " + _peerId._ip + ":" + std::to_string(_peerId._port));
    }
}


