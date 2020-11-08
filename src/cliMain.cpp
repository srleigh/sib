#include "cli.hpp"
#include "client.hpp"

#include "cxxopts.hpp"
#include <iostream>
#include <bitset>
#include <string>
#include <filesystem>


int main(int argc, char* argv[]) {
    cxxopts::Options options("sib", "Backup files on friends' computers");
    options.add_options()
        ("r,server", "start server")
        ("p,port", "Receiving port", cxxopts::value<int>()->default_value("9000"))
        ("s,shards", "Shards eg. 11110000", cxxopts::value<std::string>())
        ("c,command", "Command [exit,...]", cxxopts::value<std::string>())
        ("n,peer-num", "Peer number", cxxopts::value<int>()->default_value("1"))
        ("f,folder", "Sync folder", cxxopts::value<std::string>()->default_value("./sync"))
        ("b,blob", "Blob folder", cxxopts::value<std::string>()->default_value("./blob"))
        ("h,help", "Print usage")
        ;
    auto result = options.parse(argc, argv);

    if (result.count("help"))
    {
        std::cout << options.help() << std::endl;
        return 0;
    } else if(result.count("server")){
        std::cout << "\nStarting server\n";
        std::cout << "Args\n";
        const int receivePort = result["port"].as<int>();
        std::cout << "  Receive port: " << receivePort << std::endl;
        const std::bitset<8U> shards{result["shards"].as<std::string>()};
        std::cout << "  Shards: " << shards.to_string() << std::endl;
        const int peerNum = result["peer-num"].as<int>();
        std::cout << "  Peer Num: " << peerNum << std::endl;
        const int accountNum = 1;
        const auto receiveFolder = std::filesystem::current_path().append("sibTemp/blob");
        const auto syncDir = std::filesystem::current_path().append("sibTemp/sync");

        PeerId pId("127.0.0.1", receivePort);
        pId._accountNum = accountNum;
        pId._peerNum = peerNum;
        pId._shards = shards;
        return runServer(pId, receiveFolder, syncDir, {}, 100000);
    }
    else{ 
        std::cout << "\nStarting client\n";
        std::cout << "Args\n";
        const std::string command = result["command"].as<std::string>();
        std::cout << "  Command: " << command << std::endl;
        const int receivePort = 9001;
        std::cout << "  Receive port: " << receivePort << std::endl;
        const int peerPort = result["port"].as<int>();
        std::cout << "  Peer port: " << peerPort << std::endl;
        const std::string peerIp = "127.0.0.1";
        std::cout << "  Peer Ip: " << peerIp << std::endl;
        return runClient(receivePort, peerPort, command);
    }
}

