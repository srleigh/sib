
#include "cli.hpp"
#include "client.hpp"

#include <iostream>
#include <bitset>
#include <string>


void printHelp(){
    std::cout << "arglist: server [receivePort] [shards] [peerNum] [accountNum]\n";
    std::cout << "eg: ./sib server 9001 11110000 1 1\n\n";
    std::cout << "arglist: client [receivePort] [peerNum] [accountNum]\n";
    std::cout << "eg: ./sib client 9001 1 1\n\n";
}

int main(int argc, char* argv[]) {

    if (argc < 2){
        printHelp();
        return 0;
    }
    if(std::string(argv[1]) == "server"){
        std::cout << "\nStarting server\n";
        std::cout << "Args\n";
        const int receivePort = std::stoi(std::string(argv[2]));
        std::cout << "  Receive port: " << receivePort << std::endl;
        const std::bitset<8U> shards{std::string(argv[3])};
        std::cout << "  Shards: " << shards.to_string() << std::endl;
        const int peerNum = std::stoi(std::string(argv[4]));
        std::cout << "  Peer Num: " << peerNum << std::endl;
        const int accountNum = 1;
        return runServer(receivePort, shards, peerNum, accountNum, 100000);
    }
    if(std::string(argv[1]) == "client"){
        std::cout << "\nStarting client\n";
        std::cout << "Args\n";
        const std::string command = std::string(argv[2]);
        std::cout << "  Command: " << command << std::endl;
        const int receivePort = 9001;
        std::cout << "  Receive port: " << receivePort << std::endl;
        const int peerPort = 9000;
        std::cout << "  Peer port: " << peerPort << std::endl;
        const std::string peerIp = "127.0.0.1";
        std::cout << "  Peer Ip: " << peerIp << std::endl;
        return runClient(receivePort, peerPort, command);
    }
    printHelp();
    return 0;
}

