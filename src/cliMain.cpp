
#include "cli.hpp"
#include "client.hpp"

#include <iostream>
#include <bitset>
#include <string>


int main(int argc, char* argv[]) {

    if(std::string(argv[1]) == "server"){
        std::cout << "\nStarting server\n";
        std::cout << "Args\n";
        const int receivePort = std::stoi(std::string(argv[2]));
        std::cout << "  Receive port: " << receivePort << std::endl;
        const std::bitset<8U> shards{std::string(argv[3])};
        std::cout << "  Shards: " << shards.to_string() << std::endl;
        const int peerNum = std::stoi(std::string(argv[4]));
        std::cout << "  Peer Num: " << peerNum << std::endl;
        const int accountNum = std::stoi(std::string(argv[5]));
        std::cout << "  Account Num: " << accountNum << std::endl;
        return runServer(receivePort, shards, peerNum, accountNum);
    }
    else if(std::string(argv[1]) == "client"){
        std::cout << "\nStarting client\n";
        std::cout << "Args\n";
        const int receivePort = std::stoi(std::string(argv[2]));
        std::cout << "  Receive port: " << receivePort << std::endl;
        const int peerNum = std::stoi(std::string(argv[3]));
        std::cout << "  Peer num: " << peerNum << std::endl;
        const int accountNum = std::stoi(std::string(argv[4]));
        std::cout << "  Account num: " << accountNum << std::endl;
        const int peerPort = std::stoi(std::string(argv[5]));
        std::cout << "  Peer port: " << accountNum << std::endl;
        const std::string peerIp = std::string(argv[6]);
        std::cout << "  Peer Ip: " << peerIp << std::endl;

        Client client(receivePort);
        PeerId pId(peerIp, peerPort);
        client.setPeer(pId);
        client.sendExitCommand();
    }
    else{
	std::cout << "arglist: server [receivePort] [shards] [peerNum] [accountNum]\n";
	std::cout << "eg: ./sib server 9001 11110000 1 1\n\n";
	std::cout << "arglist: client [receivePort] [peerNum] [accountNum]\n";
	std::cout << "eg: ./sib client 9001 1 1\n\n";
	return 0;
    }
}

