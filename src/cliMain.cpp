
#include "cli.hpp"

#include <iostream>
#include <bitset>


int main(int argc, char* argv[]) {
    if (5 != argc){
	std::cout << "arglist: [receivePort] [shards]\n";
	std::cout << "eg: ./sib 9001 11110000\n\n";
	return 0;
    }

    std::cout << "\nArgs\n";
    const int receivePort = std::stoi(std::string(argv[1]));
    std::cout << "  Receive port: " << receivePort << std::endl;
    const std::bitset<8U> shards{std::string(argv[2])};
    std::cout << "  Shards: " << shards.to_string() << std::endl;
    const int peerNum = std::stoi(std::string(argv[3]));
    std::cout << "  Peer Num: " << peerNum << std::endl;
    const int accountNum = std::stoi(std::string(argv[4]));
    std::cout << "  Account Num: " << accountNum << std::endl;

    return cli(receivePort, shards, peerNum, accountNum);
}

