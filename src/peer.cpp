
#include "peer.hpp"
#include "log.hpp"
#include "uv.h"

#include <iostream>
#include <chrono>
#include <thread>

using namespace std;
namespace fs = filesystem;

decltype(Peer::_dataIn) Peer::_dataIn;
decltype(Peer::_dataOut) Peer::_dataOut;

Peer::Peer(){
    _pLoop = uv_default_loop();
}

void Peer::sendFile(const fs::path path){

}

void Peer::receiveFile(const fs::path path){

}



void Peer::connect(){
}

void Peer::cycle(unsigned int cycles){
    for (unsigned int i = 0; i < cycles; i++){
        uv_run(_pLoop, UV_RUN_NOWAIT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void Peer::allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
    Peer::_dataIn.push({});
    buf->base = Peer::_dataIn.back().data();
    buf->len = Peer::MAX_UPD_PACKET_SIZE;
}

void Peer::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
//    cout << "receive\n";
//    for (int i = 0; i<buf->len; i++){
//        cout << "["<<i<<"]: " << static_cast<int>(buf->base[i]) << endl;
//    }
}

void Peer::processSendUdp(uv_udp_send_t* req, int status){
    cout << "send\n";
}

void Peer::sendPing(){
    UdpPingPayload payload;
    payload._version = 0U;
    payload._command = Command::Ping;
    payload._pingNum = 1U;

    UdpRawPacket packet = payload.toRawPacket();
    sendPacket(packet);
}

Command Peer::getPacketCommand(const UdpRawPacket& packet){
    return static_cast<Command>(packet[1]);
}

void Peer::sendPacket(UdpRawPacket& packet){
    uv_buf_t msg;
    msg.base = packet.data();
    msg.len = Peer::MAX_UPD_PACKET_SIZE;

    uv_udp_send_t send_req;
    struct sockaddr_in to_addr;
    uv_ip4_addr("127.0.0.1", Peer::RECEIVE_PORT, &to_addr);
    uv_udp_send(&send_req, &_sendSocket, &msg, 1, (const struct sockaddr *)&to_addr, Peer::processSendUdp);
}

void Peer::bindSockets(){
    // receive
    uv_udp_init(_pLoop, &_recvSocket);
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", Peer::RECEIVE_PORT, &recv_addr);
    const int rBindResult = uv_udp_bind(&_recvSocket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(rBindResult == 0, "Could not bind recieve port");
    uv_udp_recv_start(&_recvSocket, Peer::allocInBuf, Peer::processNewUdp);

    // send
    uv_udp_init(_pLoop, &_sendSocket);
    struct sockaddr_in send_addr;
    uv_ip4_addr("0.0.0.0", 0, &send_addr);   // random port
    const int sBindResult = uv_udp_bind(&_sendSocket, (const struct sockaddr *)&send_addr, UV_UDP_REUSEADDR);
    LOG_ASSERT(sBindResult == 0, "Could not bind send port");
    cout << "bound\n";
}



vector<char> myDataIn;
vector<char> myDataOut;

static void my_alloc_cb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
    buf->base = static_cast<char*>(myDataIn.data());
    buf->len = suggested_size;
}

static void my_udp_recv_cb(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    cout << "\ndata received\n";
    for (int i = 0; i < nread; i++){
        cout << "[" << i << "]: " << static_cast<int>(buf->base[i]) << endl;
    }
}

static void my_udp_send_cb(uv_udp_send_t* req, int status){}

void testUvUdpSockets(){
    cout << "## testUvUdpSockets" << endl;
    Log::erase();

    uv_loop_t *loop;
    uv_udp_t send_socket;
    uv_udp_t recv_socket;
    myDataIn.clear();
    myDataOut.clear();
    myDataIn.resize(10);
    myDataOut.resize(10);
    loop = uv_default_loop();

    uv_udp_init(loop, &recv_socket);
    struct sockaddr_in recv_addr;
    uv_ip4_addr("0.0.0.0", 9000, &recv_addr);
    int result = uv_udp_bind(&recv_socket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    cout << endl << "receive socket bind result: " << result << endl;
    uv_udp_recv_start(&recv_socket, my_alloc_cb, my_udp_recv_cb);

    uv_udp_send_t send_req;
    for (char i = 0; i < 10; i++) myDataOut[i]=i;
    uv_buf_t msg;
    msg.base = static_cast<char*>(myDataOut.data());
    msg.len = 10;

    uv_udp_init(loop, &send_socket);
    struct sockaddr_in send_addr1;
    uv_ip4_addr("0.0.0.0", 0, &send_addr1);
    result = uv_udp_bind(&send_socket, (const struct sockaddr *)&send_addr1, UV_UDP_REUSEADDR);
    cout << endl << "send socket bind result: " << result << endl;
    struct sockaddr_in to_addr;
    uv_ip4_addr("127.0.0.1", 9000, &to_addr);
    uv_udp_send(&send_req, &send_socket, &msg, 1, (const struct sockaddr *)&to_addr, my_udp_send_cb);

    for (int i = 0; i < 10; i++){
        uv_run(loop, UV_RUN_NOWAIT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    LOG_ASSERT(myDataIn == myDataOut, "Data not sent through socket");
}


void testPing(){
    cout << "## Ping" << endl;
    Log::erase();

    Peer::_dataIn.empty();
    Peer::_dataOut.empty();
    cout << "Packets received: " << Peer::_dataIn.size() << endl;
    Peer p;
    p.bindSockets();
    p.sendPing();
    p.cycle(10);
    cout << "Packets received: " << Peer::_dataIn.size() << endl;
    cout << "Command of first packet: " << static_cast<int>(Peer::_dataIn.front()[1]) << endl;
}

void testConnect(){
    cout << "## Connect" << endl;
    Log::erase();

    Peer p;
    p.connect();
}

void testPeer(){
    cout << "\n\n### Peer" << endl;
    testConnect();
    testUvUdpSockets();
    testPing();
}
