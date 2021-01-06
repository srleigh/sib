
#include "uvUdpTest.hpp"
#include "uv.h"
#include "log.hpp"
#include "testFixture.hpp"

#include <vector>
#include <iostream>
#include <thread>


using namespace std;


vector<char> myDataIn;
vector<char> myDataOut;


static void my_alloc_cb(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf) {
    LOG_INFO("alloc");
    buf->base = static_cast<char*>(myDataIn.data());
    buf->len = 10U;
}


static void my_udp_recv_cb(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    LOG_INFO("data received");
    for (int i = 0; i < nread; i++){
        LOG_INFO("[" + to_string(i) + "]: " + to_string(static_cast<int>(buf->base[i])));
    }
}


static void my_udp_send_cb(uv_udp_send_t* req, int status){}


void testUvUdpSockets(){
    cout << "\n### Uv\n";
    testSetup("testUvUdpSockets");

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
    uv_ip4_addr("0.0.0.0", 7000, &recv_addr);
    int bindResult = uv_udp_bind(&recv_socket, (const struct sockaddr *)&recv_addr, UV_UDP_REUSEADDR);
    LOG_DBG(bindResult);
    uv_udp_recv_start(&recv_socket, my_alloc_cb, my_udp_recv_cb);

    uv_udp_send_t send_req;
    for (char i = 0; i < 10; i++) myDataOut[i]=i;
    uv_buf_t msg;
    msg.base = static_cast<char*>(myDataOut.data());
    msg.len = 10;

    uv_udp_init(loop, &send_socket);
    struct sockaddr_in send_addr1;
    uv_ip4_addr("0.0.0.0", 0, &send_addr1);
    bindResult = uv_udp_bind(&send_socket, (const struct sockaddr *)&send_addr1, UV_UDP_REUSEADDR);
    LOG_DBG(bindResult);
    struct sockaddr_in to_addr;
    uv_ip4_addr("127.0.0.1", 7000, &to_addr);
    uv_udp_send(&send_req, &send_socket, &msg, 1, (const struct sockaddr *)&to_addr, my_udp_send_cb);

    for (int i = 0; i < 10; i++){
        uv_run(loop, UV_RUN_NOWAIT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    uv_loop_close(loop);
    LOG_ASSERT(myDataIn == myDataOut, "Data not sent through socket");
    testTearDown();
}
