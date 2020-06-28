#include "uvUdpCallbacks.hpp"
#include "peer.hpp"
#include "log.hpp"


template <size_t callbackIdx>
void UvUdpCallbacks<callbackIdx>::allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
    UvUdpCallbacks<callbackIdx>::_pPeer->allocInBuf(handle, suggested_size, buf);
}

template <size_t callbackIdx>
void UvUdpCallbacks<callbackIdx>::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    UvUdpCallbacks<callbackIdx>::_pPeer->processNewUdp(handle, nread, buf, addr, flags);
}
