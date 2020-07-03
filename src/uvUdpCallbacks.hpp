#pragma once

#include "uv.h"


class Peer;


template <size_t callbackIdx>
class UvUdpCallbacks{
  public:
    static void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);

    static void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags);

    static Peer * _pPeer;
};


struct CallbackSet{
    decltype(UvUdpCallbacks<0>::allocInBuf) * const _pAllocInBuf;
    decltype(UvUdpCallbacks<0>::processNewUdp) * const _pProcessNewUdp;
    decltype(UvUdpCallbacks<0>::_pPeer) * const _ppPeer;
    bool _taken = false;

    static CallbackSet* newCallbackSet();
};

