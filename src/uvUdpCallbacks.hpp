#pragma once

#include "uv.h"

#include <array>

class Peer;

template <size_t callbackIdx>
class UvUdpCallbacks{
  public:
    static void allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf);

    static void processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags);

    static Peer * _pPeer;
};

template<size_t callbackIdx> Peer* UvUdpCallbacks<callbackIdx>::_pPeer;

struct CallbackSet{
    decltype(UvUdpCallbacks<0>::allocInBuf) * const _pallocInBuf;
    decltype(UvUdpCallbacks<0>::processNewUdp) * const _pProcessNewUdp;
    decltype(UvUdpCallbacks<0>::_pPeer) * const _ppPeer;

};

//  Having multiple Peers in one instance of the program is really a PITA because of the static c callbacks.
//  This workaround allows creation of callbacks pointing to member functions, but it is still pretty ugly.
template class UvUdpCallbacks<0>;
template class UvUdpCallbacks<1>;

constexpr std::array<CallbackSet, 2> callbackSets{{
    {UvUdpCallbacks<0>::allocInBuf, UvUdpCallbacks<0>::processNewUdp, &(UvUdpCallbacks<0>::_pPeer)},
    {UvUdpCallbacks<1>::allocInBuf, UvUdpCallbacks<1>::processNewUdp, &(UvUdpCallbacks<1>::_pPeer)}
}};
