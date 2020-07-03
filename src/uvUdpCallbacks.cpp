#include "uvUdpCallbacks.hpp"
#include "peer.hpp"
#include "log.hpp"

#include <cassert>
#include <array>


template<size_t callbackIdx> Peer* UvUdpCallbacks<callbackIdx>::_pPeer;


template <size_t callbackIdx>
void UvUdpCallbacks<callbackIdx>::allocInBuf(uv_handle_t* handle, size_t suggested_size, uv_buf_t* buf){
    UvUdpCallbacks<callbackIdx>::_pPeer->allocInBuf(handle, suggested_size, buf);
}


template <size_t callbackIdx>
void UvUdpCallbacks<callbackIdx>::processNewUdp(uv_udp_t* handle, ssize_t nread, const uv_buf_t* buf, const struct sockaddr* addr, unsigned flags){
    UvUdpCallbacks<callbackIdx>::_pPeer->processNewUdp(handle, nread, buf, addr, flags);
}


//  Having multiple Peers in one instance of the program is really a PITA because of the static c callbacks.
//  This workaround allows creation of callbacks pointing to member functions, but it is still pretty ugly.
template class UvUdpCallbacks<0>;
template class UvUdpCallbacks<1>;
template class UvUdpCallbacks<2>;
template class UvUdpCallbacks<3>;
template class UvUdpCallbacks<4>;
template class UvUdpCallbacks<5>;
template class UvUdpCallbacks<6>;
template class UvUdpCallbacks<7>;
template class UvUdpCallbacks<8>;
template class UvUdpCallbacks<9>;

std::array<CallbackSet, 10> callbackSets{{
    {UvUdpCallbacks<0>::allocInBuf, UvUdpCallbacks<0>::processNewUdp, &(UvUdpCallbacks<0>::_pPeer)},
    {UvUdpCallbacks<1>::allocInBuf, UvUdpCallbacks<1>::processNewUdp, &(UvUdpCallbacks<1>::_pPeer)},
    {UvUdpCallbacks<2>::allocInBuf, UvUdpCallbacks<2>::processNewUdp, &(UvUdpCallbacks<2>::_pPeer)},
    {UvUdpCallbacks<3>::allocInBuf, UvUdpCallbacks<3>::processNewUdp, &(UvUdpCallbacks<3>::_pPeer)},
    {UvUdpCallbacks<4>::allocInBuf, UvUdpCallbacks<4>::processNewUdp, &(UvUdpCallbacks<4>::_pPeer)},
    {UvUdpCallbacks<5>::allocInBuf, UvUdpCallbacks<5>::processNewUdp, &(UvUdpCallbacks<5>::_pPeer)},
    {UvUdpCallbacks<6>::allocInBuf, UvUdpCallbacks<6>::processNewUdp, &(UvUdpCallbacks<6>::_pPeer)},
    {UvUdpCallbacks<7>::allocInBuf, UvUdpCallbacks<7>::processNewUdp, &(UvUdpCallbacks<7>::_pPeer)},
    {UvUdpCallbacks<8>::allocInBuf, UvUdpCallbacks<8>::processNewUdp, &(UvUdpCallbacks<8>::_pPeer)},
    {UvUdpCallbacks<9>::allocInBuf, UvUdpCallbacks<9>::processNewUdp, &(UvUdpCallbacks<9>::_pPeer)},
}};


CallbackSet* CallbackSet::newCallbackSet(){
    for (auto& c : callbackSets){
        if (!c._taken){
            c._taken = true;
            return &c;
        }
    }
    assert(false);  // cannot allocate another callback set!
}

