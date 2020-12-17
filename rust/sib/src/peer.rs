use crate::local_fs::LocalFS;
use crate::payloads::Payload;
use crate::peer_net::Net;
use crate::peer_id::PeerIds;
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

pub struct Peer {
    local_fs: LocalFS,
    net: Net,
    peer_ids: PeerIds,
}

impl Peer {
    pub fn new(addr: SocketAddr) -> Peer {
        Peer {
            local_fs: LocalFS::new(),
            net: Net::new(addr),
            peer_ids: PeerIds::new(),
        }
    }

    fn process_payloads_in(&self) {}

    fn send_payload(&self, pay: Payload, addr: SocketAddr) {
        let encoded = pay.encode().unwrap();
        self.net.send(&encoded, addr).unwrap();
    }

    fn recv_payload(&self) -> Result<Payload, Box<dyn Error>> {
        let (raw_payload, _addr) = self.net.recv()?.unwrap();
        let payload = Payload::decode(&raw_payload)?;
        Ok(payload)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn send_receive_payload() -> Result<(), Box<dyn Error>> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9011);
        let p = Peer::new(addr);
        let pay_out = Payload::Ping;
        p.send_payload(pay_out.clone(), addr);
        let pay_in = p.recv_payload()?;
        assert_eq!(pay_out, pay_in);
        Ok(())
    }

    #[test]
    fn ping_pong() -> Result<(), Box<dyn Error>> {
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9021);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9022);
        let p1 = Peer::new(addr1);
        let p2 = Peer::new(addr2);
        Ok(())
    }
}
