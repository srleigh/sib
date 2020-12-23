use crate::peer_net::Net;
use crate::payloads::Payload;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};

pub struct Cli{
    net: Net,
}

impl Cli {
    pub fn new () -> Cli {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9999);
        Cli { net: Net::new(addr)}
    }

    pub fn exit(&self, port: u16) {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        let payload = Payload::Exit;
        let encoded = payload.encode().unwrap();
        self.net.send(&encoded, addr).unwrap();
    }
}
