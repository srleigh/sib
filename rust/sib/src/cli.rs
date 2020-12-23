use crate::peer_net::Net;
use crate::payloads::{Payload, Verify};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};

pub struct Cli{
    net: Net,
}

impl Cli {
    pub fn new () -> Cli {
        let addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        Cli { net: Net::new(addr)}
    }

    pub fn exit(&self, port: u16) {
        self.send(Payload::Exit, port);
    }
    
    pub fn upload(&self, port: u16) {
        self.send(Payload::Upload, port);
    }

    pub fn ping(&self, port: u16) {
        self.send(Payload::Ping, port);
    }

    pub fn download(&self, port: u16) {
        self.send(Payload::Download, port);
    }

    pub fn clean(&self, port: u16) {
        self.send(Payload::Clean, port);
    }
    
    pub fn verify(&self, port: u16) {
        self.send(Payload::Verify(Verify::Init), port);
    }

    fn send(&self, payload: Payload, port: u16) {
        println!("Sending command: {:?}", payload);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        let encoded = payload.encode().unwrap();
        self.net.send(&encoded, addr).unwrap();
    }
}
