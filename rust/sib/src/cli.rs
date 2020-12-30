use crate::net_quiche::Net;
use crate::payloads::{Payload, Verify};
use log::{debug, info, trace, warn};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::{thread, time};

pub struct Cli {
    net: Net,
    peer_addr: SocketAddr,
}

impl Cli {
    /// Cli port: 9999
    pub fn new(port: u16) -> Cli {
        let my_addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        Cli {
            net: Net::new(my_addr),
            peer_addr,
        }
    }

    pub fn exit(&mut self) {
        self.send(Payload::Exit);
    }

    pub fn upload(&mut self) {
        self.send(Payload::Upload);
    }

    pub fn ping(&mut self) {
        self.send(Payload::Ping);
    }

    pub fn download(&mut self) {
        self.send(Payload::Download);
    }

    pub fn clean(&mut self) {
        self.send(Payload::Clean);
    }

    pub fn verify(&mut self) {
        self.send(Payload::Verify(Verify::Init));
    }

    /// Do Quic handshake
    fn establish_quic(&mut self) {
        self.net.connect(self.peer_addr);
        // try for 1 sec
        for _i in 0..1000 {
            self.net.cycle();
            if self.net.is_quic_connect(self.peer_addr) {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }

        if !self.net.can_send_quic_packet(self.peer_addr) {
            panic!("Failed to connect to server {:?}", self.peer_addr);
        }
    }

    /// Close Quic connection
    fn close_quic(&mut self) {
        self.net.close(self.peer_addr);
        // try for 5 sec
        for _i in 0..5000 {
            self.net.cycle();
            if self.net.is_closed(self.peer_addr) {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }
        if !self.net.is_closed(self.peer_addr) {
            self.net.error_stats(self.peer_addr);
            panic!("Failed to close connection to server properly {:?}", self.peer_addr);
        }
    }

    fn send(&mut self, payload: Payload) {
        info!("Sending command: {:?}", payload);
        self.establish_quic();
        let encoded = payload.encode().unwrap();
        self.net.send_quic_packet(&encoded, self.peer_addr);
        for _i in 0..500 {
            self.net.cycle();
            thread::sleep(time::Duration::from_millis(1));
        }
        self.close_quic();
    }
}
