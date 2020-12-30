use crate::net_quiche::Net;
use crate::payloads::{Payload, Verify};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::{thread, time};

pub struct Cli {
    net: Net,
}

impl Cli {
    pub fn new() -> Cli {
        let addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        Cli { net: Net::new(addr) }
    }

    pub fn exit(&mut self, port: u16) {
        self.send(Payload::Exit, port);
    }

    pub fn upload(&mut self, port: u16) {
        self.send(Payload::Upload, port);
    }

    pub fn ping(&mut self, port: u16) {
        self.send(Payload::Ping, port);
    }

    pub fn download(&mut self, port: u16) {
        self.send(Payload::Download, port);
    }

    pub fn clean(&mut self, port: u16) {
        self.send(Payload::Clean, port);
    }

    pub fn verify(&mut self, port: u16) {
        self.send(Payload::Verify(Verify::Init), port);
    }

    fn send(&mut self, payload: Payload, port: u16) {
        println!("Sending command: {:?}", payload);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        self.net.connect(addr);
        // handshake
        for _i in 0..1000 {
            self.net.cycle();
            if self.net.is_quic_connect(addr) {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }

        if !self.net.can_send_quic_packet(addr) {
            panic!("Failed to connect to server");
        }
        let encoded = payload.encode().unwrap();
        self.net.send_quic_packet(&encoded, addr);

        for _i in 0..500 {
            self.net.cycle();
            thread::sleep(time::Duration::from_millis(1));
        }

        self.net.close(addr);
        for _i in 0..5000 {
            self.net.cycle();
            if self.net.is_closed(addr) {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }
        if !self.net.is_closed(addr) {
            self.net.error_stats(addr);
            panic!("Failed to close connection to server properly");
        }
    }
}
