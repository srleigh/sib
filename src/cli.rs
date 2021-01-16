use crate::net_quiche::Net;
use crate::payloads::{Clean, Payload, Verify};
use log::{debug, info, trace, warn};
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::{thread, time};

pub struct Cli {
    net: Net,
    peer_addr: SocketAddr,
}

impl Cli {
    /// Cli port: 9999
    pub fn new(port: u16) -> Cli {
        Cli::new_with_port(9999, port)
    }

    pub fn new_with_port(my_port: u16, peer_port: u16) -> Cli {
        let my_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), my_port);
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), peer_port);
        Cli {
            net: Net::new(my_addr),
            peer_addr,
        }
    }

    pub fn exit(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Exit)?;
        Ok(())
    }

    pub fn upload(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Upload(0))?;
        Ok(())
    }

    pub fn ping(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Ping)?;
        Ok(())
    }

    pub fn download(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Download(0))?;
        Ok(())
    }

    pub fn clean(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Clean(Clean::Init(0)))?;
        Ok(())
    }

    pub fn verify(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Verify(Verify::Init(0)))?;
        Ok(())
    }

    /// Do Quic handshake
    fn establish_quic(&mut self) -> Result<(), Box<dyn Error>> {
        self.net.connect(self.peer_addr);
        // try for 1 sec
        for _i in 0..1000 {
            self.net.cycle();
            if self.net.is_established(self.peer_addr) {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }

        if !self.net.can_send_quic_packet(self.peer_addr) {
            return Err(format!("Failed to connect to server {:?}", self.peer_addr).into());
        }
        Ok(())
    }

    /// Close Quic connection
    fn close_quic(&mut self) -> Result<(), Box<dyn Error>> {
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
            return Err(format!("Failed to close connection to server properly {:?}", self.peer_addr).into());
        }
        Ok(())
    }

    fn send(&mut self, payload: Payload) -> Result<(), Box<dyn Error>> {
        info!("Sending command: {:?}", payload);
        self.establish_quic()?;
        let encoded = payload.encode()?;
        self.net.send_quic_packet(&encoded, self.peer_addr);
        for _i in 0..500 {
            self.net.cycle();
            thread::sleep(time::Duration::from_millis(1));
        }
        self.close_quic()?;
        Ok(())
    }
}
