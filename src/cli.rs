use crate::crypto::Crypto;
use crate::net_quiche::Net;
use crate::payloads::{payload_to_str, Clean, Payload, Verify};
use log::{debug, error, info, trace, warn};
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::{thread, time};

pub struct Cli {
    net: Net,
    peer_addr: SocketAddr,
    master_key: Crypto,
}

impl Cli {
    /// Cli port: 9999
    pub fn new(port: u16, pwd: String) -> Cli {
        Cli::new_with_port(9999, port, pwd)
    }

    pub fn new_with_port(my_port: u16, peer_port: u16, pwd: String) -> Cli {
        let my_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), my_port);
        let peer_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), peer_port);
        let master_key = Crypto::new(&pwd);
        Cli {
            net: Net::new(my_addr),
            peer_addr,
            master_key,
        }
    }

    pub fn exit(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Exit)?;
        self.close_quic()?;
        Ok(())
    }

    pub fn upload(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Upload(hex::encode(self.master_key.raw_public_key())))?;
        self.close_quic()?;
        Ok(())
    }

    /// Detect if we can connect with peer
    ///
    /// Latency calculation here is huge because it includes
    /// connection setup.
    // TODO send two pings so we don't measure setup latency
    pub fn ping(&mut self) -> Result<(), Box<dyn Error>> {
        let start = time::Instant::now();
        self.send(Payload::Ping)?;
        if let Some(payload) = self.wait_for_payload() {
            info!("Got payload {}", payload_to_str(&payload));
            match payload {
                Payload::Pong => {
                    info!("Latency {}ms", start.elapsed().as_millis());
                }
                _ => {}
            }
            self.close_quic()?;
            Ok(())
        } else {
            self.close_quic()?;
            error!("Never got pong response from peer");
            Err("")?
        }
    }

    pub fn download(&mut self) -> Result<(), Box<dyn Error>> {
        self.send(Payload::Download(hex::encode(self.master_key.raw_public_key())))?;
        self.close_quic()?;
        Ok(())
    }

    pub fn clean(&mut self) -> Result<(), Box<dyn Error>> {
        let key = hex::encode(self.master_key.raw_public_key());
        self.send(Payload::Clean(Clean::Init(key)))?;
        self.close_quic()?;
        Ok(())
    }

    // TODO return status (pending, success, fail) for testing
    pub fn verify(&mut self) -> Result<(), Box<dyn Error>> {
        let key = hex::encode(self.master_key.raw_public_key());
        self.send(Payload::Verify(Verify::Init(key)))?;
        if let Some(payload) = self.wait_for_payload() {
            info!("Got payload {}", payload_to_str(&payload));
            match payload {
                Payload::Verify(verify) => {
                    match verify {
                        Verify::Pending(_) =>{
                            info!("Verification pending");
                        }
                        Verify::Success(_,_,_success) =>{
                            info!("Verification success");
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
            self.close_quic()?;
            Ok(())
        } else {
            self.close_quic()?;
            error!("Never got verify response from peer");
            Err("")?
        }
    }

    fn cwd() -> PathBuf {
        PathBuf::from(&std::env::current_dir().unwrap())
    }

    /// Do Quic handshake
    fn establish_quic(&mut self) -> Result<(), Box<dyn Error>> {
        self.net.connect(self.peer_addr);
        // try for 1 sec
        for _i in 0..1000 {
            self.net.cycle(&Cli::cwd());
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
        // try 5 times for 1 sec each
        for _i in 0..5{
            self.net.close(self.peer_addr);
            for _j in 0..1000 {
                self.net.cycle(&Cli::cwd());
                if self.net.is_closed(self.peer_addr) {
                    return Ok(());
                }
                thread::sleep(time::Duration::from_millis(1));
            }
        }
        self.net.error_stats(self.peer_addr);
        return Err(format!("Failed to close connection to server properly {:?}", self.peer_addr).into());
    }

    fn send(&mut self, payload: Payload) -> Result<(), Box<dyn Error>> {
        info!("Sending command: {:?}", payload);
        self.establish_quic()?;
        let encoded = payload.encode()?;
        self.net.send_quic_packet(&encoded, self.peer_addr);
        for _i in 0..500 {
            self.net.cycle(&Cli::cwd());
            thread::sleep(time::Duration::from_millis(1));
        }
        Ok(())
    }

    fn wait_for_payload(&mut self) -> Option<Payload> {
        // try for 5 sec
        for _i in 0..5000 {
            self.net.cycle(&Cli::cwd());
            if let Some((raw_payload, _addr)) = self.net.recv_any_quic_packet() {
                if let Ok(payload) = Payload::decode(&raw_payload[..]) {
                    return Some(payload);
                } else {
                    error!("Quic packet decoding error.");
                    return None;
                }
            }
            thread::sleep(time::Duration::from_millis(1));
        }
        return None;
    }
}
