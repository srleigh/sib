use crate::crypto::*;
use crate::payloads::*;
use crate::peer::*;
use crate::tune::*;
use crate::util::*;
use log::error;
use std::fs::*;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::*;
use std::{thread, time};

pub struct Swarm {
    pub peers: Vec<Peer>,
    pub test_path: PathBuf,
}

impl Swarm {
    pub fn new(test_folder_name: &str, num_peers: u8) -> Swarm {
        let port_offset = TEST_PORT.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let mut test_path = std::env::current_dir().unwrap();
        test_path.push(test_folder_name);
        let _ = remove_dir_all(&test_path);
        let mut peers: Vec<Peer> = vec![];
        for pnum in 0..num_peers {
            let peer_string = Crypto::new(pnum.to_string()).pub_hex();
            peers.push(Peer::new_default_test(
                &test_path,
                peer_string,
                num_peers,
                port_offset,
                pnum as i16,
                "127.0.0.1",
            ));
        }
        let mut s = Swarm { peers, test_path };
        s.cycle(10); // make quic connections
        s
    }

    pub fn cycle(&mut self, num_cycles: i32) {
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        for _i in 0..num_cycles {
            for p in self.peers.iter_mut() {
                p.cycle(&mut packet_buffer);
            }
        }
    }

    pub fn cycle_until_download(&mut self) {
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        loop {
            for p in self.peers.iter_mut() {
                if p.cycle(&mut packet_buffer) == CycleEvent::DownloadFinished {
                    return;
                }
            }
        }
    }

    pub fn cycle_until_staging_done(&mut self) {
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        loop {
            for p in self.peers.iter_mut() {
                if p.cycle(&mut packet_buffer) == CycleEvent::StagingFinished {
                    return;
                }
            }
        }
    }

    pub fn cycle_until_verify(&mut self, account: String) {
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        self.cycle_until_staging_done();
        self.cycle(10);
        let unused_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 32123);
        loop {
            self.peers[0].process_verify_overall(VerifyOverall::Init(account.clone()), unused_addr, &mut packet_buffer);
            self.cycle(100);
            if self.peers[0].all_verified(&account.clone()) {
                break;
            }
        }
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        self.peers.clear();
        remove_dir_all(&self.test_path).unwrap();
    }
}
