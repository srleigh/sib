use crate::payloads::*;
use crate::peer::*;
use std::fs::*;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::*;
use std::{thread, time};

pub struct Swarm {
    pub peers: Vec<Peer>,
    pub test_path: PathBuf,
}

impl Swarm {
    pub fn new(test_folder_name: &str, num_peers: u8, port_offset: u16) -> Swarm {
        let mut test_path = std::env::current_dir().unwrap();
        test_path.push(test_folder_name);
        let _ = remove_dir_all(&test_path);
        let mut peers: Vec<Peer> = vec![];
        for pnum in 0..num_peers {
            peers.push(Peer::new_default_test(&test_path, pnum as i16, num_peers, port_offset));
        }
        let mut s = Swarm { peers, test_path };
        s.cycle(10); // make quic connections
        s
    }

    pub fn cycle(&mut self, num_cycles: i32) {
        for _i in 0..num_cycles {
            for p in self.peers.iter_mut() {
                p.cycle();
            }
        }
    }

    pub fn cycle_until_download(&mut self) {
        loop {
            for p in self.peers.iter_mut() {
                if p.cycle() == CycleEvent::DownloadFinished {
                    return;
                }
            }
        }
    }

    pub fn cycle_until_staging_done(&mut self) {
        loop{
            for p in self.peers.iter_mut() {
                if p.cycle() == CycleEvent::StagingFinished {
                    return;
                }
            }
        }
    }

    pub fn cycle_until_verify(&mut self) {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 1111);
        self.cycle_until_staging_done();
        loop {
            self.peers[0].process_verify(Verify::Init, addr);
            self.cycle(100);
            if self.peers[0].all_verified() {
                break;
            }
        }
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        //let _ = remove_dir_all(&self.test_path).unwrap();
    }
}
