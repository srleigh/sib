use crate::peer::*;
use std::fs::*;
use std::path::*;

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
}

impl Drop for Swarm {
    fn drop(&mut self) {
        let _ = remove_dir_all(&self.test_path).unwrap();
    }
}
