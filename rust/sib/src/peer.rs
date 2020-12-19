use crate::local_fs::LocalFS;
use crate::payloads::{Payload, SaveChunk};
use crate::peer_id::PeerIds;
use crate::peer_net::Net;
use std::error::Error;
use std::fs::create_dir_all;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

pub struct Peer {
    local_fs: LocalFS,
    net: Net,
    peer_ids: PeerIds,
    peer_num: i16,
    sync_path: PathBuf,
}

impl Peer {
    pub fn new_default_test(peer_num: i16, num_peers: u8, port_offset: u16) -> Peer {
        let peer_ids = PeerIds::new_default_test(num_peers, port_offset);
        let my_addr = peer_ids.get_address(peer_num);
        let mut sync_folder = std::env::current_dir().unwrap();
        sync_folder.push("sync");
        create_dir_all(&sync_folder).unwrap();

        Peer {
            local_fs: LocalFS::new(),
            net: Net::new(my_addr),
            peer_ids: peer_ids,
            peer_num: peer_num,
            sync_path: sync_folder,
        }
    }

    pub fn new(sync_folder: &Path, peer_num: i16) -> Peer {
        let mut peer_id_path = PathBuf::from(sync_folder);
        peer_id_path.push("/.sib/peerIds.json");
        let peer_ids = PeerIds::new(&peer_id_path);
        let my_addr = peer_ids.get_address(peer_num);
        Peer {
            local_fs: LocalFS::new(),
            net: Net::new(my_addr),
            peer_ids: peer_ids,
            peer_num: peer_num,
            sync_path: PathBuf::from(sync_folder),
        }
    }

    pub fn cycle(&mut self) {
        self.process_payloads_in();
    }

    fn process_payloads_in(&mut self) {
        if let Some((payload, addr)) = self.recv() {
            match payload {
                Payload::Ping => {
                    println!("Got ping");
                    let return_payload = Payload::Pong;
                    self.send(return_payload, addr);
                }
                Payload::Pong => {
                    println!("Got pong");
                }
                Payload::None => {
                    println!("Got empty packet");
                }
                Payload::Upload => {
                    self.process_upload();
                    println!("Got upload packet");
                }
                Payload::Download => {
                    println!("Got download packet");
                }
                Payload::SaveChunk(s) => {
                    println!("Got download packet");
                    self.process_save_chunk(s, addr);
                }
                _ => {
                    println!("Got unknown packet");
                }
            }
        }
    }

    fn process_save_chunk(&mut self, chunk: SaveChunk, addr: SocketAddr) {
        self.local_fs.save_chunk(&self.sync_path, chunk);
    }

    fn process_upload(&mut self) {
        let file_tree_hash = self.local_fs.stage(self.peer_num, &self.sync_path);
        let chunk = self.local_fs.get_chunk(&self.sync_path, file_tree_hash, 0);
        
        //let pay: Payload::SaveChunk()
        // todo: Send first chunk to all peers
    }

    fn send(&self, pay: Payload, addr: SocketAddr) {
        let encoded = pay.encode().unwrap();
        self.net.send(&encoded, addr).unwrap();
    }

    fn recv(&self) -> Option<(Payload, SocketAddr)> {
        if let Some((raw_payload, addr)) = self.net.recv() {
            Some((Payload::decode(&raw_payload), addr))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn send_receive_payload() -> Result<(), Box<dyn Error>> {
        let p = Peer::new_default_test(0, 1, 9010);
        let addr = p.peer_ids.get_address(p.peer_num);
        let pay_out = Payload::Ping;
        p.send(pay_out.clone(), addr);
        let (pay_in, _addr) = p.recv().unwrap();
        assert_eq!(pay_out, pay_in);
        Ok(())
    }

    #[test]
    fn ping_pong() -> Result<(), Box<dyn Error>> {
        let mut p0 = Peer::new_default_test(0, 2, 9020);
        let mut p1 = Peer::new_default_test(1, 2, 9020);
        let pay = Payload::Ping;
        p0.send(pay, p1.peer_ids.get_address(p1.peer_num));
        p1.cycle();
        p0.cycle();
        // not really sure how to verify, but last time I tried it worked...
        Ok(())
    }
}
