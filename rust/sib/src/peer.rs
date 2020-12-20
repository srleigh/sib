use crate::local_fs::LocalFS;
use crate::payloads::{Payload, SaveChunk, RequestChunk};
use crate::peer_id::PeerIds;
use crate::peer_net::Net;
use std::error::Error;
use std::fs::create_dir_all;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use log::{info,warn};

pub struct Peer {
    local_fs: LocalFS,
    net: Net,
    peer_ids: PeerIds,
    peer_num: i16,
    sync_path: PathBuf,
}

impl Peer {
    pub fn new_default_test(
        test_path: &Path,
        peer_num: i16,
        num_peers: u8,
        port_offset: u16,
    ) -> Peer {
        let peer_ids = PeerIds::new_default_test(num_peers, port_offset);
        let my_addr = peer_ids.get_address(peer_num);
        let mut sync_path = PathBuf::from(test_path);
        sync_path.push(String::from("sync") + &peer_num.to_string());
        let mut store_path = PathBuf::from(&sync_path);
        store_path.push(".sib/store");
        create_dir_all(&store_path).unwrap();

        Peer {
            local_fs: LocalFS::new(),
            net: Net::new(my_addr),
            peer_ids: peer_ids,
            peer_num,
            sync_path,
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
        let my_shards = self.peer_ids.get_shards(self.peer_num);
        if let Some((request_chunk, addr)) = self.local_fs.get_next_download(&self.sync_path, my_shards) {
            self.send(Payload::RequestChunk(request_chunk.clone()), addr);
        }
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
                    info!("Got pong");
                }
                Payload::None => {
                    info!("Got empty packet");
                }
                Payload::Upload => {
                    self.process_upload();
                    info!("Got upload packet");
                }
                Payload::Download => {
                    info!("Got download packet");
                }
                Payload::SaveChunk(s) => {
                    info!("Got save chunk packet");
                    self.process_save_chunk(s, addr);
                }
                _ => {
                    warn!("Got unknown packet");
                }
            }
        }
    }

    fn process_save_chunk(&mut self, chunk: SaveChunk, addr: SocketAddr) {
        self.local_fs.save_chunk(&self.sync_path, chunk, addr);
    }

    fn process_upload(&mut self) {
        let file_tree_hash = self.local_fs.stage(self.peer_num, &self.sync_path);
        let chunk = self.local_fs.get_chunk(&self.sync_path, file_tree_hash, 0);
        for peer_id in self.peer_ids.ids.iter() {
            if peer_id.peer_num == self.peer_num {
                continue;
            }
            let payload = Payload::SaveChunk(chunk.clone());
            self.send(payload, peer_id.addr);
        }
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
    use std::fs::*;
    use std::result::Result;

    struct Swarm {
        pub peers: Vec<Peer>,
        pub test_path: PathBuf,
    }

    impl Swarm {
        pub fn new(test_folder_name: &str, num_peers: u8, port_offset: u16) -> Swarm {
            let mut test_path = std::env::current_dir().unwrap();
            test_path.push(test_folder_name);
            let _  = remove_dir_all(&test_path);
            let mut peers: Vec<Peer> = vec![];
            for pnum in 0..num_peers {
                peers.push(Peer::new_default_test(
                    &test_path,
                    pnum as i16,
                    num_peers,
                    port_offset,
                ));
            }
            Swarm { peers, test_path }
        }

        pub fn cycle(&mut self, num_cycles: i32) {
            for _i in 0..num_cycles {
                for p in self.peers.iter_mut() {
                    p.cycle();
                }
            }
        }
    }

    impl Drop for Swarm {
        fn drop(&mut self) {
           let _ = remove_dir_all(&self.test_path).unwrap();
        }
    }

    fn setup_logger() {
        let logger = env_logger::Builder::new()
                .filter(None, log::LevelFilter::Trace)
                    .build();
        async_log::Logger::wrap(logger, || 12)
            .start(log::LevelFilter::Trace)
            .unwrap();
    }

    #[test]
    fn upload() -> Result<(), Box<dyn Error>> {
        setup_logger();
        let mut swarm = Swarm::new("test_peer_upload", 2, 9220);
        let p_test_file = PathBuf::from("./test_peer_upload/sync0/test.txt");
        write(&p_test_file, "testing123")?;
        swarm.peers[0].process_upload();
        swarm.cycle(100);
        Ok(())
    }

    #[test]
    fn send_receive_payload() -> Result<(), Box<dyn Error>> {
        let swarm = Swarm::new("test_peer_send_receive_payload", 2, 9200);
        let addr = swarm.peers[0].peer_ids.get_address(swarm.peers[0].peer_num);
        let pay_out = Payload::Ping;
        swarm.peers[0].send(pay_out.clone(), addr);
        let (pay_in, _addr) = swarm.peers[0].recv().unwrap();
        assert_eq!(pay_out, pay_in);
        Ok(())
    }

    #[test]
    fn ping_pong() -> Result<(), Box<dyn Error>> {
        let mut swarm = Swarm::new("test_peer_ping_pong", 2, 9210);
        let pay = Payload::Ping;
        swarm.peers[0].send(
            pay,
            swarm.peers[1].peer_ids.get_address(swarm.peers[1].peer_num),
        );
        swarm.cycle(1);
        // not really sure how to verify, but last time I tried it worked...
        Ok(())
    }
}
