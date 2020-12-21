use crate::local_fs::{LocalFS, RequestBy};
use crate::payloads::{payload_to_str, Payload, RequestChunk, SaveChunk};
use crate::peer_id::PeerIds;
use crate::peer_net::Net;
use log::{debug, info, trace, warn};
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
    ticks: u64,
}

impl Peer {
    pub fn new_default_test(test_path: &Path, peer_num: i16, num_peers: u8, port_offset: u16) -> Peer {
        let peer_ids = PeerIds::new_default_test(num_peers, port_offset);
        let my_addr = peer_ids.get_address(peer_num);
        let mut sync_path = PathBuf::from(test_path);
        sync_path.push(String::from("sync") + &peer_num.to_string());
        let mut store_path = PathBuf::from(&sync_path);
        store_path.push(".sib/store");
        create_dir_all(&store_path).unwrap();

        Peer {
            local_fs: LocalFS::new(&sync_path),
            net: Net::new(my_addr),
            peer_ids: peer_ids,
            peer_num,
            sync_path,
            ticks: 0,
        }
    }

    pub fn new(sync_path: &Path, peer_num: i16) -> Peer {
        let mut peer_id_path = PathBuf::from(sync_path);
        peer_id_path.push("/.sib/peerIds.json");
        let peer_ids = PeerIds::new(&peer_id_path);
        let my_addr = peer_ids.get_address(peer_num);
        Peer {
            local_fs: LocalFS::new(&sync_path),
            net: Net::new(my_addr),
            peer_ids: peer_ids,
            peer_num: peer_num,
            sync_path: PathBuf::from(sync_path),
            ticks: 0,
        }
    }

    pub fn cycle(&mut self) {
        self.ticks += 1;
        if self.ticks % 1000 == 0 {
            info!("[{}] tick {}", self.peer_num, self.ticks);
        } else {
            debug!("[{}] tick {}", self.peer_num, self.ticks);
        }

        self.process_payloads_in();

        let my_shards = self.peer_ids.get_shards(self.peer_num);
        if let Some((request_chunk, request_by)) = self.local_fs.get_next_download(my_shards) {
            let addr = match request_by {
                RequestBy::Peer(p) => self.peer_ids.get_address(p),
                RequestBy::ShardIdx(shard_idx) => self.peer_ids.get_address_by_shard(shard_idx as i16),
            };
            self.send(Payload::RequestChunk(request_chunk.clone()), addr);
        }

        self.local_fs.cycle(self.ticks);
    }

    fn process_payloads_in(&mut self) {
        if let Some((payload, addr)) = self.recv() {
            debug!("[{}] Processing {}", self.peer_num, payload_to_str(&payload));
            match payload {
                Payload::Ping => {
                    let return_payload = Payload::Pong;
                    self.send(return_payload, addr);
                }
                Payload::Pong => {}
                Payload::None => {}
                Payload::Upload => {
                    self.process_upload();
                }
                Payload::Download => {
                    self.process_download();
                }
                Payload::SaveChunk(chunk) => {
                    trace!("SaveChunk: hash {}, chunkIdx {}", &chunk.hash, chunk.chunk_idx);
                    let peer_num = self.peer_ids.get_peer_num_by_addr(&addr);
                    self.local_fs.save_chunk(chunk, peer_num);
                }
                Payload::RequestChunk(s) => {
                    self.process_request_chunk(s, addr);
                }
                _ => {
                    warn!("[{}] Processing unknow packet???", self.peer_num);
                }
            }
        }
    }

    fn process_request_chunk(&mut self, request: RequestChunk, addr: SocketAddr) {
        let chunk = self.local_fs.get_chunk(request.hash, request.chunk_idx);
        self.send(Payload::SaveChunk(chunk), addr);
    }

    fn process_upload(&mut self) {
        let file_tree_hash = self.local_fs.stage(self.peer_num);
        let chunk = self.local_fs.get_chunk(file_tree_hash, 0);
        for peer_id in self.peer_ids.ids.iter() {
            if peer_id.peer_num == self.peer_num {
                continue;
            }
            let payload = Payload::SaveChunk(chunk.clone());
            self.send(payload, peer_id.addr);
        }
    }

    fn process_download(&mut self) {
        self.local_fs.begin_download();
    }

    fn send(&self, pay: Payload, addr: SocketAddr) {
        info!(
            "[{}] Send payload {} to peer {}",
            self.peer_num,
            payload_to_str(&pay),
            addr
        );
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
    use rand::Rng;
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
            let _ = remove_dir_all(&test_path);
            let mut peers: Vec<Peer> = vec![];
            for pnum in 0..num_peers {
                peers.push(Peer::new_default_test(&test_path, pnum as i16, num_peers, port_offset));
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
        let logger = env_logger::Builder::new().filter(None, log::LevelFilter::Trace).build();
        async_log::Logger::wrap(logger, || 0) // should capture thread id instead of 0
            .start(log::LevelFilter::Trace)
            .unwrap();
    }

    fn random_string(lines: i32) -> String {
        let mut large_string = String::new();
        let mut rng = rand::thread_rng();
        for i in 0..lines {
            large_string.push_str(&format!("{:>10} : {}\n", i, rng.gen::<u64>()));
        }
        large_string
    }

    // todo: also compare contents
    fn tree_compare<P: AsRef<Path>>(path1: P, path2: P) {
        let all_file_paths = |path: P| -> Vec<String> {
            let mut sib_path = PathBuf::from(path.as_ref());
            sib_path.push(".sib");
            let mut names: Vec<String> = read_dir(&path)
                .unwrap()
                .filter_map(Result::ok)
                .filter(|x| !x.path().starts_with(&sib_path)) // ignore sib folder
                .map(|x| {
                    String::from(
                        x.path()
                            .strip_prefix(&path)
                            .expect("Failed to find root source path")
                            .to_str()
                            .unwrap(),
                    )
                })
                .collect();
            names.sort();
            names
        };
        assert_eq!(all_file_paths(path1), all_file_paths(path2));
    }


    #[test]
    fn transfer_many_peers() -> Result<(), Box<dyn Error>> {
        //setup_logger();
        let mut swarm = Swarm::new("test_peer_transfer_many_peers", 8, 9260);
        let large_string = random_string(1000);
        write("./test_peer_transfer_many_peers/sync0/test.txt", large_string)?;
        swarm.peers[0].process_upload();
        swarm.cycle(500);
        swarm.peers[2].process_download();
        swarm.cycle(500);
        tree_compare(
            "./test_peer_transfer_many_peers/sync0",
            "./test_peer_transfer_many_peers/sync2",
        );
        Ok(())
    }

    #[test]
    fn transfer_three_peers() -> Result<(), Box<dyn Error>> {
        //setup_logger();
        let mut swarm = Swarm::new("test_peer_transfer_three_peers", 3, 9240);
        let large_string = random_string(1000);
        write("./test_peer_transfer_three_peers/sync0/test.txt", large_string)?;
        swarm.peers[0].process_upload();
        swarm.cycle(500);
        swarm.peers[2].process_download();
        swarm.cycle(500);
        tree_compare(
            "./test_peer_transfer_three_peers/sync0",
            "./test_peer_transfer_three_peers/sync2",
        );
        Ok(())
    }

    #[test]
    fn transfer_several_files() -> Result<(), Box<dyn Error>> {
        //setup_logger();
        let mut swarm = Swarm::new("test_peer_transfer_several_files", 2, 9250);
        let large_string = random_string(1000);
        write("./test_peer_transfer_several_files/sync0/test.txt", large_string)?;
        swarm.peers[0].process_upload();
        swarm.cycle(500);
        swarm.peers[1].process_download();
        swarm.cycle(500);
        tree_compare(
            "./test_peer_transfer_several_files/sync0",
            "./test_peer_transfer_several_files/sync1",
        );
        Ok(())
    }

    #[test]
    fn transfer_small_file() -> Result<(), Box<dyn Error>> {
        //setup_logger();
        let mut swarm = Swarm::new("test_peer_transfer_small_file", 2, 9220);
        let small_string = random_string(1);
        write("./test_peer_transfer_small_file/sync0/test.txt", &small_string)?;
        swarm.peers[0].process_upload();
        swarm.cycle(20);
        swarm.peers[1].process_download();
        swarm.cycle(120);
        tree_compare(
            "./test_peer_transfer_small_file/sync0",
            "./test_peer_transfer_small_file/sync1",
        );
        Ok(())
    }

    #[test]
    fn transfer_large_file() -> Result<(), Box<dyn Error>> {
        //setup_logger();
        let mut swarm = Swarm::new("test_peer_transfer_large_file", 2, 9230);
        let large_string = random_string(1000);
        write("./test_peer_transfer_large_file/sync0/test.txt", large_string)?;
        swarm.peers[0].process_upload();
        swarm.cycle(500);
        swarm.peers[1].process_download();
        swarm.cycle(500);
        tree_compare(
            "./test_peer_transfer_large_file/sync0",
            "./test_peer_transfer_large_file/sync1",
        );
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
        swarm.peers[0].send(pay, swarm.peers[1].peer_ids.get_address(swarm.peers[1].peer_num));
        swarm.cycle(1);
        // not really sure how to verify, but last time I tried it worked...
        Ok(())
    }
}
