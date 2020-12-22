#![allow(unused_imports)]
#![allow(dead_code)]

pub mod chunker;
pub mod file_tree;
pub mod local_fs;
pub mod payloads;
pub mod peer;
pub mod peer_id;
pub mod peer_net;
pub mod reed_solomon;
pub mod shard;
pub mod swarm;
pub mod util;
//use peer::Peer;

//fn main() {
//    let cwd = std::env::current_dir().unwrap();
//    let mut peer = Peer::new_default_test(&cwd, 0, 2, 8090);
//    peer.cycle();
//    println!("Hello, world!");
//}
