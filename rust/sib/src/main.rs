#![allow(unused_imports)]
#![allow(dead_code)]

#[macro_use(shards)]
extern crate reed_solomon_erasure;

mod chunker;
mod peer;
mod reed_solomon;
use peer::Peer;
mod file_tree;
mod local_fs;
mod payloads;
mod peer_id;
mod peer_net;
mod shard;
mod util;

fn main() {
    let cwd = std::env::current_dir().unwrap();
    let mut peer = Peer::new_default_test(&cwd, 0, 2, 8090);
    peer.cycle();
    println!("Hello, world!");
}
