#![allow(unused_imports)]
#![allow(dead_code)]

#[macro_use(shards)]
extern crate reed_solomon_erasure;

mod chunker;
mod reed_solomon;
mod peer;
use peer::Peer;
mod blob;
mod local_fs;
mod payloads;
mod peer_id;
mod peer_net;
mod file_tree;

fn main() {
    let peer = Peer::new_default_test(0,2,8090);
    peer.cycle();
    println!("Hello, world!");
}
