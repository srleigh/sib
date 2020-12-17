#![allow(unused_imports)]
#![allow(dead_code)]

#[macro_use(shards)]
extern crate reed_solomon_erasure;

mod chunker;
use chunker::Chunker;
mod reed_solomon;
use reed_solomon::RSEnoder;
mod blob;
mod local_fs;
use local_fs::LocalFS;
mod peer;
use peer::Peer;
mod payloads;
use payloads::Payload;
mod peer_net;
mod peer_id;

fn main() {
    let _c = Chunker::new(1);
    let _rs = RSEnoder::new();
    println!("Hello, world!");
}
