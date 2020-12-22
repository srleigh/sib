use sib::peer::Peer;
use clap::{Arg, App};

fn main() {
    let matches = App::new("sib")
        .version("0.1.0")
        .author("author: me")
        .about("Does awesome things")
        .arg("-s, --server 'Start sib server'")
        .get_matches();

    let cwd = std::env::current_dir().unwrap();
    let mut peer = Peer::new_default_test(&cwd, 0, 2, 8090);
    peer.cycle();
    println!("Hello, world!");
}
