use clap::App;
use sib::cli::Cli;
use sib::peer::Peer;
use sib::util::setup_logger;
use std::{thread, time};

fn main() {
    let matches = App::new("sib")
        .version("0.1.0")
        .author("author: me")
        .about("Does awesome things")
        .arg("-s, --server 'Start server'")
        .arg("-n, --number=[NUMBER] 'Peer number'")
        .arg("-p, --port=[PORT] 'Server port'")
        .arg("-e, --exit 'Exit command'")
        .arg("-u, --upload 'Upload command'")
        .arg("-d, --download 'Download command'")
        .arg("-v, --verify 'Verify command'")
        .arg("-c, --clean 'Clean command'")
        .arg("--ping 'Ping command'")
        .get_matches();

    setup_logger(log::LevelFilter::Debug);

    if matches.is_present("server") {
        let peer_num: i16 = matches.value_of_t("number").unwrap();
        let cwd = std::env::current_dir().unwrap();
        let mut peer = Peer::new_default_test(&cwd, peer_num, 2, 8888);
        loop {
            let should_exit = peer.cycle();
            if should_exit {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }
    } else {
        let port: u16 = matches.value_of_t("port").unwrap();
        let mut cli = Cli::new(port);
        if matches.is_present("exit") {
            cli.exit().unwrap();
        } else if matches.is_present("verify") {
            cli.verify().unwrap();
        } else if matches.is_present("clean") {
            cli.clean().unwrap();
        } else if matches.is_present("download") {
            cli.download().unwrap();
        } else if matches.is_present("upload") {
            cli.upload().unwrap();
        } else if matches.is_present("ping") {
            cli.ping().unwrap();
        }
    }
}
