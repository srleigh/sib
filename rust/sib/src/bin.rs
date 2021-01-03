use clap::App;
use sib::cli::Cli;
use sib::peer::{CycleEvent, Peer};
use sib::util::setup_logger;
use std::path::PathBuf;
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
        .arg("-l, --log 'Set log level [error, warn, info, debug, trace].  Default: info'")
        .arg("--ping 'Ping command'")
        .get_matches();

    let log_level_str: std::result::Result<String, clap::Error> = matches.value_of_t("log");
    match log_level_str {
        Ok(s) if s == "error" => setup_logger(log::LevelFilter::Error),
        Ok(s) if s == "warn" => setup_logger(log::LevelFilter::Warn),
        Ok(s) if s == "info" => setup_logger(log::LevelFilter::Info),
        Ok(s) if s == "debug" => setup_logger(log::LevelFilter::Debug),
        Ok(s) if s == "trace" => setup_logger(log::LevelFilter::Trace),
        _ => setup_logger(log::LevelFilter::Info),
    }

    if matches.is_present("server") {
        if !matches.is_present("number") {
            println!("You need to specify a peer number (--number)");
            return;
        }
        let peer_num: i16 = matches.value_of_t("number").unwrap();
        let cwd = std::env::current_dir().unwrap();
        println!("cwd: {}", cwd.to_str().unwrap());
        let mut peer;
        let mut peer_ids = PathBuf::from(&cwd);
        peer_ids.push(".sib/peerIds.json");
        if peer_ids.exists() {
            println!(
                "Found config at {}/.sib/peerIds.json.  Using that config.",
                cwd.to_str().unwrap()
            );
            peer = Peer::new(&cwd, peer_num);
        } else {
            println!(
                "Did not find config at {}/.sib/peerIds.json.  Using default test with two peers.",
                cwd.to_str().unwrap()
            );
            peer = Peer::new_default_test(&cwd, peer_num, 2, 8888);
        }
        peer.loop_mio_poll();

//        loop {
//            match peer.cycle() {
//                CycleEvent::Exit => return,
//                CycleEvent::None => thread::sleep(time::Duration::from_millis(1)),
//                _ => {}
//            }
//        }
    } else if !matches.is_present("port") {
        println!("You may need to specify the port");
        return;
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
