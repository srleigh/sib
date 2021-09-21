use bkt::accounts::Accounts;
use bkt::cli::{Cli, VerifyInfo};
use bkt::dht::Dht;
use bkt::peer::Peer;
use bkt::util::{read_from_json, write_random_file};
use clap::App;
use log::warn;
use std::net::SocketAddr;
use std::path::Path;

fn main() {
    let mut app = App::new("Basketly")
        .version(clap::crate_version!())
        .author("author: Steven Leigh")
        .about(
            "

## Basic Setup
    1. Create new account. eg. $ bkt --account --pwd BatteryHorseStaple
         Record the AccountKey
    2. Create new peer. eg. $ bkt --server --port 12121 --pwd BatteryHorseStaple
         Observe your new PeerKey in terminal (scroll up, or restart server if you missed it)
    3. Close server
    4. Get PeerKey, IP, port from peers you want to share with
    5. Add this info to .sib/peers.json
    6. Edit this file to configure which peers should store which shards for your account:
         .sib/YourAccountKey/config.json
    7. Create this folder for all peers you want to share with .sib/YourAccountKey/
    8. Restart server as in step 2
    9. Add files to your sync folder
   10. Upload files to peers: $ bkt --port 12121 --upload
   11. Download files back from peers: $ bkt --port 12121 --download

Basketly CLI has two main modes: Command and Server

## Commands
   Sends commands to a Basketly server.
   Run commands from sync folder to automatically detect server IP/port.
   Send upload command: $ bkt --port 8888 --upload
   Send verify command: $ bkt --verify
   See help for more commands.

## Server: Starts a Basketly server
   Start basic server: $ bkt --server",
        )
        .arg("-s, --server 'Start server'")
        .arg("-p, --port=[PORT] 'Peer port'")
        .arg("--addr=[IP:PORT] 'Peer address (eg. 127.0.0.1:8888)'")
        .arg("--cli-addr=[IP:PORT] 'CLI address (eg. 192.168.178.27:18880)'")
        .arg("--pwd=[PWD] 'Account password'")
        .arg("--exit 'Exit command'")
        .arg("--upload 'Upload command'")
        .arg("--download 'Download command'")
        .arg("--verify 'Verify command'")
        .arg("--clean 'Clean command'")
        .arg("--ping 'Ping command'")
        .arg("--repair 'Repair command'")
        .arg("--folder=[FOLDER] 'Specific only one folder to download'")
        .arg("--account 'Create new account at current directory.  Must also supply password.'")
        .arg("--playground[NUM_PEERS] 'Setup peers with one account at current folder.  Used for testing.'")
        .arg("--autostart 'Automatically start server on login'")
        .arg("-l, --log[LOG_LEVEL] 'Set log level [error, warn, info, debug, trace].  Default: info'");
    let matches = app.get_matches_mut();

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
        server(matches);
    } else if matches.is_present("account") {
        account(matches);
    } else if matches.is_present("playground") {
        let num_peers: u8 = matches.value_of_t("playground").unwrap();
        playground(num_peers);
    } else if matches.is_present("autostart") {
        Cli::autostart().unwrap();
    } else if matches.is_present("exit")
        || matches.is_present("verify")
        || matches.is_present("clean")
        || matches.is_present("download")
        || matches.is_present("upload")
        || matches.is_present("ping")
        || matches.is_present("repair")
    {
        command(matches);
    } else {
        app.print_help().unwrap();
    }
}

fn server(matches: clap::ArgMatches) {
    let cwd = std::env::current_dir().unwrap();
    println!("cwd: {}", cwd.to_str().unwrap());
    let peer_ids = Path::new(&cwd).join(".sib/peers.json");
    if peer_ids.exists() {
        println!("Using config found at: {}/.sib/peers.json", cwd.to_str().unwrap());
    } else {
        println!("Did not find config at: {}/.sib/peers.json.", cwd.to_str().unwrap());
        println!("Creating new peer.");
        if !matches.is_present("port") {
            warn!("You need to specify a peer port (-p, --port)");
            return;
        }
        if !matches.is_present("pwd") {
            warn!("First time you need to specify a peer pwd (--pwd)");
            return;
        }
        let pwd: String = matches.value_of_t("pwd").unwrap();
        let port: u16 = matches.value_of_t("port").unwrap();
        let pids = Dht::new_single_peer(pwd.clone(), port);
        pids.save(&peer_ids);
    }
    if matches.is_present("pwd") {
        let pwd: String = matches.value_of_t("pwd").unwrap();
        Peer::new_with_pwd(&cwd, pwd).loop_mio_poll();
    }
    else {
        let peer_seed = Path::new(&cwd).join(".sib/seed.json");
        if !peer_seed.exists(){
            warn!("First time you need to specify a peer pwd (--pwd)");
            return;
        }
        Peer::new(&cwd).loop_mio_poll();
    }
}

fn account(matches: clap::ArgMatches) {
    let pwd: String = matches.value_of_t("pwd").unwrap();
    let cwd = std::env::current_dir().unwrap();
    println!("Creating new account at {:?}", cwd);
    let mut accounts = Accounts::new();
    accounts.generate_from_pass(&cwd, &pwd);
    accounts.save();
}

/// Create basic setup with a given number of peers and one account
fn playground(num_peers: u8) {
    let cwd = std::env::current_dir().unwrap();
    println!("Setting up playground at {:?}", cwd);
    println!("Account pwd: hunter2");
    let local_ip = get_local_ip();
    println!("Found local IP: {}", &local_ip);
    for i in 0..num_peers {
        let port: u16 = 18880 + i as u16;
        let folder = Path::new(&cwd).join(String::from("sync") + &i.to_string());
        let pwd = i.to_string();
        println!(
            "Peer: {}, addr: {}:{}, folder: {}, pwd: {}",
            i,
            &local_ip,
            port,
            folder.to_string_lossy(),
            pwd
        );
        let _ = std::fs::remove_dir_all(folder);
        let _ = Peer::new_default_test(&cwd, pwd, num_peers as u8, 18880, i as i16, &local_ip);
    }
    let small_file = Path::new(&cwd).join("s.txt");
    println!("Generating testing files: s.txt: 10KB, m.txt: 10MB, l.txt: 100MB");
    write_random_file(small_file, 10.0);
    let med_file = Path::new(&cwd).join("m.txt");
    write_random_file(med_file, 10_000.0);
    let large_file = Path::new(&cwd).join("l.txt");
    write_random_file(large_file, 100_000.0);
    println!("Run server: $ cd sync0 && bkt -s");
    println!("Run server: $ cd sync1 && bkt -s");
}

/// Determine which peer address to use
///
/// Order of precedence
/// 1. CLI args
/// 2. addr.json
/// 3. Default port 18880
fn get_peer_addr(matches: &clap::ArgMatches) -> String {
    if matches.is_present("addr") {
        return matches.value_of_t("addr").unwrap();
    }
    let local_ip = get_local_ip();
    if matches.is_present("port") {
        let port: String = matches.value_of_t("port").unwrap();
        let addr = local_ip.clone() + ":" + &port;
        println!("No peer addr specified [addr].  Using local ip {}", &addr);
        return addr;
    }
    let cwd = std::env::current_dir().unwrap();
    let addr_json_path = Path::new(&cwd).join(".sib/addr.json");
    if addr_json_path.exists() {
        if let Ok(addr) = read_from_json::<SocketAddr>(&addr_json_path) {
            return addr.to_string();
        }
    }
    let addr = local_ip.clone() + ":18880";
    println!("No peer addr or port specified [addr, port].  Using addr {}", &addr);
    addr.parse().unwrap()
}

fn command(matches: clap::ArgMatches) {
    let peer_addr = get_peer_addr(&matches);

    let cli_addr: String = {
        if matches.is_present("cli-addr") {
            matches.value_of_t("cli-addr").unwrap()
        } else {
            let local_ip = get_local_ip();
            use rand::Rng;
            let mut rng = rand::thread_rng();
            let cli_port_offset: u8 = rng.gen();
            let cli_port: u16 = 19999 + cli_port_offset as u16;
            let addr = local_ip + ":" + &cli_port.to_string();
            println!("No cli addr specified [cli-addr].  Using addr {}", &addr);
            addr
        }
    };

    let pwd: String = {
        if matches.is_present("pwd") {
            matches.value_of_t("pwd").unwrap()
        } else {
            println!("No pwd specified.  Using default testing pwd: hunter2");
            String::from("hunter2")
        }
    };

    let mut cli = Cli::new_base(cli_addr, peer_addr, pwd).unwrap();
    if matches.is_present("exit") {
        cli.exit().unwrap();
    } else if matches.is_present("verify") {
        cli.verify(60 * 60, VerifyInfo::Detailed).unwrap(); // 1hr timeout, just let user terminate command
    } else if matches.is_present("clean") {
        cli.clean().unwrap();
    } else if matches.is_present("download") {
        let partial_folder;
        if matches.is_present("folder") {
            partial_folder = matches.value_of_t("folder").unwrap();
        }
        else {
            partial_folder = String::new();
        }
        cli.download(60 * 60, partial_folder).unwrap(); // 1hr
    } else if matches.is_present("upload") {
        cli.upload().unwrap();
        cli.verify(60 * 60, VerifyInfo::Detailed).unwrap(); // 1hr timeout, just let user terminate command
    } else if matches.is_present("ping") {
        cli.ping().unwrap();
    } else if matches.is_present("repair") {
        cli.repair().unwrap();
    }
    std::thread::spawn(move || {
        let _ = cli.close_quic();  // close in separate thread because this can be slow down cli
    });
}

/// Try to get local IP address, otherwise 127.0.0.1
fn get_local_ip() -> String {
    if let Ok(s) = std::net::UdpSocket::bind("0.0.0.0:0") {
        if s.connect("8.8.8.8:80").is_ok() {
            return s.local_addr().unwrap().ip().to_string();
        }
    }
    return String::from("127.0.0.1");
}

/// Setup logger with given log level
///
/// Log level is configured by env var RUST_LOG
/// Eg. $ RUST_LOG=info ./sib -s
/// Eg. $ RUST_LOG=debug cargo test
fn setup_logger(level: log::LevelFilter) {
    let logger = env_logger::Builder::new()
        .filter(None, level)
        .parse_env("RUST_LOG")
        .build();
    // Fails if async_log is already running
    let _ = async_log::Logger::wrap(logger, || 0) // should capture thread id instead of 0
        .start(log::LevelFilter::Trace);
}
