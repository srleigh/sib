use log::*;
use sib::cli::Cli;
use sib::crypto::*;
use sib::peer::*;
use sib::util::*;
use sib::peer_id::*;
use sib::accounts::*;
use std::error::Error;
use std::fs::*;
use std::path::*;
use std::sync::mpsc;
use std::time::*;
use std::net::*;
use std::{thread, time};

/// Wait for a specific number of mpsc messages
fn wait_for_count(recv: &mpsc::Receiver<bool>, count: u8, max_wait_duration: time::Duration) {
    let mut consumed = 0;
    let max_wait_time = time::Instant::now() + max_wait_duration;
    while max_wait_time > time::Instant::now() {
        if let Ok(_) = recv.try_recv() {
            consumed += 1;
            if consumed == count {
                return;
            }
        }
        thread::sleep(time::Duration::from_millis(1));
    }
    assert_eq!(consumed, count);
}

struct TestBase {
    pub num_peers: u8,
    pub test_path: PathBuf,
    pub rx: mpsc::Receiver<bool>,
    pub tx: mpsc::Sender<bool>,
    pub port: u16,
    pub p_thread: Vec<thread::JoinHandle<()>>,
    pub cli: Vec<Cli>, // Use one cli per peer so we don't waste time opening/closing connections
    pub start_time: Instant,
    pub cli_garbage: Vec<Cli>, // collect old CLI's in garbage to drop them all at once at end of test for faster tests
}

impl TestBase {
    pub fn new(test_name: &str, num_peers: u8) -> TestBase {
        let test_path = Path::new(&std::env::current_dir().unwrap()).join(test_name);
        let _ = remove_dir_all(&test_path);
        create_dir_all(&test_path).unwrap();
        let (tx, rx) = mpsc::channel();
        let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let mut base = TestBase {
            num_peers,
            test_path: PathBuf::from(test_path),
            rx,
            tx,
            port,
            p_thread: Vec::new(),
            cli: Vec::new(),
            start_time: Instant::now(),
            cli_garbage: Vec::new(),
        };
        base.start_peers();
        base
    }

    /// Print msg with time offset used for debugging timing issue
    pub fn _log_time(&self, msg: &str) {
        let time_from_start = Instant::now() - self.start_time;
        error!("{:?}, {}", time_from_start, msg);
    }

    pub fn get_cli(peer_port: u16) -> Cli {
        let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let pwd = String::from("hunter2");
        Cli::new_with_port(port, peer_port, pwd)
    }

    /// Send exit command to all peers
    pub fn shutdown_peers(&mut self) {
        let running_peers = self.p_thread.len();
        for i in 0..running_peers {
            let mut cli = TestBase::get_cli(self.port + i as u16);
            cli.exit().unwrap();
            self.garbage(cli);
        }
        wait_for_count(&self.rx, running_peers as u8, time::Duration::from_secs(20));
        for p in self.p_thread.drain(..) {
            p.join().unwrap();
        }
    }

    /// Start peers
    pub fn start_peers(&mut self) {
        for i in 0..self.num_peers {
            let test_path_p = self.test_path.clone();
            let tx = mpsc::Sender::clone(&self.tx);
            let num_peers = self.num_peers;
            let port = self.port;
            let p_thread = thread::spawn(move || {
                let peer_key = Crypto::new(i.to_string()).pub_hex();
                let mut peer = Peer::new_default_test(&test_path_p, peer_key, num_peers, port, i as i16);
                tx.send(true).unwrap();
                peer.loop_mio_poll();
                tx.send(true).unwrap();
            });
            self.p_thread.push(p_thread);
        }
        // Wait for peers to start up
        wait_for_count(&self.rx, self.num_peers, time::Duration::from_secs(10));
    }

    /// Close all CLIs in parallel to speed up tests
    pub fn close_cli_parallel(&mut self) {
        let mut cli_threads: Vec<thread::JoinHandle<()>> = Vec::new();
        for mut p in self.cli_garbage.drain(..) {
            let t = thread::spawn(move || {
                p.close_quic().unwrap();
            });
            cli_threads.push(t);
        }
        for t in cli_threads.drain(..) {
            t.join().unwrap();
        }
    }

    pub fn garbage(&mut self, cli: Cli) {
        self.cli_garbage.push(cli);
    }

    /// 1. Create random files in sync folder
    /// 2. Upload them
    /// 3. Other peer downloads
    /// 4. Sync folders should be same at end
    pub fn up_down(&mut self, num: i32) -> Result<(), Box<dyn Error>> {
        let fname = String::from(format!("sync0/f{}.txt", num));
        let p = Path::new(&self.test_path).join(&fname);
        write_random_file(p, 10.0);
        let mut cli = TestBase::get_cli(self.port);
        cli.upload().unwrap();
        self.garbage(cli);
        let mut cli = TestBase::get_cli(self.port);
        cli.verify(10).unwrap();
        self.garbage(cli);
        let mut cli = TestBase::get_cli(self.port + 1);
        let download_success = cli.download().unwrap();
        self.garbage(cli);
        assert!(download_success);
        let p1 = Path::new(&self.test_path).join("sync0");
        let p2 = Path::new(&self.test_path).join("sync1");
        tree_compare(p1, p2);
        Ok(())
    }
}

impl Drop for TestBase {
    fn drop(&mut self) {
        self.shutdown_peers();
        self.close_cli_parallel();
        let _ = remove_dir_all(&self.test_path);
    }
}

#[test]
fn integration_smoke() -> Result<(), Box<dyn Error>> {
    init_logger();
    let _base = TestBase::new("integration_smoke", 2);
    Ok(())
}

#[test]
fn integration_smoke_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let _base = TestBase::new("integration_smoke_many_peer", 8);
    Ok(())
}

#[test]
fn integration_ping() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_ping", 2);
    let mut cli = TestBase::get_cli(base.port);
    cli.ping().unwrap();
    base.garbage(cli);
    Ok(())
}

#[test]
fn integration_ping_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_ping_many_peer", 8);
    let mut cli = TestBase::get_cli(base.port);
    cli.ping().unwrap();
    base.garbage(cli);
    Ok(())
}

#[test]
fn integration_upload_download_once() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_once", 2);
    base.up_down(1).unwrap();
    Ok(())
}

#[test]
fn integration_upload_download_once_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_once_many_peer", 8);
    base.up_down(1).unwrap();
    Ok(())
}

#[test]
fn integration_upload_download_three_two_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_three_two_peer", 2);
    for i in 1..3 {
        base.up_down(i).unwrap();
    }
    Ok(())
}

#[test]
fn integration_upload_download_three_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_three_many_peer", 8);
    for i in 1..3 {
        base.up_down(i).unwrap();
    }
    Ok(())
}

#[test]
#[ignore] // long running test
fn integration_upload_download_50_repeats() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_50_repeats", 2);
    for i in 1..50 {
        base.up_down(i).unwrap();
    }
    Ok(())
}

#[test]
#[ignore] // long running test
fn integration_upload_download_50_repeats_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_50_repeats_many_peer", 8);
    for i in 1..50 {
        base.up_down(i).unwrap();
    }
    Ok(())
}

/// Should be fine if peer uploads and same peer downloads
#[test]
fn integration_self_download() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_self_download", 2);
    base.up_down(1).unwrap();
    let mut cli = TestBase::get_cli(base.port);
    cli.download().unwrap();
    base.garbage(cli);
    Ok(())
}

#[test]
fn integration_clean() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_clean", 2);
    base.up_down(1).unwrap();
    let mut cli = TestBase::get_cli(base.port);
    cli.clean().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port);
    cli.ping().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port);
    cli.verify(10).unwrap();
    base.garbage(cli);
    Ok(())
}

#[test]
fn integration_clean_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_clean_many_peer", 8);
    base.up_down(1).unwrap();
    let mut cli = TestBase::get_cli(base.port);
    cli.clean().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port);
    cli.ping().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port);
    cli.verify(10).unwrap();
    base.garbage(cli);
    Ok(())
}

/// Test saving and loading peer/account config settings
/// 1. Create peers with default test
/// 2. Close peers
/// 3. Start peers again using saved config files
/// 4. Verify peers have basic function
#[test]
fn integration_create_save_load() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_create_save_load", 2);
    base.up_down(1).unwrap();
    base.shutdown_peers();
    base.start_peers();
    let mut cli = TestBase::get_cli(base.port);
    cli.ping().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port + 1);
    cli.ping().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port);
    cli.verify(10).unwrap();
    base.garbage(cli);
    base.up_down(2).unwrap();
    Ok(())
}

#[test]
fn integration_create_save_load_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_create_save_load_many_peer", 8);
    base.up_down(1).unwrap();
    base.shutdown_peers();
    base.start_peers();
    let mut cli = TestBase::get_cli(base.port);
    cli.ping().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port + 1);
    cli.ping().unwrap();
    base.garbage(cli);
    let mut cli = TestBase::get_cli(base.port);
    cli.verify(10).unwrap();
    base.garbage(cli);
    base.up_down(2).unwrap();
    Ok(())
}

// How to setup two peer sib without default_test
#[test]
fn integration_from_scratch() -> Result<(), Box<dyn Error>> {
    init_logger();
    let test_name = String::from("integration_from_scratch");
    let test_path = Path::new(&std::env::current_dir().unwrap()).join(test_name);
    let _ = remove_dir_all(&test_path);
    create_dir_all(&test_path).unwrap();

    // create peer 0
    let p0_peer_ids = Path::new(&test_path).join("sync0/.sib/peers.json");
    let pwd = String::from("000");
    let p0_port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
    let mut p0_pids = PeerIds::new_single_peer(pwd, p0_port);
    let p0_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), p0_port);
    let p0_key = p0_pids.get_peer_num_by_addr(&p0_addr).unwrap();

    // create peer 1
    let p1_peer_ids = Path::new(&test_path).join("sync1/.sib/peers.json");
    let pwd = String::from("111");
    let p1_port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
    let mut p1_pids = PeerIds::new_single_peer(pwd, p1_port);
    let p1_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), p1_port);
    let p1_key = p1_pids.get_peer_num_by_addr(&p1_addr).unwrap();

    // exchange connection info
    p0_pids.add(&p1_key, p1_addr);
    p0_pids.save(&p0_peer_ids);
    p1_pids.add(&p0_key, p0_addr);
    p1_pids.save(&p1_peer_ids);

    // Create account. Peer 0 is owner
    let pwd = String::from("aaa");
    let s0path = Path::new(&test_path).join("sync0");
    let mut account = Account::generate_from_pass(&s0path, &pwd);
    let account_key = account.public_key();
    account.add_peer(p0_key.clone(), "00001111");
    account.add_peer(p1_key.clone(), "11110000");
    account.save();
    // Create account folder at peer 1 so he will allow storing shards
    let _ = create_dir_all(&Path::new(&test_path).join("sync1/.sib").join(account_key)).unwrap();

    // start peers
    let mut p0 = Peer::new(&Path::new(&test_path).join("sync0"), p0_key);
    p0.cycle();  // cycle once in main thread for easier debugging
    let p0_thread = thread::spawn(move || { p0.loop_mio_poll(); });
    let mut p1 = Peer::new(&Path::new(&test_path).join("sync1"), p1_key);
    p1.cycle();  // cycle once in main thread for easier debugging
    let p1_thread = thread::spawn(move || { p1.loop_mio_poll(); });

    let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
    let pwd = String::from("hunter2");
    let mut cli = Cli::new_with_port(port, p0_port, pwd);
    cli.ping().unwrap();

    //let _ = remove_dir_all(&test_path);
    Ok(())
}


