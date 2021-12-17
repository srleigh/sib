#![allow(dead_code)]

use bkt::account::accounts::*;
use bkt::cli::{Cli, VerifyInfo};
use bkt::crypto::*;
use bkt::dht::Dht;
use bkt::payloads::*;
use bkt::peer::*;
use bkt::util::*;
use log::*;
use std::error::Error;
use std::fs::*;
use std::net::*;
use std::path::*;
use std::sync::mpsc;
use std::time::*;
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

/// Make CLI calls much faster and less verbose
struct CliHelper {
    // collect old CLI's in garbage to drop them all at once at end of test for faster tests
    pub cli_garbage: Vec<Cli>,
}

impl CliHelper {
    pub fn new() -> CliHelper {
        CliHelper {
            cli_garbage: Vec::new(),
        }
    }

    pub fn exit(&mut self, peer_port: u16) -> Result<(), Box<dyn Error>> {
        let mut cli = CliHelper::get_cli(peer_port, "hunter2")?;
        cli.exit()?;
        self.garbage(cli);
        Ok(())
    }

    pub fn ping(&mut self, peer_port: u16) -> Result<(), Box<dyn Error>> {
        let mut cli = CliHelper::get_cli(peer_port, "hunter2")?;
        cli.ping()?;
        self.garbage(cli);
        Ok(())
    }

    pub fn download(&mut self, peer_port: u16, pwd: &str, timeout: u32) -> Result<bool, Box<dyn Error>> {
        let mut cli = CliHelper::get_cli(peer_port, pwd)?;
        let partial_folder = String::new();
        let success = cli.download(timeout, partial_folder)?;
        self.garbage(cli);
        Ok(success)
    }

    pub fn verify(&mut self, peer_port: u16, pwd: &str, timeout: u32) -> Result<(), Box<dyn Error>> {
        let mut cli = CliHelper::get_cli(peer_port, pwd)?;
        cli.verify(timeout, VerifyInfo::Detailed)?;
        self.garbage(cli);
        Ok(())
    }

    pub fn upload(&mut self, peer_port: u16, pwd: &str) -> Result<(), Box<dyn Error>> {
        let mut cli = CliHelper::get_cli(peer_port, pwd)?;
        cli.upload()?;
        self.garbage(cli);
        Ok(())
    }

    pub fn clean(&mut self, peer_port: u16, pwd: &str) -> Result<(), Box<dyn Error>> {
        let mut cli = CliHelper::get_cli(peer_port, pwd)?;
        cli.clean()?;
        self.garbage(cli);
        Ok(())
    }

    pub fn get_cli(peer_port: u16, pwd: &str) -> Result<Cli, Box<dyn Error>> {
        let port = TEST_PORT_INTEGRATION.fetch_add(11, std::sync::atomic::Ordering::SeqCst);
        let pwd = pwd.to_string();
        Cli::new_with_port(port, peer_port, pwd)
    }

    /// Close all CLIs in parallel to speed up tests
    ///
    /// No panics because used in destructor
    pub fn close_cli_parallel(&mut self) -> Result<(), Box<dyn Error>> {
        let mut cli_threads: Vec<thread::JoinHandle<()>> = Vec::new();
        for mut p in self.cli_garbage.drain(..) {
            let t = thread::spawn(move || {
                if !p.close_quic().is_ok() {
                    error!("Failed to send quic close");
                }
            });
            cli_threads.push(t);
        }
        for t in cli_threads.drain(..) {
            if !t.join().is_ok() {
                error!("Failed to join cli thread");
            }
        }
        Ok(())
    }

    pub fn garbage(&mut self, cli: Cli) {
        self.cli_garbage.push(cli);
    }
}

impl Drop for CliHelper {
    fn drop(&mut self) {
        let _ = self.close_cli_parallel();
    }
}

struct TestBase {
    pub num_peers: u8,
    pub test_path: PathBuf,
    pub rx: mpsc::Receiver<bool>,
    pub tx: mpsc::Sender<bool>,
    pub port: u16,
    pub p_thread: Vec<thread::JoinHandle<()>>,
    pub start_time: Instant,
    pub cli_helper: CliHelper,
}

impl TestBase {
    pub fn new(test_name: &str, num_peers: u8) -> TestBase {
        let test_path = Path::new(&std::env::current_dir().unwrap()).join(test_name);
        let _ = remove_dir_all(&test_path);
        create_dir_all(&test_path).unwrap();
        let (tx, rx) = mpsc::channel();
        let port = TEST_PORT_INTEGRATION.fetch_add(21, std::sync::atomic::Ordering::SeqCst);
        let mut base = TestBase {
            num_peers,
            test_path: PathBuf::from(test_path),
            rx,
            tx,
            port,
            p_thread: Vec::new(),
            start_time: Instant::now(),
            cli_helper: CliHelper::new(),
        };
        base.start_peers_default();
        base
    }

    /// Print msg with time offset used for debugging timing issue
    pub fn _log_time(&self, msg: &str) {
        let time_from_start = Instant::now() - self.start_time;
        error!("{:?}, {}", time_from_start, msg);
    }

    /// Send exit command to all peers
    pub fn shutdown_peers(&mut self) -> Result<(), Box<dyn Error>> {
        let running_peers = self.p_thread.len();
        for i in 0..running_peers {
            self.cli_helper.exit(self.port + i as u16)?;
        }
        wait_for_count(&self.rx, running_peers as u8, time::Duration::from_secs(20));
        for p in self.p_thread.drain(..) {
            if let Err(_e) = p.join() {
                Err("Peer thread failed to join")?;
            }
        }
        Ok(())
    }

    /// Start peers with default config
    pub fn start_peers_default(&mut self) {
        for i in 0..self.num_peers {
            let test_path_p = self.test_path.clone();
            let tx = mpsc::Sender::clone(&self.tx);
            let num_peers = self.num_peers;
            let port = self.port;
            let pwd = i.to_string();
            let p_thread = thread::spawn(move || {
                let mut peer = Peer::new_default_test(&test_path_p, pwd, num_peers, port, i as i16, "127.0.0.1");
                if let Err(e) = tx.send(true) {
                    error!("tx error: {:?}", e);
                }
                peer.loop_mio_poll();
                if let Err(e) = tx.send(true) {
                    error!("tx error: {:?}", e);
                }
            });
            self.p_thread.push(p_thread);
        }
        // Wait for peers to start up
        wait_for_count(&self.rx, self.num_peers, time::Duration::from_secs(10));
        for i in 0..self.num_peers {
            self.cli_helper.ping(self.port + i as u16).unwrap();
        }
    }

    /// Start one peer with default config
    pub fn start_one_peer_default(&mut self, peer_num: i32) {
        let tx = mpsc::Sender::clone(&self.tx);
        let mut peer = Peer::new_default_test(
            &self.test_path,
            peer_num.to_string(),
            self.num_peers,
            self.port,
            peer_num as i16,
            "127.0.0.1",
        );
        let p_thread = thread::spawn(move || {
            peer.loop_mio_poll();
            if let Err(e) = tx.send(true) {
                error!("tx error: {:?}", e);
            }
        });
        self.p_thread.push(p_thread);
        self.cli_helper.ping(self.port + peer_num as u16).unwrap();
    }

    /// Start peers using existing config files
    pub fn start_peers_existing_config(&mut self) {
        for i in 0..self.num_peers {
            let sync_path = Path::new(&self.test_path).join(String::from("sync") + &i.to_string());
            let tx = mpsc::Sender::clone(&self.tx);
            let peer_num = i.to_string();
            let p_thread = thread::spawn(move || {
                let mut peer = Peer::new_with_pwd(&sync_path, peer_num);
                if let Err(e) = tx.send(true) {
                    error!("tx error: {:?}", e);
                }
                peer.loop_mio_poll();
                if let Err(e) = tx.send(true) {
                    error!("tx error: {:?}", e);
                }
            });
            self.p_thread.push(p_thread);
        }
        // Wait for peers to start up
        wait_for_count(&self.rx, self.num_peers, time::Duration::from_secs(10));
        for i in 0..self.num_peers {
            self.cli_helper.ping(self.port + i as u16).unwrap();
        }
    }

    /// 1. Create random files in sync folder
    /// 2. Upload them
    /// 3. Other peer downloads
    /// 4. Sync folders should be same at end
    pub fn up_down(&mut self, num: i32) -> Result<(), Box<dyn Error>> {
        let fname = String::from(format!("sync0/f{}.txt", num));
        let p = Path::new(&self.test_path).join(&fname);
        write_random_file(p, 10.0);
        self.cli_helper.upload(self.port, "hunter2").unwrap();
        self.cli_helper.verify(self.port, "hunter2", 30).unwrap();
        let download_success = self.cli_helper.download(self.port + 1, "hunter2", 10).unwrap();
        assert!(download_success, "up_down download not success");
        let p1 = Path::new(&self.test_path).join("sync0");
        let p2 = Path::new(&self.test_path).join("sync1");
        tree_compare(p1, p2);
        Ok(())
    }
}

impl Drop for TestBase {
    fn drop(&mut self) {
        let _ = self.shutdown_peers();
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
fn integration_ping_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_ping_many_peer", 8);
    base.cli_helper.ping(base.port).unwrap();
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
    assert!(base.cli_helper.download(base.port, "hunter2", 10).unwrap());
    Ok(())
}

#[test]
fn integration_clean_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_clean_many_peer", 8);
    base.up_down(1).unwrap();
    base.cli_helper.clean(base.port, "hunter2").unwrap();
    base.cli_helper.ping(base.port).unwrap();
    base.cli_helper.verify(base.port, "hunter2", 10).unwrap();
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
    base.shutdown_peers().unwrap();
    base.start_peers_default();
    base.cli_helper.ping(base.port).unwrap();
    base.cli_helper.ping(base.port + 1).unwrap();
    base.cli_helper.verify(base.port, "hunter2", 10).unwrap();
    base.up_down(2).unwrap();
    Ok(())
}

#[test]
fn integration_create_save_load_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_create_save_load_many_peer", 8);
    base.up_down(1).unwrap();
    base.shutdown_peers().unwrap();
    base.start_peers_default();
    base.cli_helper.ping(base.port).unwrap();
    base.cli_helper.ping(base.port + 1).unwrap();
    base.cli_helper.verify(base.port, "hunter2", 10).unwrap();
    base.up_down(2).unwrap();
    Ok(())
}

// How to setup two peer sib without default_test
// Also tests non-default keys
#[test]
fn integration_from_scratch() -> Result<(), Box<dyn Error>> {
    init_logger();
    let test_name = String::from("integration_from_scratch");
    let test_path = Path::new(&std::env::current_dir().unwrap()).join(test_name);
    let _ = remove_dir_all(&test_path);
    create_dir_all(&test_path).unwrap();

    // create peer config with both peers
    let p0_pwd = String::from("000");
    let p0_key = Crypto::new(&p0_pwd).pub_hex();
    let mut pids = Dht::new(p0_key.clone());
    let p0_port = TEST_PORT_INTEGRATION.fetch_add(11, std::sync::atomic::Ordering::SeqCst);
    let p0_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), p0_port);
    pids.add(p0_key.clone(), p0_addr);
    let p1_pwd = String::from("111");
    let p1_key = Crypto::new(&p1_pwd).pub_hex();
    let p1_port = TEST_PORT_INTEGRATION.fetch_add(11, std::sync::atomic::Ordering::SeqCst);
    let p1_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), p1_port);
    pids.add(p1_key.clone(), p1_addr);
    pids.save(&Path::new(&test_path).join("sync0/.sib/peers.json"));
    pids.save(&Path::new(&test_path).join("sync1/.sib/peers.json"));

    // Create account. Peer 0 is owner
    let pwd = String::from("aaa");
    {
        let s0path = Path::new(&test_path).join("sync0");
        let mut accounts = Accounts::new();
        let key = accounts.generate_from_pass(&s0path, &pwd);
        let account_path = Path::new(&s0path).join(".sib").join(&key);
        accounts.add_peer(&account_path, key.clone(), p0_key.clone(), "00001111");
        accounts.add_peer(&account_path, key.clone(), p1_key.clone(), "11110000");
        accounts.save();
        // Create account folder at peer 1 so he will allow storing shards of this account
        let _ = create_dir_all(&Path::new(&test_path).join("sync1/.sib").join(key)).unwrap();
    }

    // start peers
    let mut p0 = Peer::new_with_pwd(&Path::new(&test_path).join("sync0"), p0_pwd);
    let p0_thread = thread::spawn(move || {
        p0.loop_mio_poll();
    });
    let mut p1 = Peer::new_with_pwd(&Path::new(&test_path).join("sync1"), p1_pwd);
    let p1_thread = thread::spawn(move || {
        p1.loop_mio_poll();
    });

    // ping peers to make sure they are running
    let mut cli = CliHelper::new();
    cli.ping(p0_port).unwrap();
    cli.ping(p1_port).unwrap();

    // create file and p0 uploads
    let f = Path::new(&test_path).join("sync0/f.txt");
    write_random_file(f, 10.0);
    cli.upload(p0_port, &pwd).unwrap();
    cli.verify(p0_port, &pwd, 20).unwrap();

    // p1 downloads.  This should fail because p1 does not have decryption key
    assert!(!cli.download(p1_port, &pwd, 10).is_ok());

    // exit
    cli.exit(p0_port).unwrap();
    cli.exit(p1_port).unwrap();
    p0_thread.join().unwrap();
    p1_thread.join().unwrap();
    let _ = remove_dir_all(&test_path);
    Ok(())
}

// 1. One peer is missing before upload, and one peer goes missing during upload
// 2. Verify fails
// 3. Downloading still works because not all shards are needed
// 4. Peers start and uploading works again
#[test]
fn integration_download_missing_peers() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_download_missing_peers", 8);
    base.cli_helper.exit(base.port + 2).unwrap(); // shutdown a peer
    let f = Path::new(&base.test_path).join("sync0/f.txt");
    write_random_file(f, 10.0);
    base.cli_helper.upload(base.port, "hunter2").unwrap();
    base.cli_helper.exit(base.port + 4).unwrap(); // shutdown another peer while uploading
                                                  // verify fails because at least one peer does not respond
    assert!(!base.cli_helper.verify(base.port, "hunter2", 5).is_ok());
    // download still succeeds because not all shards are needed
    let download_success = base.cli_helper.download(base.port + 1, "hunter2", 10).unwrap();
    assert!(download_success);
    let p1 = Path::new(&base.test_path).join("sync0");
    let p2 = Path::new(&base.test_path).join("sync1");
    tree_compare(p1, p2);

    // starts peer back up
    base.start_one_peer_default(2);
    base.start_one_peer_default(4);

    // Give time for peers to exchange connection info
    thread::sleep(time::Duration::from_secs(32));

    // All peers are available so verify will work now
    base.cli_helper.upload(base.port, "hunter2").unwrap();
    assert!(base.cli_helper.verify(base.port, "hunter2", 10).is_ok());
    Ok(())
}

#[test]
fn integration_relay() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_relay", 8);
    base.shutdown_peers().unwrap();

    {
        // Set wrong port for peer 1 in peer 0's peers.json
        let pid_path = Path::new(&base.test_path).join("sync0/.sib/peers.json");
        let mut pids = Dht::load(&pid_path);
        let useless_port = TEST_PORT_INTEGRATION.fetch_add(11, std::sync::atomic::Ordering::SeqCst);
        let pid = PeerAddr {
            peer_id: Crypto::new("1").pub_hex(),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), useless_port),
        };
        pids.set(pid);
        pids.save(&pid_path);
    }
    {
        // Set wrong port for peer 0 in peer 1's peers.json
        let pid_path = Path::new(&base.test_path).join("sync1/.sib/peers.json");
        let mut pids = Dht::load(&pid_path);
        let useless_port = TEST_PORT_INTEGRATION.fetch_add(11, std::sync::atomic::Ordering::SeqCst);
        let paddr = PeerAddr {
            peer_id: Crypto::new("0").pub_hex(),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), useless_port),
        };
        pids.set(paddr);
        pids.save(&pid_path);
    }

    // Now peer 0 and peer 1 don't have direct connection.  They must use a relay
    // Verify should work.
    base.start_peers_existing_config();
    // Give time for peers to exchange connection info
    thread::sleep(time::Duration::from_secs(32));
    base.up_down(1).unwrap();
    Ok(())
}

/// Can still recover if half of shards are missing
///
/// P0 and P1 each share half the shards.
/// Upload some file.
/// Remove whole store folder from P0 and try to re-download.
#[test]
fn integration_recover_half_shards() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_recover_half_shards", 2);
    base.up_down(1).unwrap();
    // p1 downloads so we can easily compare trees
    assert!(base.cli_helper.download(base.port + 1, "hunter2", 10).unwrap());

    // remove all shars from p0
    base.shutdown_peers().unwrap();
    //let account_key = hex::encode(Crypto::new(String::from("0")).raw_public_key());
    let account_key = Crypto::new(String::from("0")).pub_hex();
    let p0_store = Path::new(&base.test_path)
        .join("sync0/.sib")
        .join(account_key)
        .join("store");
    let _ = remove_dir_all(&p0_store);
    let _ = create_dir_all(&p0_store);
    base.start_peers_existing_config();

    assert!(base.cli_helper.download(base.port, "hunter2", 10).unwrap());
    let p0 = Path::new(&base.test_path).join("sync0");
    let p1 = Path::new(&base.test_path).join("sync1");
    tree_compare(p0, p1);
    Ok(())
}
