use sib::cli::Cli;
use sib::crypto::*;
use sib::peer::*;
use sib::util::*;
use std::error::Error;
use std::fs::*;
use std::path::*;
use std::sync::mpsc;
use std::{thread, time};

/// Wait for a specific number of mpsc messages
fn wait_for_count(recv: &mpsc::Receiver<bool>, count: u8, max_wait_duration: time::Duration) {
    let mut consumed = 0;
    let max_wait_time = time::Instant::now() + max_wait_duration;
    while max_wait_time > time::Instant::now() {
        if let Ok(_) = recv.try_recv() {
            consumed += 1;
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
    pub p_thread: Vec<Option<thread::JoinHandle<()>>>,
    pub cli: Vec<Cli>,  // Use one cli per peer so we don't waste time opening/closing connections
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
        };
        base.start_peers();
        base
    }

    pub fn get_cli(peer_port: u16) -> Cli {
        let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let pwd = String::from("hunter2");
        Cli::new_with_port(port, peer_port, pwd)
    }

    /// Send exit command to all peers
    pub fn shutdown_peers(&mut self) {
        for i in 0..self.num_peers {
            self.cli[i as usize].exit().unwrap();
            //self.cli[i as usize].close_quic().unwrap();  // breaks tests when enable. Maybe makes
            //not that much sense to close connections on peers that have just exited.
        }

        wait_for_count(&self.rx, self.num_peers, time::Duration::from_secs(5));

        for i in 0..self.num_peers {
            let p1 = self.p_thread[i as usize].take();
            p1.unwrap().join().unwrap();
        }
    }

    /// Start peers
    pub fn start_peers(&mut self) {
        for i in 0..self.num_peers {
            let test_path_p = self.test_path.clone();
            let tx = mpsc::Sender::clone(&self.tx);
            let num_peers = self.num_peers;
            let port  = self.port;
            let p_thread = thread::spawn(move || {
                let peer_key = Crypto::new(i.to_string()).pub_hex();
                let mut peer = Peer::new_default_test(&test_path_p, peer_key, num_peers, port, i as i16);
                tx.send(true).unwrap();
                peer.loop_mio_poll();
                tx.send(true).unwrap();
            });
            self.p_thread.push(Some(p_thread));
        }

        // wait for peers to start up
        wait_for_count(&self.rx, self.num_peers, time::Duration::from_secs(10)); // long startup time to generate crypto keys

        for i in 0..self.num_peers {
            self.cli.push(TestBase::get_cli(self.port+i as u16));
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
        self.cli[0].upload().unwrap();
        self.cli[0].verify(10).unwrap();
        let download_success = self.cli[1].download().unwrap();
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
    base.cli[0].ping()?;
    Ok(())
}

#[test]
fn integration_ping_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_ping_many_peer", 8);
    base.cli[0].ping()?;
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
#[ignore]  // very slow
fn integration_upload_download_50_repeats() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_upload_download_50_repeats", 2);
    for i in 1..50 {
        base.up_down(i).unwrap();
    }
    Ok(())
}

#[test]
#[ignore]  // very slow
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
    base.cli[0].download().unwrap();
    Ok(())
}

#[test]
fn integration_clean() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_clean", 2);
    base.up_down(1).unwrap();
    base.cli[0].clean().unwrap();
    base.cli[0].ping().unwrap();
    base.cli[0].verify(10).unwrap();
    Ok(())
}

#[test]
#[ignore]  // broken
fn integration_clean_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_clean_many_peer", 8);
    base.up_down(1).unwrap();
    base.cli[0].clean().unwrap();
    base.cli[0].ping().unwrap();
    base.cli[0].verify(10).unwrap();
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
    base.cli[0].ping().unwrap();
    base.cli[1].ping().unwrap();
    base.cli[0].verify(10).unwrap();
    base.up_down(2).unwrap();
    Ok(())
}

#[test]
#[ignore]  // broken
fn integration_create_save_load_many_peer() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBase::new("integration_create_save_load_many_peer", 8);
    base.up_down(1).unwrap();
    base.shutdown_peers();
    base.start_peers();
    base.cli[0].ping().unwrap();
    base.cli[1].ping().unwrap();
    base.cli[0].verify(10).unwrap();
    base.up_down(2).unwrap();
    Ok(())
}

