use sib::cli::Cli;
use sib::peer::*;
use sib::util::*;
use sib::crypto::*;
use std::error::Error;
use std::fs::*;
use std::path::*;
use std::sync::mpsc;
use std::{thread, time};

/// Wait for a specific number of mpsc messages
fn wait_for_count(recv: &mpsc::Receiver<bool>, count: i32, max_wait_duration: time::Duration) {
    let mut comsumed = 0;
    let max_wait_time = time::Instant::now() + max_wait_duration;
    while max_wait_time > time::Instant::now() {
        if let Ok(_) = recv.try_recv() {
            comsumed += 1;
        }
        thread::sleep(time::Duration::from_millis(1));
    }
    assert_eq!(comsumed, count);
}

struct TestBaseTwoPeer {
    pub test_path: PathBuf,
    pub rx: mpsc::Receiver<bool>,
    pub tx: mpsc::Sender<bool>,
    pub port: u16,
    pub p1_thread: Option<thread::JoinHandle<()>>,
    pub p2_thread: Option<thread::JoinHandle<()>>,
    pub cli1: Cli,
    pub cli2: Cli
}

impl TestBaseTwoPeer {
    pub fn new(test_name: &str) -> TestBaseTwoPeer {
        let test_path = Path::new(&std::env::current_dir().unwrap()).join(test_name);
        let _ = remove_dir_all(&test_path);
        create_dir_all(&test_path).unwrap();

        let (tx, rx) = mpsc::channel();
        let test_path_p1 = test_path.clone();
        let test_path_p2 = test_path.clone();
        let tx1 = mpsc::Sender::clone(&tx);
        let tx2 = mpsc::Sender::clone(&tx);
        let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let p1_thread = thread::spawn(move || {
            let mut peer1 = Peer::new_default_test(&test_path_p1, Crypto::new("0").pub_hex(), 2, port, 0);
            tx1.send(true).unwrap();
            peer1.loop_mio_poll();
            tx1.send(true).unwrap();
        });
        let p2_thread = thread::spawn(move || {
            let mut peer2 = Peer::new_default_test(&test_path_p2, Crypto::new("1").pub_hex(), 2, port, 1);
            tx2.send(true).unwrap();
            peer2.loop_mio_poll();
            tx2.send(true).unwrap();
        });

        // wait for peers to start up
        wait_for_count(&rx, 2, time::Duration::from_secs(10)); // long startup time to generate crypto keys

        let cli1 = TestBaseTwoPeer::get_cli(port);
        let cli2 = TestBaseTwoPeer::get_cli(port+1);

        TestBaseTwoPeer {
            test_path: PathBuf::from(test_path),
            rx,
            tx,
            port,
            p1_thread: Some(p1_thread),
            p2_thread: Some(p2_thread),
            cli1,
            cli2
        }
    }

    pub fn get_cli(peer_port: u16) -> Cli {
        let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let pwd = String::from("hunter2");
        Cli::new_with_port(port, peer_port, pwd)
    }

    pub fn verify_with_retries(&mut self, retries: u8) -> Result<(), Box<dyn Error>> {
        for _i in 0..retries{
            let is_success = self.cli1.verify()?;
            if is_success {
                return Ok(());
            }
            thread::sleep(time::Duration::from_secs(1));
        }
        Err("Never got verification success")?
    }

    /// Send exit command to all peers
    pub fn shutdown_peers(&mut self){
        self.cli1.exit().unwrap();
        self.cli2.exit().unwrap();
        wait_for_count(&self.rx, 2, time::Duration::from_secs(5));

        let p1 = self.p1_thread.take();
        p1.unwrap().join().unwrap();
        let p2 = self.p2_thread.take();
        p2.unwrap().join().unwrap();
    }
    
    /// Shutdown and restart peers
    pub fn restart_peers(&mut self){
        self.shutdown_peers();

        let (tx, rx) = mpsc::channel::<bool>();
        let test_path_p1 = Path::new(&self.test_path.clone()).join("sync0");
        let test_path_p2 = Path::new(&self.test_path.clone()).join("sync1");
        let tx1 = mpsc::Sender::clone(&tx);
        let tx2 = mpsc::Sender::clone(&tx);
        let p1_thread = thread::spawn(move || {
            let mut peer1 = Peer::new(&test_path_p1, Crypto::new("0").pub_hex());
            tx1.send(true).unwrap();
            peer1.loop_mio_poll();
            tx1.send(true).unwrap();
        });
        let p2_thread = thread::spawn(move || {
            let mut peer2 = Peer::new(&test_path_p2, Crypto::new("1").pub_hex());
            tx2.send(true).unwrap();
            peer2.loop_mio_poll();
            tx2.send(true).unwrap();
        });

        // wait for peers to start up
        wait_for_count(&rx, 2, time::Duration::from_secs(10)); // long startup time to generate crypto keys

        self.p1_thread = Some(p1_thread);
        self.p2_thread = Some(p2_thread);

        let cli1 = TestBaseTwoPeer::get_cli(self.port);
        let cli2 = TestBaseTwoPeer::get_cli(self.port+1);
        self.cli1 = cli1;
        self.cli2 = cli2;
        self.rx = rx;
    }

    /// 1. Create random files in sync folder
    /// 2. Upload them
    /// 3. Other peer downloads
    /// 4. Sync folders should be same at end
    pub fn up_down(&mut self, num: i32) -> Result<(), Box<dyn Error>> {
        init_logger();
        let fname = String::from(format!("sync0/f{}.txt",num));
        let p = Path::new(&self.test_path).join(&fname);
        write_random_file(p, 10.0);
        self.cli1.upload().unwrap();
        self.verify_with_retries(10).unwrap();
        let download_success = self.cli2.download().unwrap();
        assert!(download_success);
        let p1 = Path::new(&self.test_path).join("sync0");
        let p2 = Path::new(&self.test_path).join("sync1");
        tree_compare(p1, p2);
        Ok(())
    }
}

impl Drop for TestBaseTwoPeer {
    fn drop(&mut self) {
        self.shutdown_peers();
        let _ = remove_dir_all(&self.test_path);
    }
}

#[test]
fn integration_smoke() -> Result<(), Box<dyn Error>> {
    init_logger();
    let _base = TestBaseTwoPeer::new("integration_smoke");
    Ok(())
}

#[test]
fn integration_ping() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBaseTwoPeer::new("integration_ping");
    base.cli1.ping()?;
    Ok(())
}

#[test]
fn integration_upload_download_once() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBaseTwoPeer::new("integration_upload_download_once");
    base.up_down(1).unwrap();
    Ok(())
}

#[test]
fn integration_upload_download_three() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBaseTwoPeer::new("integration_upload_download_three");
    for i in 1..3{
        base.up_down(i).unwrap();
    }
    Ok(())
}

#[test]
#[ignore]
fn integration_upload_download_50_repeats() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBaseTwoPeer::new("integration_upload_download_50_repeats");
    for i in 1..50{
        base.up_down(i).unwrap();
    }
    Ok(())
}

/// Should be fine if peer uploads and same peer downloads
#[test]
fn integration_self_download() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBaseTwoPeer::new("integration_self_download");
    base.up_down(1).unwrap();
    base.cli1.download().unwrap();
    Ok(())
}

#[test]
fn integration_clean() -> Result<(), Box<dyn Error>> {
    init_logger();
    let mut base = TestBaseTwoPeer::new("integration_clean");
    base.up_down(1).unwrap();
    base.cli1.clean().unwrap();
    base.cli1.ping().unwrap();
    base.verify_with_retries(10).unwrap();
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
    let mut base = TestBaseTwoPeer::new("integration_create_save_load");
    base.up_down(1).unwrap();
    base.restart_peers();
    base.cli1.ping().unwrap();
    base.cli2.ping().unwrap();
    base.up_down(2).unwrap();
    Ok(())
}
