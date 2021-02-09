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
}

impl TestBaseTwoPeer {
    pub fn new(test_name: &str) -> TestBaseTwoPeer {
        let mut test_path = std::env::current_dir().unwrap();
        test_path.push(test_name);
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
            while peer1.cycle() != CycleEvent::Exit {}
            tx1.send(true).unwrap();
        });
        let p2_thread = thread::spawn(move || {
            let mut peer2 = Peer::new_default_test(&test_path_p2, Crypto::new("1").pub_hex(), 2, port, 1);
            tx2.send(true).unwrap();
            while peer2.cycle() != CycleEvent::Exit {}
            tx2.send(true).unwrap();
        });

        // wait for peers to start up
        wait_for_count(&rx, 2, time::Duration::from_secs(10)); // long startup time to generate crypto keys

        TestBaseTwoPeer {
            test_path: PathBuf::from(test_path),
            rx,
            tx,
            port,
            p1_thread: Some(p1_thread),
            p2_thread: Some(p2_thread),
        }
    }

    pub fn get_cli(&self, peer_port: u16) -> Cli {
        let port = TEST_PORT_INTEGRATION.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
        let pwd = String::from("hunter2");
        Cli::new_with_port(port, peer_port, pwd)
    }

    pub fn verify_with_retries(&self, retries: u8) -> Result<(), Box<dyn Error>> {
        for _i in 0..retries{
            let is_success = self.get_cli(self.port).verify()?;
            if is_success {
                return Ok(());
            }
            thread::sleep(time::Duration::from_secs(1));
        }
        Err("Never got verification success")?
    }
}

impl Drop for TestBaseTwoPeer {
    fn drop(&mut self) {
        self.get_cli(self.port).exit().unwrap();
        self.get_cli(self.port + 1).exit().unwrap();
        wait_for_count(&self.rx, 2, time::Duration::from_secs(5));

        let p1 = self.p1_thread.take();
        p1.unwrap().join().unwrap();
        let p2 = self.p2_thread.take();
        p2.unwrap().join().unwrap();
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
    let base = TestBaseTwoPeer::new("integration_ping");
    base.get_cli(base.port).ping()?;
    Ok(())
}

#[test]
fn integration_upload_simple() -> Result<(), Box<dyn Error>> {
    init_logger();
    let base = TestBaseTwoPeer::new("integration_upload_simple");
    let p = Path::new(&base.test_path).join("sync0/f.txt");
    write_random_file(p, 10.0);
    base.get_cli(base.port).upload()?;
    base.verify_with_retries(10)?;
    Ok(())
}

#[test]
fn integration_upload_with_repeats() -> Result<(), Box<dyn Error>> {
    init_logger();
    let base = TestBaseTwoPeer::new("integration_upload_with_repeats");
    for i in 0..3 {
        let fname = String::from(format!("sync0/f{}.txt",i));
        let p = Path::new(&base.test_path).join(&fname);
        write_random_file(p, 10.0);
        base.get_cli(base.port).upload()?;
        base.verify_with_retries(10)?;
    }
    Ok(())
}

#[test]
fn integration_upload_download() -> Result<(), Box<dyn Error>> {
    init_logger();
    let base = TestBaseTwoPeer::new("integration_upload_download");
    let p = Path::new(&base.test_path).join("sync0/f.txt");
    base.get_cli(base.port+1).ping()?;
    write_random_file(p, 10.0);
    base.get_cli(base.port).upload()?;
    base.verify_with_retries(10)?;
    //base.get_cli(base.port+1).ping()?;
    let download_success = base.get_cli(base.port+1).download()?;
    Ok(())
}
