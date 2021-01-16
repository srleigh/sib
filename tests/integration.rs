use sib::cli::Cli;
use sib::peer::*;
use sib::util::*;
use std::error::Error;
use std::fs::*;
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

#[test]
fn integration_exit() -> Result<(), Box<dyn Error>> {
    let (tx, rx) = mpsc::channel();
    let mut test_path = std::env::current_dir().unwrap();
    test_path.push("integration_exit");
    let _ = remove_dir_all(&test_path);
    let test_path_p1 = test_path.clone();
    let test_path_p2 = test_path.clone();
    let tx1 = mpsc::Sender::clone(&tx);
    let tx2 = mpsc::Sender::clone(&tx);
    let port = TEST_PORT.fetch_add(110, std::sync::atomic::Ordering::SeqCst);
    let p1_thread = thread::spawn(move || {
        let mut peer1 = Peer::new_default_test(&test_path_p1, 0, 2, port);
        tx1.send(true).unwrap();
        while peer1.cycle() != CycleEvent::Exit {}
        tx1.send(true).unwrap();
    });
    let p2_thread = thread::spawn(move || {
        let mut peer2 = Peer::new_default_test(&test_path_p2, 1, 2, port);
        tx2.send(true).unwrap();
        while peer2.cycle() != CycleEvent::Exit {}
        tx2.send(true).unwrap();
    });

    // wait for peers to start up
    wait_for_count(&rx, 2, time::Duration::from_millis(1000));

    let mut cli = Cli::new_with_port(port + 2, port);
    cli.exit()?;
    let mut cli = Cli::new_with_port(port + 3, port + 1);
    cli.exit()?;
    wait_for_count(&rx, 2, time::Duration::from_millis(1000));

    p1_thread.join().unwrap();
    p2_thread.join().unwrap();
    let _ = remove_dir_all(&test_path);
    Ok(())
}
