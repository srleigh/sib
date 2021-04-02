use log::{debug, error, info, trace, warn};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Read from stdin in non-blocking way
pub struct NonBlockingTerm {
    next_cycle_time: Instant,
    rx: mpsc::Receiver<bool>,
    io_thread: thread::JoinHandle<()>,
}

impl NonBlockingTerm {
    pub fn new() -> NonBlockingTerm {
        let (io_thread, rx) = NonBlockingTerm::spawn_stdin_thread();
        NonBlockingTerm {
            next_cycle_time: Instant::now() + Duration::new(1, 0),
            rx,
            io_thread,
        }
    }

    fn spawn_stdin_thread() -> (thread::JoinHandle<()>, mpsc::Receiver<bool>) {
        let (tx, rx) = mpsc::channel();
        let io_thread = thread::spawn(move || {
            use std::io::{self, Read};
            let mut buffer = [0_u8; 1];
            let stdin = io::stdin();
            loop {
                thread::sleep(Duration::from_secs(1));
                {
                    let mut handle = stdin.lock();
                    if !handle.read(&mut buffer).is_ok() {
                        continue;
                    }
                    debug!("Got user terminal keypress: {:?}", buffer);
                    if buffer[0] != 113_u8 && buffer[0] != 81_u8 {
                        // press q or Q
                        continue;
                    }
                    if let Err(e) = tx.send(true) {
                        error!("term tx error: {:?}", e);
                    } else {
                        return;
                    }
                }
            }
        });
        (io_thread, rx)
    }

    /// Returns true when user entered "q" or "Q" into terminal
    pub fn cycle(&mut self, now: &Instant) -> bool {
        if self.next_cycle_time > *now {
            return false;
        }
        self.next_cycle_time = *now + Duration::new(1, 0);
        if let Ok(_) = self.rx.try_recv() {
            return true;
        }
        false
    }
}
