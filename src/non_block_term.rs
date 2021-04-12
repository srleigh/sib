use log::{debug, error};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Read from stdin in non-blocking way
pub struct NonBlockingTerm {
    next_cycle_time: Instant,
    rx: mpsc::Receiver<()>,
}

impl NonBlockingTerm {
    pub fn new() -> NonBlockingTerm {
        let (tx, rx) = mpsc::channel();
        NonBlockingTerm::spawn_stdin_thread(tx);
        let now = Instant::now();
        let mut term = NonBlockingTerm {
            next_cycle_time: now,
            rx,
        };
        term.increment_cycle(&now);
        term
    }

    fn increment_cycle(&mut self, now: &Instant) {
        self.next_cycle_time = *now + Duration::new(1, 0);
    }

    fn spawn_stdin_thread(tx: mpsc::Sender<()>) {
        std::thread::spawn(move || {
            use std::io::{self, Read};
            let mut buffer = [0_u8; 1];
            let stdin = io::stdin();
            loop {
                std::thread::sleep(Duration::from_secs(1));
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
                    if let Err(e) = tx.send(()) {
                        error!("term tx error: {:?}", e);
                    } else {
                        return;
                    }
                }
            }
        });
    }

    /// Returns true when user entered "q" or "Q" into terminal
    pub fn cycle(&mut self, now: &Instant) -> bool {
        if self.next_cycle_time > *now {
            return false;
        }
        self.increment_cycle(now);
        if let Ok(_) = self.rx.try_recv() {
            return true;
        }
        false
    }
}
