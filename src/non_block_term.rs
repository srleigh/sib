use std::time::{Duration, Instant};

/// Read from stdin in non-blocking way
struct NonBlockingTerm {
    next_cycle_time: Instant,
}

impl NonBlockingTerm {
    pub fn new() -> NonBlockingTerm {
        NonBlockingTerm { next_cycle_time: Instant::now() + Duration::new(1, 0)}
    }
    
    pub fn cycle() {

    }
}
