use crate::util::PeerId;
use log::debug;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// Keep track of chunk requests sent to each peer.
/// We don't want too many requests out at once clogging buffers.
/// Not really important which chunks were requested,
/// only approx number of inflight requests.
pub struct Congestion {
    next_cycle_time: Instant, // Next time to reduce congestion packet counts
    pub in_flight_chunk_requests: HashMap<PeerId, u32>,
}

impl Congestion {
    pub fn new() -> Congestion {
        Congestion {
            next_cycle_time: Instant::now() + Duration::new(6, 0),
            in_flight_chunk_requests: HashMap::new(),
        }
    }

    /// Increment number of in-flight chunk requests
    pub fn increment(&mut self, peer_id: PeerId) {
        let entry = self.in_flight_chunk_requests.entry(peer_id).or_insert(0);
        *entry += 1;
    }

    /// Decrement number of in-flight chunk requests
    pub fn decrement(&mut self, peer_id: PeerId) {
        let entry = self.in_flight_chunk_requests.entry(peer_id).or_insert(1);
        *entry = entry.saturating_sub(1);
    }

    /// Slowly reduce in flight packet counts periodically in case of lost packets
    ///
    /// Otherwise if too many packets get lots then we stop making requests
    /// all together.
    pub fn cycle(&mut self, now: &Instant) {
        if self.next_cycle_time > *now {
            return;
        }
        self.next_cycle_time = *now + Duration::new(1, 0);
        for (_peer, num_requests) in self.in_flight_chunk_requests.iter_mut() {
            if *num_requests > 10 {
                *num_requests -= 10;
            }
        }
    }

    /// Get list of peers with more than NUM_REQUESTS_CONGESTED outstanding chunk requests
    pub fn get_congested_peers(&self) -> HashSet<PeerId> {
        let mut congested_peers = HashSet::new();
        for (peer, num_requests) in self.in_flight_chunk_requests.iter() {
            if *num_requests > crate::tune::NUM_REQUESTS_CONGESTED {
                congested_peers.insert(peer.clone());
            }
        }
        congested_peers
    }

    pub fn log_status(&self, peer_id: &str) {
        let mut request_string = String::from("");
        for (peer_id, requests) in self.in_flight_chunk_requests.iter() {
            request_string += &format!("[{}]: {:6}\n", peer_id[0..4].to_string(), requests);
        }
        debug!("[{}] In-flight chunk requests:\n{}", peer_id, request_string);
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;

    #[test]
    fn test() -> Result<(), Box<dyn Error>> {
        let mut c = Congestion::new();
        let p1 = String::from("p1");
        assert!(c.get_congested_peers().len() == 0);

        // make peer congested
        for _i in 0..crate::tune::NUM_REQUESTS_CONGESTED + 1 {
            c.increment(p1.clone());
        }
        assert!(c.get_congested_peers().len() == 1);
        assert!(*(c.get_congested_peers().iter().next().unwrap()) == p1);

        // make peer decongested
        c.decrement(p1.clone());
        c.decrement(p1.clone());
        assert!(c.get_congested_peers().len() == 0);

        // make peer congested again
        c.increment(p1.clone());
        c.increment(p1.clone());
        assert!(c.get_congested_peers().len() == 1);

        // wait some time and peer becomes decongested
        let now = Instant::now() + Duration::new(10, 0);
        c.cycle(&now);
        assert!(c.get_congested_peers().len() == 0);

        Ok(())
    }
}
