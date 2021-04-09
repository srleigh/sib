use std::collections::HashMap;
use crate::util::PeerKey;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use log::error;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub enum UpTimeRequestState {
    Init,
    Requested,     // Ping sent to peer, waiting for response
    Acknowledged,  // Pong received from peer within sufficient time
}

/// Keep track of the uptime of each peer
#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct PeerStats {
    stats: HashMap<PeerKey, (UpTimeRequestState, Uptimes)>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Uptimes {
    minutes: Vec<f32>,
    days: Vec<f32>,
    years: Vec<f32>,
}


impl PeerStats {
    pub fn new() -> PeerStats {
        PeerStats{stats:HashMap::new()}
    }

    /// A ping was sent to this peer
    pub fn set_requested(&mut self, peer: &PeerKey) {
        let entry = self.stats.entry(peer.to_string()).or_insert((UpTimeRequestState::Init, Uptimes::new()));
        let (ref mut request_state, ref mut _uptimes) = entry;
        *request_state = UpTimeRequestState::Requested;
    }

    /// A pong was received from peer in sufficient time
    pub fn set_acknowledged(&mut self, peer: &PeerKey) {
        let entry = self.stats.entry(peer.to_string()).or_insert((UpTimeRequestState::Init, Uptimes::new()));
        let (ref mut request_state, ref mut _uptimes) = entry;
        *request_state = UpTimeRequestState::Acknowledged;
    }

    /// Update uptime stats for each peer using current UpTimeRequestState
    ///
    /// Should be called some reasonable time after sending pings to each peer
    pub fn update(&mut self) {
        for (_, (ref mut request_state, ref mut uptimes)) in self.stats.iter_mut() {
            match *request_state {
                UpTimeRequestState::Init => {}
                UpTimeRequestState::Requested => {
                    uptimes.currently_down();
                }
                UpTimeRequestState::Acknowledged => {
                    uptimes.currently_up();
                }
            }
            *request_state = UpTimeRequestState::Init;
        }

    }

    /// Get uptime of this peer
    pub fn uptime(&self, peer: &PeerKey) -> f32 {
        if let Some((_, uptimes)) = self.stats.get(peer) {
            uptimes.uptime()
        }
        else {
            0_f32
        }
    }

    pub fn save(&self, sync_path: &Path) {
        use serde::Serialize;
        let path = Path::new(sync_path.clone()).join(".sib/stats.json");
        let json_str = match serde_json::to_string_pretty(&self) {
            Ok(s) => s,
            Err(e) => {
                error!("Could not peer stats to json format.\nError: {:?}", e);
                return;
            }
        };
        if let Err(e) = std::fs::write(&path, json_str) {
            error!("Could not write stats.json file.\nError: {:?}", e);
        }
    }
    
    pub fn load(sync_path: &Path) -> PeerStats {
        use serde::Deserialize;
        let path = Path::new(sync_path.clone()).join(".sib/stats.json");
        if !path.exists() {
            return PeerStats::new()
        }

        let json_str = match std::fs::read_to_string(path.clone()){
            Ok(s) => s,
            Err(e) => {
                error!("Could not open stats.json file.  Using new stats.\nError: {:?}", e);
                return PeerStats::new();
            }
        };
        let stats: PeerStats = serde_json::from_str(&json_str).expect("Could not parse stats.json file");
        return stats;
    }
}

impl Uptimes {
    pub fn new() -> Uptimes {
        Uptimes {
            minutes: Vec::new(),
            days: Vec::new(),
            years: Vec::new(),
        }
    }

    pub fn currently_up(&mut self) {
        self.minutes.push(1_f32);
        self.propogate();
    }

    pub fn currently_down(&mut self) {
        self.minutes.push(0_f32);
        self.propogate();
    }

    fn propogate(&mut self) {
        fn prop(from: &mut Vec<f32>, to: &mut Vec<f32>, size: usize){
            if from.len() >= size {
                let tot: f32 = from.iter().sum();
                to.push(tot/(from.len() as f32));
                to.clear();
            }
        }
        prop(&mut self.minutes, &mut self.days, 60*24);
        prop(&mut self.days, &mut self.years, 365);
    }

    pub fn uptime(&self) -> f32 {
        let mut overall_sum = 0_f32;
        let mut overall_minutes = 0_usize;
        if self.minutes.len() != 0 {
            let sum: f32 = self.minutes.iter().sum();
            overall_sum += sum;
            overall_minutes += self.minutes.len();
        }
        if self.days.len() != 0 {
            let sum: f32 = self.days.iter().sum();
            overall_sum += sum * 24_f32 * 60_f32;
            overall_minutes += self.days.len() * 24 * 60;
        }
        if self.years.len() != 0 {
            let sum: f32 = self.years.iter().sum();
            overall_sum += sum * 365_f32 * 24_f32 * 60_f32;
            overall_minutes += self.years.len() * 365 * 24 * 60;
        }
        if overall_minutes == 0{
            return 0_f32;
        }
        overall_sum / overall_minutes as f32
    }
}


#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    #[test]
    fn no_peer() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut stats = PeerStats::new();
        stats.update();
        let p = String::from("123");
        assert_eq!(0_f32, stats.uptime(&p));
        Ok(())
    }

    #[test]
    fn full_uptime() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut stats = PeerStats::new();
        let p = String::from("123");
        stats.set_requested(&p);
        stats.set_acknowledged(&p);
        stats.update();
        assert!(stats.uptime(&p) < 1.1);
        assert!(stats.uptime(&p) > 0.9);
        Ok(())
    }

    #[test]
    fn half_uptime() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut stats = PeerStats::new();
        let p = String::from("123");
        stats.set_requested(&p);
        stats.set_acknowledged(&p);
        stats.update();
        stats.set_requested(&p);
        stats.update();  // no response
        assert!(stats.uptime(&p) < 0.6);
        assert!(stats.uptime(&p) > 0.4);
        Ok(())
    }

    #[test]
    fn days_uptime() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut stats = PeerStats::new();
        let p = String::from("123");
        let ten_days = 60*24*10;
        for _i in 0..ten_days{
            stats.set_requested(&p);
            stats.set_acknowledged(&p);
            stats.update();
        }
        for _i in 0..ten_days{
            stats.set_requested(&p);
            stats.update();
        }
        assert!(stats.uptime(&p) < 0.6);
        assert!(stats.uptime(&p) > 0.4);
        Ok(())
    }
}
