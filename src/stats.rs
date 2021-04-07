use std::collections::HashMap;
use crate::util::PeerKey;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct PeerStats {
    stats: HashMap<PeerKey, Uptimes>,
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

    pub fn currently_up(&mut self, peer: &PeerKey) {
        let entry = self.stats.entry(peer.to_string()).or_insert(Uptimes::new());
        entry.currently_up();
    }

    pub fn currently_down(&mut self, peer: &PeerKey) {
        let entry = self.stats.entry(peer.to_string()).or_insert(Uptimes::new());
        entry.currently_down();
    }

    pub fn uptime(&self, peer: &PeerKey) -> f32 {
        if let Some(entry) = self.stats.get(peer) {
            entry.uptime()
        }
        else {
            0_f32
        }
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
        prop(&mut self.minutes, &mut self.days, 60*60*24);
        prop(&mut self.days, &mut self.years, 365);
    }

    pub fn uptime(&self) -> f32 {
        let total_min = (self.years.len() * 365 * 24 * 60 * 60) + (self.days.len() * 24 * 60 * 60) + self.minutes.len();
        0_f32
    }
}
