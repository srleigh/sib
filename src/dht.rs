use crate::crypto::Crypto;
use crate::payloads::PeerId;
use crate::util::PeerKey;
use data_encoding::BASE32_NOPAD;
use log::{debug, error, info, trace, warn};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::{Duration, SystemTime};

/// Xor distance between two keys
fn dist_xor(key1: &PeerKey, key2: &PeerKey) -> u32 {
    let b1 = BASE32_NOPAD.decode(&key1.as_bytes()).unwrap();
    let b2 = BASE32_NOPAD.decode(&key2.as_bytes()).unwrap();
    if b1.len() != b2.len() {
        return u32::MAX;
    }
    let mut xor = 0_u32;
    for i in 0..b1.len() {
        let mut x = b1[i] ^ b2[i];
        for _j in 0..8 {
            // seems like there should be faster way to count the 1s
            xor += (x & 1_u8) as u32;
            x = x >> 1;
        }
    }
    xor
}

fn flip_random_bit(key: &mut PeerKey) {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let mut k = BASE32_NOPAD.decode(&key.as_bytes()).unwrap();
    let byte = rng.gen_range(0..k.len());
    let bit = rng.gen_range(0..8);
    k[byte] ^= 1_u8 << bit;
    *key = BASE32_NOPAD.encode(&k);
}

/// Store this many of the closest neighbours
const CLOSE_CONTIGUOUS_NEIGHBOURS: usize = 32;

/// Max total neighbours we should store
const MAX_NEIGHBOURS: usize = 1024;

const MAX_QUERY_FLIPS: u32 = 8 * 32;

fn none_addr() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0)
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct DhtVal {
    pub addr: SocketAddr,
    pub last_contact: Option<SystemTime>,
    pub in_account: bool, // does this peer belong to one of our accounts?
}

impl DhtVal {
    pub fn new() -> DhtVal {
        DhtVal {
            addr: none_addr(),
            last_contact: None,
            in_account: false,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Dht {
    key: PeerKey,
    neighbours: Vec<(PeerKey, DhtVal)>,
    query_flips: u32,
    iter_idx: usize,
}

impl Dht {
    pub fn new(key: PeerKey) -> Dht {
        Dht {
            key,
            neighbours: Vec::new(),
            query_flips: 1,
            iter_idx: 0,
        }
    }

    /// Construct a default set of peers for testing purposes
    ///
    /// Use a port offset so tests don't interfere with eachother
    pub fn new_default_test(num_peers: u8, port_offset: u16, ip: &str) -> Dht {
        fn home_addr(ip: &str, port: u16) -> SocketAddr {
            (ip.to_string() + ":" + &port.to_string()).parse().unwrap()
        }
        let key = Crypto::new(String::from("0")).pub_hex();
        let mut dht = Dht::new(key);
        for i in 0..num_peers {
            let key = Crypto::new(i.to_string()).pub_hex();
            let addr = home_addr(ip, port_offset + i as u16);
            let mut val = DhtVal::new();
            val.addr = addr;
            dht.insert_val(key, val);
        }
        dht
    }

    pub fn load(path: &Path) -> Dht {
        crate::util::read_from_json(path).unwrap()
        //match crate::util::read_from_json(path){
        //    Ok(p) => p,
        //    Err(e) => {
        //        error!("Could not read dht.json.  Using default.\nError: {:?}", e);
        //        Dht::new()
        //    }
        //}
    }

    pub fn save(&self, path: &Path) {
        let _ = crate::util::write_to_json(&self, &path);
    }

    /// Randomly remove neighbours until fits within MAX_NEIGHBOURS
    ///
    /// Don't remove very close neighbours to self
    pub fn prune(&mut self) {
        use rand::Rng;
        if self.neighbours.len() <= MAX_NEIGHBOURS + 100 {
            return;
        }
        let mut rng = rand::thread_rng();
        self.sort(&self.key.clone());
        while self.neighbours.len() > MAX_NEIGHBOURS {
            let idx = rng.gen_range(CLOSE_CONTIGUOUS_NEIGHBOURS..self.neighbours.len() - 1);
            if self.neighbours[idx].1.in_account {
                continue;
            }
            self.neighbours.remove(idx);
        }
    }

    /// When building or updating DHT get the next key to query
    ///
    /// Does random walks from self.key for varying distances 
    /// up to MAX_QUERY_FLIPS (in xor distance).
    /// Return (query key, Peer to send query to)
    pub fn next_query(&mut self) -> (PeerKey, PeerId) {
        loop {
            let mut k = self.key.clone();
            for _ in 0..self.query_flips {
                flip_random_bit(&mut k);
            }
            self.query_flips += 1;
            if self.query_flips > MAX_QUERY_FLIPS {
                self.query_flips = 1;
            }
            let closest = self.get_n_closest(1, &k);
            if closest[0].peer_num != self.key {  // don't query ourselves
                return (k, closest[0].clone());
            }
        }
    }

    /// Get N closest peers to given key
    ///
    /// May return less than N peers if fewer then that are known.
    /// Does not return self key.
    pub fn get_n_closest(&mut self, n: usize, key: &PeerKey) -> Vec<PeerId> {
        self.sort(key);
        let mut closest: Vec<PeerId> = Vec::new();
        for i in 0..n {
            if self.neighbours.len() > i {
                let peer_id = PeerId{
                    peer_num: self.neighbours[i].0.clone(),
                    addr: self.neighbours[i].1.addr.clone(),
                };
                closest.push(peer_id);
            }
        }
        closest
    }

    /// Sort all neighbours based on distance to given key
    fn sort(&mut self, key: &PeerKey) {
        use std::cmp::Ordering;
        let sorter = |a: &PeerKey, b: &PeerKey| -> Ordering {
            let dist_a = dist_xor(a, key);
            let dist_b = dist_xor(b, key);
            dist_a.cmp(&dist_b)
        };
        self.neighbours.sort_unstable_by(|a, b| sorter(&a.0, &b.0));
    }

    pub fn insert(&mut self, key: PeerKey) {
        self.insert_val(key, DhtVal::new());
    }

    pub fn insert_val(&mut self, key: PeerKey, val: DhtVal) {
        self.remove(&key);
        self.neighbours.push((key, val));
        self.prune();
    }

    fn remove(&mut self, key: &PeerKey) {
        if let Some(idx) = self.find(key) {
            self.neighbours.remove(idx);
        }
    }

    fn find(&self, key: &PeerKey) -> Option<usize> {
        for i in 0..self.neighbours.len() {
            if self.neighbours[i].0 == *key {
                return Some(i);
            }
        }
        None
    }

    pub fn add(&mut self, key: PeerKey, addr: SocketAddr) {
        let mut val = DhtVal::new();
        val.addr = addr;
        self.insert_val(key, val);
    }

    pub fn new_single_peer(pwd: String, port: u16) -> Dht {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        let key = Crypto::new(pwd).pub_hex();
        let mut dht = Dht::new(key.clone());
        let mut val = DhtVal::new();
        val.addr = addr;
        dht.insert_val(key, val);
        dht
    }

    pub fn set(&mut self, peer_id: PeerId) {
        let mut val = DhtVal::new();
        val.addr = peer_id.addr;
        self.insert_val(peer_id.peer_num, val);
    }

    pub fn get_address(&self, key: &PeerKey) -> Option<SocketAddr> {
        if let Some(i) = self.find(key) {
            return Some(self.neighbours[i].1.addr.clone());
        }
        None
    }

    pub fn get_peer_id(&self, key: &PeerKey) -> Option<PeerId> {
        if let Some(i) = self.find(key) {
            let addr = self.neighbours[i].1.addr.clone();
            let pid = PeerId {
                peer_num: key.clone(),
                addr,
            };
            return Some(pid);
        }
        None
    }

    pub fn get_peer_num_by_addr(&self, addr: &SocketAddr) -> Option<String> {
        for i in 0..self.neighbours.len() {
            if self.neighbours[i].1.addr == *addr {
                return Some(self.neighbours[i].0.clone());
            }
        }
        None
    }

    pub fn iter(&self) -> ::std::slice::Iter<'_, (PeerKey, DhtVal)> {
        self.neighbours.iter()
    }
}


#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;

    #[test]
    fn dht_init() -> Result<(), Box<dyn Error>> {
        init_logger();
        let key = String::from("123");
        let _dht = Dht::new(key);

        Ok(())
    }

    #[test]
    fn dist_test() -> Result<(), Box<dyn Error>> {
        init_logger();
        let key1 = BASE32_NOPAD.encode(&[1, 2, 3]);
        let key2 = key1.clone();
        assert_eq!(dist_xor(&key1, &key2), 0_u32);

        let key1 = BASE32_NOPAD.encode(&[1, 2, 3]);
        let key2 = BASE32_NOPAD.encode(&[1, 2, 2]);
        assert_eq!(dist_xor(&key1, &key2), 1_u32);

        let key1 = BASE32_NOPAD.encode(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 0]);
        let key2 = BASE32_NOPAD.encode(&[2, 3, 3, 4, 5, 6, 7, 8, 9, 0]);
        let key3 = BASE32_NOPAD.encode(&[12, 13, 13, 14, 15, 16, 17, 18, 19, 10]);
        assert!(dist_xor(&key2, &key3) > dist_xor(&key1, &key2));
        assert_eq!(dist_xor(&key2, &key3), dist_xor(&key3, &key2));

        let mut key1 = BASE32_NOPAD.encode(&[1, 2, 3]);
        let key2 = key1.clone();
        flip_random_bit(&mut key1);
        assert_eq!(dist_xor(&key1, &key2), 1_u32);

        Ok(())
    }

    #[test]
    fn save_load() -> Result<(), Box<dyn Error>> {
        let dht_in = Dht::new_default_test(2, 9000, "127.0.0.1");
        let p = Path::new("./test_dht_save_load/test.json");
        create_dir_all(p.parent().ok_or("")?)?;
        dht_in.save(p);
        let dht_out = Dht::load(p);
        assert_eq!(dht_in, dht_out);
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }
}
