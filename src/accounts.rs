use crate::util::string_to_vec_bool;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{read_to_string, write};
use std::path::Path;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Accounts {
    pub peer_storage: HashMap<i16, Vec<PeerStorage>>, // key: account num
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerStorage {
    pub peer_num: i16,
    pub shards: Vec<bool>,
}

impl Accounts {
    pub fn new_default_test(num_peers: u8) -> Accounts {
        let mut accounts = Accounts::new();
        if num_peers == 1 {
            accounts.add_peer(0, 0, "11111111");
        } else if num_peers == 2 {
            accounts.add_peer(0, 0, "00001111");
            accounts.add_peer(0, 1, "11110000");
        } else if num_peers == 3 {
            accounts.add_peer(0, 0, "11000000");
            accounts.add_peer(0, 1, "00110000");
            accounts.add_peer(0, 2, "00001111");
        } else if num_peers == 8 {
            accounts.add_peer(0, 0, "10000000");
            accounts.add_peer(0, 1, "01000000");
            accounts.add_peer(0, 2, "00100000");
            accounts.add_peer(0, 3, "00010000");
            accounts.add_peer(0, 4, "00001000");
            accounts.add_peer(0, 5, "00000100");
            accounts.add_peer(0, 6, "00000110");
            accounts.add_peer(0, 7, "00000011");
        } else {
            panic!("Unknown number of default peers");
        }
        accounts
    }

    pub fn new() -> Accounts {
        Accounts {
            peer_storage: HashMap::new(),
        }
    }

    pub fn get_shards(&self, account_num: i16, peer_num: i16) -> Option<Vec<bool>> {
        if let Some(peer_storage) = self.peer_storage.get(&account_num) {
            for entry in peer_storage {
                if entry.peer_num == peer_num {
                    return Some(entry.shards.clone());
                }
            }
        }
        None
    }

    /// Get the peer that stores a given shard
    pub fn get_peer_num(&self, account_num: i16, shard_idx: usize) -> i16 {
        if let Some(peer_storage) = self.peer_storage.get(&account_num) {
            for entry in peer_storage {
                if entry.shards[shard_idx] {
                    return entry.peer_num;
                }
            }
        }
        panic!("Failed to find peer num by shard idx");
    }

    pub fn add_peer(&mut self, account_num: i16, peer_num: i16, shards: &str) {
        let ps = PeerStorage {
            peer_num,
            shards: string_to_vec_bool(shards),
        };
        let peers = self.peer_storage.entry(account_num).or_insert(Vec::new());
        peers.push(ps);
    }

    pub fn read(&mut self, path: &Path) {
        let account_json_path = Path::new(path).join("account.json");
        let json_str =
            read_to_string(&account_json_path).expect(&format!("Could not open peer ID file: {:?}", account_json_path));
        let ps: Vec<PeerStorage> = serde_json::from_str(&json_str).expect("Could not parse peer ID json file");
        let account_num: i16 = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        for p in ps {
            let peers = self.peer_storage.entry(account_num).or_insert(Vec::new());
            peers.push(p);
        }
    }

    pub fn write(&self, path: &Path) {
        let _ = std::fs::create_dir_all(&path);
        let account_num: i16 = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        let account_json_path = Path::new(path).join("account.json");
        let json_str = serde_json::to_string_pretty(&self.peer_storage.get(&account_num).unwrap())
            .expect("Could not encode peer IDs to json format");
        write(&account_json_path, json_str).expect("Could not write peer IDs to json file");
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::net::*;
    use std::result::Result;

    #[test]
    fn read_write() -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}
