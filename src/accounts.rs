use crate::util::{string_to_vec_bool, ShardHash};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{read_to_string, write};
use std::path::Path;
use crate::local_fs::{LocalFS, RequestBy};
use log::warn;

type StorageConfig = Vec<PeerShardAssignment>;

pub struct Accounts {
    pub accounts: HashMap<i16, Account>, // key: account num
}

pub struct Account {
    storage_config: StorageConfig,
    pub local_fs: LocalFS,
}

impl Account {
    pub fn new(account_path: &Path) -> Account {
        Account {storage_config: StorageConfig::new(), local_fs: LocalFS::new(account_path)}
    }
}

/// Which peer shall store which shards
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerShardAssignment {
    pub peer_num: i16,
    pub shards: Vec<bool>,
}

impl Accounts {
    pub fn new_default_test(account_path: &Path, num_peers: u8) -> Accounts {
        let mut accounts = Accounts::new();
        if num_peers == 1 {
            accounts.add_peer(account_path, 0, 0, "11111111");
        } else if num_peers == 2 {
            accounts.add_peer(account_path, 0, 0, "00001111");
            accounts.add_peer(account_path, 0, 1, "11110000");
        } else if num_peers == 3 {
            accounts.add_peer(account_path, 0, 0, "11000000");
            accounts.add_peer(account_path, 0, 1, "00110000");
            accounts.add_peer(account_path, 0, 2, "00001111");
        } else if num_peers == 8 {
            accounts.add_peer(account_path, 0, 0, "10000000");
            accounts.add_peer(account_path, 0, 1, "01000000");
            accounts.add_peer(account_path, 0, 2, "00100000");
            accounts.add_peer(account_path, 0, 3, "00010000");
            accounts.add_peer(account_path, 0, 4, "00001000");
            accounts.add_peer(account_path, 0, 5, "00000100");
            accounts.add_peer(account_path, 0, 6, "00000110");
            accounts.add_peer(account_path, 0, 7, "00000011");
        } else {
            panic!("Unknown number of default peers");
        }
        accounts
    }

    pub fn new() -> Accounts {
        Accounts {
            accounts: HashMap::new(),
        }
    }


    pub fn add_account(&mut self, account_path: &Path) {
        let _ = std::fs::create_dir_all(&account_path);
        let account_num: i16 = account_path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        self.accounts.insert(account_num, Account::new(account_path));
    }


    pub fn remove_account(&mut self, account: i16) {
        let account_path = self.accounts.get(&account).unwrap().local_fs.account_path.clone();
        let _ = self.accounts.remove(&account);
        let _ = std::fs::remove_dir_all(account_path);
    }


    pub fn verify(&mut self, account_num: i16, peer_num: i16, hash: ShardHash) -> bool {
        let maybe_my_shards = self.get_shards(account_num, peer_num);
        if let Some(account) = self.accounts.get_mut(&account_num) {
            if let Some(my_shards) = maybe_my_shards{
                return account.local_fs.verify(hash, &my_shards);
            }
            warn!("Tried to verify account without this peer: {:?}, account: {:?}", peer_num, account_num);
            warn!("{:?}", account.storage_config);
            return false;
        }
        else
        {
            warn!("Tried to verify non-existent account: {:?}, hash: {:?}", account_num, hash);
            return false;
        }
    }


    pub fn get_shards(&self, account_num: i16, peer_num: i16) -> Option<Vec<bool>> {
        if let Some(account) = self.accounts.get(&account_num) {
            for entry in &account.storage_config {
                if entry.peer_num == peer_num {
                    return Some(entry.shards.clone());
                }
            }
        }
        None
    }


    /// Get the peer that stores a given shard
    pub fn get_peer_num(&self, account_num: i16, shard_idx: usize) -> i16 {
        if let Some(account) = self.accounts.get(&account_num) {
            for entry in &account.storage_config {
                if entry.shards[shard_idx] {
                    return entry.peer_num;
                }
            }
        }
        panic!("Failed to find peer num by shard idx");
    }

    pub fn add_peer(&mut self, account_path: &Path, account_num: i16, peer_num: i16, shards: &str) {
        let ps = PeerShardAssignment {
            peer_num,
            shards: string_to_vec_bool(shards),
        };
        self.accounts.entry(account_num).or_insert(Account::new(account_path)).storage_config.push(ps);
    }

    pub fn read(&mut self, path: &Path) {
        let account_json_path = Path::new(path).join("account.json");
        let json_str =
            read_to_string(&account_json_path).expect(&format!("Could not open peer ID file: {:?}", account_json_path));
        let ps: Vec<PeerShardAssignment> = serde_json::from_str(&json_str).expect("Could not parse peer ID json file");
        let account_num: i16 = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        for p in ps {
            self.accounts.entry(account_num).or_insert(Account::new(path)).storage_config.push(p);
        }
    }

    pub fn write(&self, path: &Path) {
        let _ = std::fs::create_dir_all(&path);
        let account_num: i16 = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        let account_json_path = Path::new(path).join("account.json");
        let json_str = serde_json::to_string_pretty(&self.accounts.get(&account_num).unwrap().storage_config)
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
