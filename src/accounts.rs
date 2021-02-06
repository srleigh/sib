use crate::crypto::Crypto;
use crate::local_fs::{LocalFS, RequestBy};
use crate::payloads::{Head, Signed};
use crate::util::{string_to_vec_bool, ShardHash};
use log::{error, info, warn};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub struct Accounts {
    pub accounts: HashMap<String, Account>,  // key: account id public key
}

pub struct Account {
    config: AccountConfig,
    pub local_fs: LocalFS,
    /// Private key of owner of account.  Used for signing and encrypt/decrypting.
    master_key: Option<Crypto>,
    account_path: PathBuf,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct AccountConfig {
    pub storage: Vec<PeerShardAssignment>,
    /// Public key of owner of account stored as hex
    public_key: String,
}

/// Which peer shall store which shards
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerShardAssignment {
    pub peer_num: String,
    pub shards: Vec<bool>,
}

impl Accounts {
    pub fn new_default_test(sync_path: &Path, num_peers: u8) -> Accounts {
        let mut accounts = Accounts::new();
        let master_key = Crypto::new(&String::from("hunter2"));
        let account_num = hex::encode(master_key.raw_public_key());
        let account_path = Path::new(sync_path).join(".sib").join(account_num.clone());
        let _ = std::fs::create_dir_all(&account_path);
        if num_peers == 1 {
            accounts.add_peer(&account_path, account_num.clone(), String::from("0"), "11111111");
        } else if num_peers == 2 {
            accounts.add_peer(&account_path, account_num.clone(),String::from("0"), "00001111");
            accounts.add_peer(&account_path, account_num.clone(),String::from("1"), "11110000");
        } else if num_peers == 3 {
            accounts.add_peer(&account_path, account_num.clone(),String::from("0"), "11000000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("1"), "00110000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("2"), "00001111");
        } else if num_peers == 8 {
            accounts.add_peer(&account_path, account_num.clone(),String::from("0"), "10000000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("1"), "01000000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("2"), "00100000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("3"), "00010000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("4"), "00001000");
            accounts.add_peer(&account_path, account_num.clone(),String::from("5"), "00000100");
            accounts.add_peer(&account_path, account_num.clone(),String::from("6"), "00000110");
            accounts.add_peer(&account_path, account_num.clone(),String::from("7"), "00000011");
        } else {
            panic!("Unknown number of default peers");
        }
        accounts
            .accounts
            .get_mut(&account_num)
            .unwrap()
            .set_master_key("hunter2");
        accounts
    }

    pub fn new() -> Accounts {
        Accounts {
            accounts: HashMap::new(),
        }
    }

    pub fn add_account(&mut self, account_path: &Path) {
        let _ = std::fs::create_dir_all(&account_path);
        let account_num: String = account_path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        self.accounts.insert(account_num.clone(), Account::new(account_path));
    }

    pub fn remove_account(&mut self, account: String) {
        let account_path = self.accounts.get(&account).unwrap().local_fs.account_path.clone();
        let _ = self.accounts.remove(&account);
        let _ = std::fs::remove_dir_all(account_path);
    }

    pub fn verify(&mut self, account_num: &str, peer_num: &str, hash: ShardHash) -> bool {
        let maybe_my_shards = self.get_shards(account_num, peer_num);
        if let Some(account) = self.accounts.get_mut(account_num) {
            if let Some(my_shards) = maybe_my_shards {
                return account.local_fs.verify(hash, &my_shards);
            }
            warn!(
                "Tried to verify account without this peer: {:?}, account: {:?}",
                peer_num, account_num
            );
            warn!("{:?}", account.config.storage);
            return false;
        } else {
            warn!(
                "Tried to verify non-existent account: {:?}, hash: {:?}",
                account_num, hash
            );
            return false;
        }
    }

    pub fn get_shards(&self, account_num: &str, peer_num: &str) -> Option<Vec<bool>> {
        if let Some(account) = self.accounts.get(account_num) {
            for entry in &account.config.storage {
                if entry.peer_num == peer_num {
                    return Some(entry.shards.clone());
                }
            }
        }
        None
    }

    /// Get the peer that stores a given shard
    pub fn get_peer_num(&self, account_num: &str, shard_idx: usize) -> String {
        if let Some(account) = self.accounts.get(account_num) {
            for entry in &account.config.storage {
                if entry.shards[shard_idx] {
                    return entry.peer_num.clone();
                }
            }
        }
        panic!("Failed to find peer num by shard idx");
    }

    pub fn add_peer(&mut self, account_path: &Path, account_num: String, peer_num: String, shards: &str) {
        let ps = PeerShardAssignment {
            peer_num,
            shards: string_to_vec_bool(shards),
        };
        self.accounts
            .entry(account_num)
            .or_insert(Account::new(account_path))
            .config
            .storage
            .push(ps);
    }

    /// Load account info from json files
    pub fn load(&mut self, path: &Path) {
        let account = Account::load(path);
        let account_num: String = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        self.accounts.insert(account_num, account);
    }
    
    /// Save account info to json files
    pub fn save(&self) {
        for (_key, account) in self.accounts.iter(){
            account.save();
        }
    }
    
    /// If staging has just finished return the signed head
    pub fn recv_staging_finished_head(&mut self, account_id: &str) -> Option<Head> {
        if let Some(ref mut account) = self.accounts.get_mut(account_id) {
            if let Some(mut head) = account.local_fs.recv_staging_finished_head() {
                if let Some(ref master_key) = account.master_key {
                    head.sign(master_key);
                    return Some(head);
                }
                error!("Tried to sign head, but no master key for account {:?}", account_id);
            }
            return None;
        }
        error!(
            "Tried to access account {:?} in recv_staging_finished_head, but account does not exist",
            account_id
        );
        return None;
    }

    pub fn set_master_key(&mut self, account_id: &str, password: &str) {
        if let Some(ref mut account) = self.accounts.get_mut(account_id) {
            account.set_master_key(password);
            return;
        }
        error!("Tried to set account master key, but could not find account");
    }

    pub fn new_head(&mut self, head: Head) {
        if let Some(ref mut account) = self.accounts.get_mut(&head.account) {
            if head.verify() {
                account.local_fs.new_head(head);
                return;
            }
            warn!(
                "Failed to verify new head, ignoring.  Account: {:?}, file_tree_hash: {:?}",
                head.account, head.file_tree_hash
            );
            return;
        }
        error!(
            "Tried to access account {:?} in new_head, but account does not exist",
            head.account
        );
    }

    /// Try to begin staging
    ///
    /// Issues log error/warning on failure
    pub fn begin_stage(&mut self, account_id: &str, peer_num: &str) {
        if let Some(ref mut account) = self.accounts.get_mut(account_id) {
            if account.local_fs.is_staging() {
                warn!("[{}] Already staging.  Ignoring new staging request", peer_num);
            }
            info!("[{}] Beginning staging", peer_num);
            account.local_fs.begin_stage_parallel(peer_num.to_string());
        } else {
            error!("[{}] Tried to stage to non-existing account: {}", peer_num, account_id);
        }
    }

    pub fn load_head(&self, account_id: &str) -> Option<ShardHash> {
        if let Some(ref account) = self.accounts.get(account_id) {
            if let Ok(head) = account.local_fs.load_head() {
                return Some(head);
            }
        }
        None
    }
}

impl Account {
    pub fn new(account_path: &Path) -> Account {
        Account {
            config: AccountConfig::new(),
            local_fs: LocalFS::new(account_path),
            master_key: None,
            account_path: PathBuf::from(account_path),
        }
    }

    pub fn generate_from_pass(sync_path: &Path, pwd: &str) -> Account {
        let master_key = Crypto::new(pwd);
        let account_num = hex::encode(master_key.raw_public_key());
        let account_path = Path::new(sync_path).join(".sib").join(account_num.clone());
        let _ = std::fs::create_dir_all(&account_path);
        let mut account = Account::new(&account_path);
        account.set_master_key(pwd);
        account
    }

    pub fn set_master_key(&mut self, password: &str) {
        let master_key = Crypto::new(password);
        self.config.public_key = hex::encode(master_key.raw_public_key());
        self.master_key = Some(master_key);
    }

    pub fn verify(&self, message: &[u8], sig: &[u8]) -> bool {
        let raw_key = hex::decode(&self.config.public_key).unwrap();
        Crypto::verify(&raw_key, message, sig)
    }

    /// Save keys and conig to jsons
    pub fn save(&self) {
        if let Some(ref master_key) = self.master_key {
            master_key.save(&self.account_path);
        }
        self.config.save(&self.account_path);
    }

    /// Load keys and conig from jsons
    pub fn load(account_path: &Path) -> Account {
        let mut account = Account::new(account_path);
        let seed_path = Path::new(account_path).join("seed.json");
        if seed_path.exists() {
            account.master_key = Some(Crypto::load(account_path));
        }
        account.config = AccountConfig::load(account_path);
        account
    }
}

impl AccountConfig {
    pub fn new() -> AccountConfig {
        AccountConfig {
            storage: Vec::new(),
            public_key: String::new(),
        }
    }

    pub fn save(&self, account_path: &Path) {
        use serde::Serialize;
        let config_path = Path::new(account_path).join("config.json");
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode account config to json format");
        std::fs::write(&config_path, json_str).expect("Could not write config.json file");
    }

    pub fn load(account_path: &Path) -> AccountConfig {
        use serde::Deserialize;
        let config_path = Path::new(account_path).join("config.json");
        let json_str = std::fs::read_to_string(config_path.clone())
            .expect(&format!("Could not open config.json file: {:?}", config_path));
        let config: AccountConfig = serde_json::from_str(&json_str).expect("Could not parse config.json file");
        config
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::net::*;
    use std::result::Result;

    #[test]
    fn save_load() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut test_path = std::env::current_dir()?;
        test_path.push("test_accounts_read_write");
        let account_num = hex::encode(Crypto::new("hunter2").raw_public_key());
        let account_path = Path::new(&test_path).join(".sib").join(account_num.clone());
        let _ = create_dir_all(&test_path);

        let accounts_before = Accounts::new_default_test(&test_path, 2);
        accounts_before.save();

        let mut accounts_after = Accounts::new_default_test(&test_path, 3);
        accounts_after.load(&account_path);

        let config_before = accounts_before.accounts.get(&account_num).unwrap().config.clone();
        let config_after = accounts_after.accounts.get(&account_num).unwrap().config.clone();
        assert_eq!(config_before, config_after);
        Ok(())
    }
}
