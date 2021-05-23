use crate::crypto::Crypto;
use crate::local_fs::{LocalFS, RequestBy};
use crate::payloads::{SaveChunk, AccountUpdate, Download, Head, RequestChunk, Signed, VerifyOverallStatusTransfering};
use crate::tune::NUM_SHARDS;
use crate::util::{string_to_vec_bool, vec_bool_or, AccountKey, PeerKey, ShardHash};
use log::{error, info, warn};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use crate::verification::Verification;
use crate::account_config::{AccountConfig, PeerShardAssignment};

pub struct Accounts {
    pub accounts: HashMap<AccountKey, Account>,
    next_cycle_time: Instant, // Next time to cycle
}

pub struct Account {
    config: AccountConfig,
    pub local_fs: LocalFS,
    /// Private key of owner of account.  Used for signing and encrypt/decrypting.
    master_key: Option<Arc<Crypto>>,
    account_path: PathBuf,
    verification: Verification,
    /// Shards of the account that the local peer should store
    my_shards_cache: Vec<bool>,        // Cached because expensive to compute
    /// Shards that can't transfer right now because of congestion
    congested_shards_cache: Vec<bool>, // Cached because expensive to compute
}


impl Accounts {
    pub fn new_default_test(sync_path: &Path, num_peers: u8) -> Accounts {
        let mut accounts = Accounts::new();
        let master_key = Crypto::new(&String::from("hunter2"));
        let account_num = master_key.pub_hex();
        let account_path = Path::new(sync_path).join(".sib").join(account_num.clone());
        let _ = std::fs::create_dir_all(&account_path);
        let mut p_adder = |peer_num: &str, shards: &str| {
            let p_id = Crypto::new(peer_num).pub_hex();
            accounts.add_peer(&account_path, account_num.clone(), p_id, shards);
        };
        if num_peers == 1 {
            p_adder("0", "11111111");
        } else if num_peers == 2 {
            p_adder("0", "00001111");
            p_adder("1", "11110000");
        } else if num_peers == 3 {
            p_adder("0", "11000000");
            p_adder("1", "00110000");
            p_adder("2", "00001111");
        } else if num_peers == 8 {
            p_adder("0", "10000000");
            p_adder("1", "01000000");
            p_adder("2", "00100000");
            p_adder("3", "00010000");
            p_adder("4", "00001000");
            p_adder("5", "00000100");
            p_adder("6", "00000110");
            p_adder("7", "00000011");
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
            next_cycle_time: Instant::now(),
        }
    }

    /// Cycles twice per second
    ///
    /// Cycles all local_fs and does checkout if download is finished
    pub fn cycle(&mut self, now: &Instant) -> bool {
        if self.next_cycle_time > *now {
            return false;
        }
        self.next_cycle_time = *now + Duration::from_millis(500);
        let mut download_finished = false;
        for (_k, account) in self.accounts.iter_mut() {
            // No need to cycle local_fs if no master key because cycle is only used for
            // downloading which is impossible without master key.
            if let Some(ref key) = account.master_key {
                if account.local_fs.cycle(key.clone()) {
                    let act_str = account.public_key()[0..4].to_string();
                    info!("Checkout for account {} finished", act_str);
                    download_finished = true;
                }
            }
        }
        download_finished
    }

    pub fn add_account(&mut self, account_path: &Path) {
        let _ = std::fs::create_dir_all(&account_path);
        let account_num: String = account_path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        self.accounts.insert(account_num.clone(), Account::new(account_path));
    }

    pub fn update_config(&mut self, update: AccountUpdate) {
        let account = match self.accounts.get_mut(&update.account) {
            Some(a) => a,
            None => {
                warn!("Tried to update account config, but account does not exist.  Ignoring.");
                warn!("Account: {}", update.account);
                return;
            }
        };
        if !update.verify(account.config.nonce) {
            warn!("Tried to update account config, but verification failed.  Ignoring.");
            warn!("Account: {}", update.account);
            return;
        }
        account.set_config(update.config);
        account.config.nonce = update.nonce;
    }

    pub fn remove_account(&mut self, account: String) {
        let account_path = self.accounts.get(&account).unwrap().local_fs.account_path.clone();
        let _ = self.accounts.remove(&account);
        let _ = std::fs::remove_dir_all(account_path);
    }

    pub fn verify_percent(&mut self, account_num: &str, peer_num: &str, hash: ShardHash) -> (i64, i64) {
        let my_shards = self.get_shards(account_num, peer_num);
        if let Some(account) = self.accounts.get_mut(account_num) {
            return account.local_fs.verify_percent(hash, &my_shards);
        } else {
            warn!("Tried to verify non-existent account.");
            warn!("Account: {:?}\nHash: {:?}", account_num, hash);
            return (0, -1);
        }
    }

    pub fn download_status(&mut self, account_num: &str) -> Download {
        if let Some(account) = self.accounts.get_mut(account_num) {
            if account.local_fs.is_done() {
                return Download::StatusDone();
            } else if account.local_fs.is_not_started() {
                return Download::StatusNotStarted();
            }

            let all_shards = vec![true; NUM_SHARDS];
            if let Some(file_tree_hash) = account.current_file_tree_hash() {
                let (ver, tot) = account.local_fs.verify_percent(file_tree_hash, &all_shards);
                return Download::StatusPending(ver, tot);
            }
            return Download::StatusPending(0, -1);
        }
        error!("Tried to get download status, but could not find account.");
        error!("Account: {}", account_num);
        Download::StatusFailed() // TODO find better way to detect failure
    }

    pub fn begin_download(&mut self, account_num: &str) {
        if let Some(account) = self.accounts.get_mut(account_num) {
            return account.local_fs.begin_download();
        }
        error!("Tried to begin download, but could not find account");
    }

    pub fn get_chunk(&mut self, account_num: &str, hash: &ShardHash, chunk_idx: u64, buf: &mut [u8]) -> (u64, u64) {
        if let Some(account) = self.accounts.get_mut(account_num) {
            return account.local_fs.get_chunk(hash, chunk_idx, buf);
        }
        error!("Tried to get chunk, but could not find account.");
        error!("Account: {}", account_num);
        (0, 0)
    }

    pub fn get_next_download(
        &mut self,
        congested_peers: &HashSet<PeerKey>,
    ) -> Option<(RequestChunk, RequestBy, AccountKey)> {
        for (account_id, account) in self.accounts.iter_mut() {
            let next_download = account.get_next_download(congested_peers, &account_id);
            if let Some((chunk, request_by)) = next_download {
                return Some((chunk, request_by, account_id.clone()));
            }
        }
        None
    }

    pub fn get_shards(&self, account_num: &str, peer_num: &str) -> Vec<bool> {
        if let Some(account) = self.accounts.get(account_num) {
            return account.get_shards(peer_num);
        }
        error!("Tried to get shards, but account doesn't exist.");
        error!("Account: {}\npeer_num: {}", account_num, peer_num);
        string_to_vec_bool("00000000")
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
        self.accounts
            .entry(account_num)
            .or_insert(Account::new(account_path))
            .add_peer(peer_num, shards);
    }

    /// Load account info from json files
    pub fn load(&mut self, path: &Path) {
        let account = Account::load(path);
        let account_num: String = path.file_name().unwrap().to_str().unwrap().parse().unwrap();
        self.accounts.insert(account_num, account);
    }

    /// Save account info to json files
    pub fn save(&self) {
        for (_key, account) in self.accounts.iter() {
            account.save();
        }
    }

    /// If staging has just finished return the signed head, account and peers to notify
    pub fn get_next_staging_head(&mut self) -> Option<(Head, AccountKey, AccountUpdate, Vec<PeerKey>)> {
        for (account_id, account) in self.accounts.iter_mut() {
            let mut head = match account.local_fs.get_next_staging_head() {
                Some(h) => h,
                None => continue,
            };
            let mut account_update = account.create_account_update();
            head.nonce = account.next_nonce();
            let master_key = match &(account.master_key) {
                Some(k) => k,
                None => {
                    error!("Tried to sign head, but no master key for account {:?}", account_id);
                    return None;
                }
            };
            account_update.sign(master_key);
            head.sign(master_key);
            let mut peers: Vec<PeerKey> = Vec::new();
            for shard_assignments in account.config.storage.iter() {
                let peer = shard_assignments.peer_num.clone();
                peers.push(peer);
            }
            return Some((head, account_id.clone(), account_update, peers));
        }
        None
    }

    pub fn create_account_update(&mut self, account_id: &AccountKey) -> Option<AccountUpdate> {
        if let Some(ref mut account) = self.accounts.get_mut(account_id) {
            return Some(account.create_account_update());
        }
        None
    }

    pub fn set_master_key(&mut self, account_id: &str, password: &str) {
        if let Some(ref mut account) = self.accounts.get_mut(account_id) {
            account.set_master_key(password);
            return;
        }
        error!("Tried to set account master key, but could not find account");
    }

    /// Notify account that there is a new head
    ///
    /// Downloading responsible shards will begin
    pub fn new_head(&mut self, head: Head) {
        let ref mut account = match self.accounts.get_mut(&head.account) {
            Some(a) => a,
            None => {
                error!("Tried to access account in new_head, but account does not exist");
                error!("Account: {:?}", head.account);
                return;
            }
        };
        if !head.verify(account.config.nonce) {
            warn!("Failed to verify new head, ignoring.");
            warn!("Account: {:?}, file_tree_hash: {:?}", head.account, head.file_tree_hash);
            return;
        }
        account.config.nonce = head.nonce;
        account.local_fs.new_head(head);
    }

    /// Remove any shards for this peer of this account if not needed
    ///
    /// Only need to keep shards currently pointed to by HEAD.
    pub fn clean_peers_shards(&mut self, account_id: &str, peer_num: &str) {
        let my_shards = self.get_shards(account_id, peer_num);
        self.clean_shards(account_id, &my_shards);
    }

    /// Remove all shards from old file trees
    ///
    /// Keep all shards from current file tree even if not belonging to this peer
    pub fn clean_old_shards(&mut self, account_id: &str) {
        let all_shards = string_to_vec_bool("111111111");
        self.clean_shards(account_id, &all_shards);
    }
    
    fn clean_shards(&mut self, account_id: &str, shard_ids: &Vec<bool>) {
        if let Some(ref mut account) = self.accounts.get_mut(account_id) {
            account.local_fs.clean_all(shard_ids);
        } else {
            // TODO this error is hit a lot, but is not really harmful
            warn!("Cleaning shards failed");
            warn!("Could not find account.\n Account: {}", account_id);
        }
    }

    pub fn verify_update_nonce(&mut self, payload: &dyn Signed) -> bool {
        if let Some(ref mut account) = self.accounts.get_mut(&payload.account()) {
            return account.verify_update_nonce(payload);
        }
        false
    }

    pub fn sign(&mut self, payload: &mut dyn Signed) {
        if let Some(ref mut account) = self.accounts.get_mut(&payload.account()) {
            account.sign(payload);
        }
    }

    pub fn is_staging(&self, account_id: &str) -> bool {
        if let Some(ref account) = self.accounts.get(account_id) {
            return account.local_fs.is_staging();
        }
        false
    }

    /// Try to begin staging
    ///
    /// Issues log error/warning on failure
    pub fn begin_staging(&mut self, account_id: &str, peer_num: String) {
        let p_log = peer_num[0..4].to_string();
        let ref mut account = match self.accounts.get_mut(account_id) {
            Some(a) => a,
            None => {
                error!("[{}] Tried to stage to non-existing account.", p_log);
                error!("Account: {}", account_id);
                return;
            }
        };
        if account.local_fs.is_staging() {
            warn!("[{}] Already staging.  Ignoring new staging request", peer_num);
            return;
        }
        let key = match account.master_key.clone() {
            Some(k) => k,
            None => {
                error!("[{}] Tried to stage, but account does not have master key.", p_log);
                error!("Account: {}", account_id);
                return;
            }
        };
        info!("[{}] Beginning staging", p_log);
        account.local_fs.begin_staging(peer_num, key, account.config.nonce);
        account.config.nonce += 2;
        self.verify_reset(account_id);
    }

    /// Are any accounts currently in verification process?
    pub fn any_accounts_verifying(&self) -> Option<AccountKey> {
        for (account_id, account) in self.accounts.iter() {
            let (ver, tot) = account.verified_percent();
            if tot > 0 && ver == tot {
                // Already fully verified
                continue;
            }
            if tot > 0 && ver != tot {
                // Only partially verified
                return Some(account_id.clone());
            }
            if account.verification_started() {
                return Some(account_id.clone());
            }
        }
        None
    }

    pub fn verification_started(&self, account_key: &str) -> bool {
        if let Some(account) = &self.accounts.get(account_key) {
            return account.verification_started();
        }
        false
    }

    pub fn verify_stats(&self, account_key: &str) -> VerifyOverallStatusTransfering {
        if let Some(account) = &self.accounts.get(account_key) {
            return account.verify_stats();
        }
        VerifyOverallStatusTransfering::insufficient_data(account_key.to_string())
    }

    /// Start verification process
    ///
    /// Get head hash, and list of peers to send verification requests to.
    /// Returns empty hash on fail.
    pub fn verify_retry(&mut self, account_key: &str, peer_num: PeerKey) -> (ShardHash, Vec<PeerKey>) {
        if let Some(account) = &mut self.accounts.get_mut(account_key) {
            return account.verify_retry(peer_num);
        }
        (String::new(), Vec::new())
    }

    pub fn verify_reset(&mut self, account_key: &str) {
        if let Some(account) = &mut self.accounts.get_mut(account_key) {
            account.verify_reset();
        }
    }

    /// Save shard index info in a cache
    ///
    /// Expensive to calculate
    pub fn update_shard_caches(&mut self, peer_num: &PeerKey, congested_peers: &HashSet<PeerKey>) {
        for (_account_id, account) in self.accounts.iter_mut() {
            account.update_shard_caches(peer_num, congested_peers);
        }
    }

    /// Are we currently downloading chunks for any account
    pub fn might_request_download(&self) -> bool {
        for (_account_id, account) in self.accounts.iter() {
            if account.might_request_download() {
                return true;
            }
        }
        false
    }

    pub fn save_chunk(&mut self, chunk: SaveChunk) {
        if let Some(account) = &mut self.accounts.get_mut(&chunk.account) {
            account.local_fs.save_chunk(chunk);
        }
    }
}

impl Account {
    pub fn new(account_path: &Path) -> Account {
        Account {
            config: AccountConfig::new(),
            local_fs: LocalFS::new(account_path),
            master_key: None,
            account_path: PathBuf::from(account_path),
            verification: Verification::new(),
            my_shards_cache: Vec::new(),
            congested_shards_cache: Vec::new(),
        }
    }

    /// Create an AccountUpdate payload from current state
    pub fn create_account_update(&mut self) -> AccountUpdate {
        let mut config_no_nonce = self.config.clone();
        config_no_nonce.nonce = 0_64;
        AccountUpdate {
            account: self.config.public_key.clone(),
            config: config_no_nonce,
            signature: Vec::new(),
            nonce: self.next_nonce(),
        }
    }

    /// Verify payload and update account nonce if successs
    pub fn verify_update_nonce(&mut self, payload: &dyn Signed) -> bool {
        let verified = payload.verify(self.config.nonce);
        if verified {
            self.config.nonce = payload.nonce();
        }
        verified
    }

    /// Sign a payload with the next nonce
    pub fn sign(&mut self, payload: &mut dyn Signed) {
        payload.set_nonce(self.next_nonce());
        let master_key = match &(self.master_key) {
            Some(k) => k,
            None => {
                error!(
                    "Tried to sign payload, but no master key for account {:?}",
                    self.config.public_key
                );
                return;
            }
        };
        payload.sign(master_key);
    }

    pub fn might_request_download(&self) -> bool {
        self.local_fs.might_request_download()
    }

    pub fn update_shard_caches(&mut self, peer_num: &PeerKey, congested_peers: &HashSet<PeerKey>) {
        self.my_shards_cache = self.get_shards(peer_num);
        self.congested_shards_cache = self.get_shard_union(congested_peers);
    }

    pub fn add_peer(&mut self, peer_num: String, shards: &str) {
        let ps = PeerShardAssignment {
            peer_num,
            shards: string_to_vec_bool(shards),
        };
        self.config.storage.push(ps);
    }

    pub fn get_next_download(
        &mut self,
        congested_peers: &HashSet<PeerKey>,
        account: &str,
    ) -> Option<(RequestChunk, RequestBy)> {
        self.local_fs.get_next_download(
            &self.my_shards_cache,
            congested_peers,
            &self.congested_shards_cache,
            account,
        )
    }

    /// Save the verification status of this peer
    ///
    /// If peer is fully verified then delete any local shards that peer already has.
    pub fn peer_verification(&mut self, peer_num: PeerKey, file_tree_hash: &ShardHash, verified: (i64, i64)) {
        let (ver, tot) = verified;
        if tot > 0 && ver == tot {
            let verified_shards = self.get_shards(&peer_num);
            self.local_fs.clean_one_file_tree(file_tree_hash, &verified_shards);
        }
        self.verification.peer_verification(peer_num, verified);
    }

    /// Reset last peer verification statuses
    pub fn verify_reset(&mut self){
        self.verification.reset(&self.config);
    }

    /// Get head hash and all peers to verify
    ///
    /// Also verifies local shards.
    /// Starts from verification status from last attempt, unless verify_reset was called.
    pub fn verify_retry(&mut self, peer_num: PeerKey) -> (ShardHash, Vec<PeerKey>) {
        let head = match self.local_fs.load_head() {
            Ok(x) => x,
            Err(_) => {
                let p = peer_num[0..4].to_string();
                warn!("[{}] Tried to send verification, but head file was not found", p);
                return (String::new(), Vec::new());
            }
        };

        let mut peers_to_verify = self.config.peers();
        peers_to_verify.retain(|p| *p != peer_num);
        let my_shards = self.get_shards(&peer_num);
        // Verify shards
        let self_verified = self.local_fs.verify_percent(head.file_tree_hash.clone(), &my_shards);
        self.verification.peer_verification(peer_num, self_verified);
        self.verification.set_head(head.clone());
        (head.file_tree_hash, peers_to_verify)
    }

    /// Has verification process been started
    pub fn verification_started(&self) -> bool {
        if let Some(ft_hash) = self.current_file_tree_hash() {
            if self.verification.file_tree_hash() != ft_hash {
                return false; // Verification doesn't match current head, or was never started
            }
            return true;
        }
        return false;
    }

    pub fn verify_stats(&self) -> VerifyOverallStatusTransfering {
        let account = self.config.public_key.clone();
        let ft_hash = match self.current_file_tree_hash() {
            Some(x) => x,
            _ => {
                return VerifyOverallStatusTransfering::insufficient_data(account);
            }
        };
        if self.verification.file_tree_hash() != ft_hash {
            // Verification doesn't match current head, or was never started
            return VerifyOverallStatusTransfering::insufficient_data(account);
        }
        return self.verification.stats(account, &self.config);
    }

    /// Have all peers verified that they store all required shards of this account?
    ///
    /// Returns a fraction of verified chunks to all chunks.
    /// Returns -1 for all chunks if currently unknown how many chunks there are.
    pub fn verified_percent(&self) -> (i64, i64) {
        let ft_hash = match self.current_file_tree_hash() {
            Some(x) => x,
            _ => return (0, -1),
        };
        if self.verification.file_tree_hash() != ft_hash {
            return (0, -1); // Verification doesn't match current head, or was never started
        }
        self.verification.verified_percent()
    }

    /// Get file tree hash pointed to by current head
    ///
    /// None when there is no head yet, or error reading it
    pub fn current_file_tree_hash(&self) -> Option<ShardHash> {
        if let Ok(h) = self.local_fs.current_file_tree_hash() {
            return Some(h);
        }
        None
    }

    pub fn get_shard_union(&self, peers: &HashSet<PeerKey>) -> Vec<bool> {
        let mut shard_union = vec![false; NUM_SHARDS];
        for entry in &self.config.storage {
            if peers.contains(&entry.peer_num) {
                vec_bool_or(&mut shard_union, &entry.shards);
            }
        }
        shard_union
    }

    pub fn get_shards(&self, peer_num: &str) -> Vec<bool> {
        for entry in &self.config.storage {
            if entry.peer_num == peer_num {
                return entry.shards.clone();
            }
        }
        vec![false; NUM_SHARDS]
    }

    pub fn generate_from_pass(sync_path: &Path, pwd: &str) -> Account {
        let master_key = Crypto::new(pwd);
        let account_num = master_key.pub_hex();
        let account_path = Path::new(sync_path).join(".sib").join(account_num.clone());
        let _ = std::fs::create_dir_all(&account_path);
        let mut account = Account::new(&account_path);
        account.set_master_key(pwd);
        account
    }

    pub fn set_master_key(&mut self, password: &str) {
        let master_key = Crypto::new(password);
        self.config.public_key = master_key.pub_hex();
        self.master_key = Some(Arc::new(master_key));
    }

    pub fn verify(&self, message: &[u8], sig: &[u8]) -> bool {
        let raw_key = data_encoding::BASE32_NOPAD
            .decode(&self.config.public_key.as_bytes())
            .unwrap();
        Crypto::verify(&raw_key, message, sig)
    }

    /// Save keys and config to jsons
    pub fn save(&self) {
        if let Some(ref master_key) = self.master_key {
            master_key.save(&self.account_path);
        }
        self.config.save(&self.account_path);
    }

    /// Load keys and config from jsons
    pub fn load(account_path: &Path) -> Account {
        let mut account = Account::new(account_path);
        let seed_path = Path::new(account_path).join("seed.json");
        if seed_path.exists() {
            account.master_key = Some(Arc::new(Crypto::load(account_path)));
        }
        account.config = AccountConfig::load(account_path);
        account
    }

    pub fn public_key(&self) -> String {
        self.account_path.file_name().unwrap().to_string_lossy().to_string()
    }

    pub fn set_config(&mut self, config: AccountConfig) {
        self.config = config;
    }

    pub fn get_config(&self) -> AccountConfig {
        self.config.clone()
    }

    /// Get next nonce to use
    ///
    /// Increments nonce, so safe to call repeatedly
    pub fn next_nonce(&mut self) -> u64 {
        self.config.nonce += 1;
        self.config.nonce
    }

    pub fn set_nonce(&mut self, nonce: u64) {
        self.config.nonce = nonce;
    }

    pub fn verify_nonce(&self, nonce: u64) -> bool {
        return nonce > self.config.nonce;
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
    fn save_load() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut test_path = std::env::current_dir()?;
        test_path.push("test_accounts_save_load");
        let account_num = Crypto::new("hunter2").pub_hex();
        let account_path = Path::new(&test_path).join(".sib").join(account_num.clone());
        let _ = create_dir_all(&test_path);

        let accounts_before = Accounts::new_default_test(&test_path, 2);
        accounts_before.save();

        let mut accounts_after = Accounts::new_default_test(&test_path, 3);
        accounts_after.load(&account_path);

        let config_before = accounts_before.accounts.get(&account_num).unwrap().config.clone();
        let config_after = accounts_after.accounts.get(&account_num).unwrap().config.clone();
        assert_eq!(config_before, config_after);
        let _ = remove_dir_all(&test_path);
        Ok(())
    }
}
