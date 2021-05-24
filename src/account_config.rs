use crate::util::PeerKey;
use crate::crypto::Crypto;
use serde::{Deserialize, Serialize};
use std::path::Path;
use crate::util::string_to_vec_bool;

/// Configuration information for one account
///
/// Information will be shared will all peers who store shards for this account.
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct AccountConfig {
    pub storage: Vec<PeerShardAssignment>,
    /// Public key of owner of account stored as hex
    pub public_key: PeerKey,
    /// Nonce for all account actions to prevent replay attacks
    pub nonce: u64,
}

/// Which peer shall store which shards
///
/// Several peers may store the same shards
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerShardAssignment {
    pub peer_num: PeerKey,
    pub shards: Vec<bool>,
}

impl AccountConfig {
    /// Empty config with no peers
    pub fn new() -> AccountConfig {
        AccountConfig {
            storage: Vec::new(),
            public_key: String::new(),
            nonce: 0,
        }
    }

    /// Generate a test config with given number of peers
    pub fn test_config(num_peers: u8) -> AccountConfig {
        let mut config = AccountConfig::new();
        let mut p_adder = |peer_num: &str, shards: &str| {
            let peer_num = Crypto::new(peer_num).pub_hex();
            let ps = PeerShardAssignment {
                peer_num,
                shards: string_to_vec_bool(shards),
            };
            config.storage.push(ps);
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
        config
    }

    /// Save to json
    pub fn save(&self, account_path: &Path) {
        let config_path = Path::new(account_path).join("config.json");
        let _ = crate::util::write_to_json(&self, &config_path);
    }

    /// Creates emtpy config if config files doesn't exist
    pub fn load(account_path: &Path) -> AccountConfig {
        use log::{error, info};
        let path = Path::new(account_path).join("config.json");
        if !path.exists() {
            info!("Couldn't find account config, using default");
            return AccountConfig::new();
        }
        match crate::util::read_from_json(&path) {
            Ok(c) => c,
            Err(e) => {
                error!("Couldn't load account config, using default\nError: {:?}", e);
                AccountConfig::new()
            }
        }
    }

    /// Get all peers in this config
    pub fn peers(&self) -> Vec<PeerKey> {
        self.storage
            .iter()
            .map(|val| val.peer_num.clone())
            .collect()
    }
}
