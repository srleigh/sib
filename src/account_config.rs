use crate::util::PeerKey;
use log::{error, info};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Which peer shall store which shards
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerShardAssignment {
    pub peer_num: PeerKey,
    pub shards: Vec<bool>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct AccountConfig {
    pub storage: Vec<PeerShardAssignment>,
    /// Public key of owner of account stored as hex
    pub public_key: PeerKey,
    /// Nonce for all account actions to prevent replay attacks
    pub nonce: u64,
    /// Minimum number of shards stored for verification to be considered success
    pub min_safe_shards: u8,
}

impl AccountConfig {
    /// Empty config with no peers
    pub fn new() -> AccountConfig {
        AccountConfig {
            storage: Vec::new(),
            public_key: String::new(),
            nonce: 0,
            min_safe_shards: 6,
        }
    }

    /// Save to json
    pub fn save(&self, account_path: &Path) {
        let config_path = Path::new(account_path).join("config.json");
        let _ = crate::util::write_to_json(&self, &config_path);
    }

    /// Creates emtpy config if config files doesn't exist
    pub fn load(account_path: &Path) -> AccountConfig {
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
