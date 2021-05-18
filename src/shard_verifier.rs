use crate::payloads::VerifyOverallStatusTransfering;
use crate::util::{AccountKey, PeerKey, ShardHash};
use std::collections::HashMap;
use crate::account_config::AccountConfig;

pub struct Verification {
    head: ShardHash,
    /// PeerKey, (i64,i64):  Which percent each peer has verified (verified, total)
    frac: HashMap<PeerKey, (i64, i64)>,
}

impl Verification {
    pub fn new() -> Verification {
        Verification {
            head: String::new(),
            frac: HashMap::new(),
        }
    }

    pub fn reset(&mut self, account_config: &AccountConfig) {
        *self = Verification::new();
        for peer in account_config.peers() {
            self.set_verified_peer(peer, (0, -1));
        }
    }

    pub fn head(&self) -> ShardHash {
        self.head.clone()
    }

    pub fn set_head(&mut self, head: ShardHash) {
        self.head = head;
    }

    pub fn set_verified_peer(&mut self, peer_num: PeerKey, verified: (i64, i64)) {
        self.frac.insert(peer_num, verified);
    }

    /// Have all peers verified that they store all required shards of this account?
    ///
    /// Returns a fraction of verified chunks to all chunks.
    /// Returns -1 for all chunks if currently unknown how many chunks there are.
    pub fn verified_percent(&self) -> (i64, i64) {
        let mut total_verified_chunks = 0_i64;
        let mut total_chunks = 0_i64;
        let mut unknown_total = false;
        for (v, t) in self.frac.values() {
            if *t < 0 {
                unknown_total = true;
            }
            total_verified_chunks += *v;
            total_chunks += *t;
        }
        if unknown_total {
            total_chunks = -1;
        }
        (total_verified_chunks, total_chunks)
    }

    pub fn stats(&self, account: AccountKey, account_config: &AccountConfig) -> VerifyOverallStatusTransfering {
        use std::convert::TryFrom;
        let (verified_chunks, total_chunks) = {
            let mut verified_chunks = 0_i64;
            let mut total_chunks = 0_i64;
            let mut unknown_total = false;
            for (v, t) in self.frac.values() {
                if *t < 0 {
                    unknown_total = true;
                }
                verified_chunks += *v;
                total_chunks += *t;
            }
            if unknown_total {
                total_chunks = -1;
            }
            (verified_chunks, total_chunks)
        };
        let peer_stats: HashMap<PeerKey, i16> = {
            let mut peer_stats = HashMap::new();
            for (peer_key, (ver, tot)) in self.frac.iter() {
                if *tot <= 0 {
                    peer_stats.insert(peer_key.clone(), -1);
                    continue;
                }
                if let Ok(per) = i16::try_from(10_000 * ver / tot) {
                    peer_stats.insert(peer_key.clone(), per);
                } else {
                    peer_stats.insert(peer_key.clone(), -1);
                }
            }
            peer_stats
        };
        let shard_stats: Vec<i16> = {
            let num_shards = account_config.storage[0].shards.len();
            let mut shard_stats: Vec<i16> = vec![-1; num_shards];
            for peer_shard_assignment in account_config.storage.iter() {
                let peer_key = peer_shard_assignment.peer_num.clone();
                let perc = match peer_stats.get(&peer_key) {
                    Some(p) => p,
                    None => continue,
                };
                for (idx, shall_store) in peer_shard_assignment.shards.iter().enumerate() {
                    if !*shall_store {
                        continue;
                    }
                    if shard_stats[idx] < *perc {
                        shard_stats[idx] = *perc;
                    }
                }
            }
            shard_stats
        };

        let stats = VerifyOverallStatusTransfering {
            account,
            verified_chunks,
            total_chunks,
            peer_stats,
            shard_stats,
        };
        return stats;
    }
}

