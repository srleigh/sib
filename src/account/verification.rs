use super::account_config::AccountConfig;
use crate::payloads::{Head, VerifyOverallStatusTransfering};
use crate::util::{AccountId, PeerId, ShardHash};
use std::collections::HashMap;

/// Maintains verification status for an account
///
/// We can query peers and they respond with how many shards they have
/// correctly stored.  That info is saved here.  We can then tell if the
/// overall data is complete, or if we need to keep waiting for an upload to
/// finish.
pub struct Verification {
    head: Option<Head>,
    /// PeerId, (i64,i64):  Which percent each peer has verified (verified, total)
    frac: HashMap<PeerId, (i64, i64)>,
}

impl Verification {
    pub fn new() -> Verification {
        Verification {
            head: None,
            frac: HashMap::new(),
        }
    }

    /// Resets all verification data back to 0.
    pub fn reset(&mut self, account_config: &AccountConfig) {
        *self = Verification::new();
        for peer in account_config.peers() {
            self.frac.insert(peer, (0, -1));
        }
    }

    pub fn file_tree_hash(&self) -> ShardHash {
        if let Some(ref h) = self.head {
            return h.file_tree_hash.clone();
        }
        String::new()
    }

    /// This will scale all current verification percent
    ///
    /// Useful if we get new partial head and instead of throwing away
    /// all old peer verifications we can just scale them for a decent approximation.
    fn scale_verification(&mut self, old_percent: u16, new_percent: u16) {
        if old_percent == 0 || new_percent == 0 {
            return;
        }
        for (_, (_, ref mut tot)) in self.frac.iter_mut() {
            *tot = *tot * new_percent as i64 / old_percent as i64;
        }
    }

    pub fn new_head(&mut self, head: Head) {
        if let Some(ref old_head) = self.head {
            let old_partial: u16 = old_head.partial_centi_percent;
            self.scale_verification(old_partial, head.partial_centi_percent);
        }
        self.head = Some(head);
    }

    /// Only accept new verification info if hash matches current head
    pub fn peer_verification(&mut self, file_tree_hash: &ShardHash, peer_id: PeerId, verified: (i64, i64)) {
        if let Some(ref head) = self.head {
            if head.file_tree_hash != *file_tree_hash {
                return;
            }
        } else {
            return;
        }
        self.frac.insert(peer_id, verified);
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

    /// Overall verificaiton stats for all chunks, peers, shards
    ///
    /// All status are scaled by head.partial_centi_percent
    pub fn stats(&self, account: AccountId, account_config: &AccountConfig) -> VerifyOverallStatusTransfering {
        use std::convert::TryFrom;
        let (mut verified_chunks, mut total_chunks) = self.verified_percent();
        let head_percent: i64;
        if let Some(ref h) = self.head {
            head_percent = h.partial_centi_percent as i64;
        } else {
            head_percent = 10_000;
        }
        if head_percent == 0 {
            let stats = VerifyOverallStatusTransfering {
                account,
                verified_chunks,
                total_chunks: -1,
                peer_stats: HashMap::new(),
                shard_stats: Vec::new(),
            };
            return stats;
        }
        total_chunks = total_chunks * 10_000 / head_percent;
        if verified_chunks == total_chunks && head_percent != 10_000 && verified_chunks > 0 {
            // Make sure rounding/precision issues never cause false 100% complete status
            verified_chunks -= 1;
        }

        // What percent has each peer verified
        let peer_stats: HashMap<PeerId, i16> = {
            let mut peer_stats = HashMap::new();
            for (peer_id, (ver, tot)) in self.frac.iter() {
                if *tot <= 0 {
                    peer_stats.insert(peer_id.clone(), -1);
                    continue;
                }
                if let Ok(per) = i16::try_from(10_000 * ver / tot * head_percent / 10_000) {
                    peer_stats.insert(peer_id.clone(), per);
                } else {
                    peer_stats.insert(peer_id.clone(), -1);
                }
            }
            peer_stats
        };

        // What percent has each shard idx been verified
        let shard_stats: Vec<i16> = {
            let num_shards = account_config.storage[0].shards.len();
            let mut shard_stats: Vec<i16> = vec![-1; num_shards];
            for peer_shard_assignment in account_config.storage.iter() {
                let peer_id = peer_shard_assignment.peer_id.clone();
                let perc = match peer_stats.get(&peer_id) {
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

#[cfg(test)]
mod test {
    use super::*;
    use crate::crypto::*;
    use crate::payloads::*;
    use crate::util::*;
    use std::error::Error;
    use std::result::Result;

    fn empty_head() -> Head {
        let account = String::new();
        let file_tree_hash = String::from("ft_hash");
        let file_tree_size = 0;
        let uploading_peer = String::new();
        let partial_centi_percent = 0;
        let signature = [1, 2, 3].to_vec();
        let nonce = 0_u64;
        Head {
            account,
            file_tree_hash,
            file_tree_size,
            uploading_peer,
            partial_centi_percent,
            signature,
            nonce,
        }
    }

    #[test]
    fn verification_percent() -> Result<(), Box<dyn Error>> {
        init_logger();

        let mut head = empty_head();
        let p0 = Crypto::new("0").pub_hex();
        let p1 = Crypto::new("1").pub_hex();
        let config = AccountConfig::test_config(2);
        let mut v = Verification::new();

        v.reset(&config);
        let (ver, tot) = v.verified_percent();
        assert_eq!((ver, tot), (0, -1));

        head.partial_centi_percent = 10_000;
        v.new_head(head.clone());
        v.peer_verification(&String::from("ft_hash"), p0.clone(), (0, 100));
        v.peer_verification(&String::from("ft_hash"), p1.clone(), (0, 100));
        let (ver, tot) = v.verified_percent();
        assert_eq!((ver, tot), (0, 200));

        v.peer_verification(&String::from("ft_hash"), p0.clone(), (50, 100));
        v.peer_verification(&String::from("ft_hash"), p1.clone(), (50, 100));
        let (ver, tot) = v.verified_percent();
        assert_eq!((ver, tot), (100, 200));

        head.partial_centi_percent = 5_000;
        v.new_head(head.clone());
        v.peer_verification(&String::from("ft_hash"), p0.clone(), (50, 100));
        v.peer_verification(&String::from("ft_hash"), p1.clone(), (50, 100));
        let (ver, tot) = v.verified_percent();
        assert_eq!((ver, tot), (100, 200)); // not dependent on head

        Ok(())
    }

    #[test]
    fn verification_stats_scaled_by_partial_head() -> Result<(), Box<dyn Error>> {
        init_logger();

        let mut head = empty_head();
        let p0 = Crypto::new("0").pub_hex();
        let p1 = Crypto::new("1").pub_hex();
        let config = AccountConfig::test_config(2);
        let mut v = Verification::new();

        v.reset(&config);
        let (ver, tot) = v.verified_percent();
        assert_eq!((ver, tot), (0, -1));

        // Head is 100%, so stats are not scaled
        head.partial_centi_percent = 10_000;
        v.new_head(head.clone());
        v.peer_verification(&String::from("ft_hash"), p0.clone(), (50, 100));
        v.peer_verification(&String::from("ft_hash"), p1.clone(), (50, 100));
        let stats = v.stats(String::new(), &config);
        assert_eq!(stats.verified_chunks, 100);
        assert_eq!(stats.total_chunks, 200);
        assert_eq!(*stats.peer_stats.get(&p0).unwrap(), 5_000);

        // Head is 50% so stats are half
        head.partial_centi_percent = 5_000;
        v.new_head(head.clone());
        v.peer_verification(&String::from("ft_hash"), p0.clone(), (50, 100));
        v.peer_verification(&String::from("ft_hash"), p1.clone(), (50, 100));
        let stats = v.stats(String::new(), &config);
        assert_eq!(stats.verified_chunks, 100);
        assert_eq!(stats.total_chunks, 400);
        assert_eq!(*stats.peer_stats.get(&p0).unwrap(), 2_500);

        head.partial_centi_percent = 5_000;
        v.new_head(head.clone());

        Ok(())
    }
}
