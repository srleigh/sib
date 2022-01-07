use super::account_config::AccountConfig;
use super::file_tree::FileTree;
use super::shard::Shards;
use crate::tune::NUM_SHARDS;
use crate::util::{PeerId, ShardHash};
use std::collections::HashSet;

struct ShardRequestState {
    hash: ShardHash,
    chunk_to_request: u64, // next chunk to request
}

struct BlobRequestState {
    shard_requests: Vec<ShardRequestState>,
}

impl BlobRequestState {
    pub fn new(shard_hashes: Vec<ShardHash>) -> BlobRequestState {
        let mut shard_requests = Vec::new();
        for hash in shard_hashes {
            shard_requests.push(ShardRequestState {
                hash,
                chunk_to_request: 0,
            });
        }
        BlobRequestState { shard_requests }
    }

    pub fn new_one_shard(shard_hash: &ShardHash) -> BlobRequestState {
        let mut shard_requests = Vec::new();
        for _shard_idx in 0..NUM_SHARDS {
            shard_requests.push(ShardRequestState {
                hash: shard_hash.clone(),
                chunk_to_request: 0,
            });
        }
        BlobRequestState { shard_requests }
    }
}

pub struct BlobDownloader {
    possible_uploader: Option<PeerId>, // possible peer_num to download from
    blob_requests: Vec<BlobRequestState>,
    retries_remaining: u8,
}

impl BlobDownloader {
    pub fn new() -> BlobDownloader{
        BlobDownloader {
            possible_uploader: None,
            blob_requests: Vec::new(),
            retries_remaining: 3,
        }
    }

    /// Download a blob consisting of a single shard
    ///
    /// Used for FileTrees that should be downloaded by all peers
    pub fn new_one_shard(hash: &ShardHash, possible_uploader: Option<PeerId>) -> BlobDownloader {
        let mut blob_downloader = BlobDownloader {
            possible_uploader,
            blob_requests: Vec::new(),
            retries_remaining: 5,
        };
        blob_downloader
            .blob_requests
            .push(BlobRequestState::new_one_shard(hash));
        blob_downloader
    }
     
    pub fn new_one_blob(shard_hashes: Vec<ShardHash>, possible_uploader: Option<PeerId>) -> BlobDownloader{
        let mut blob_downloader = BlobDownloader {
            possible_uploader,
            blob_requests: Vec::new(),
            retries_remaining: 3,
        };
        blob_downloader.add_one_blob(shard_hashes);
        blob_downloader
    }

    pub fn new_file_tree(file_tree: &FileTree, possible_uploader: Option<PeerId>) -> BlobDownloader {
        let mut blob_downloader = BlobDownloader {
            possible_uploader,
            blob_requests: Vec::new(),
            retries_remaining: 3,
        };
        for blob in &file_tree.blobs {
            blob_downloader.add_one_blob(blob.shards.clone());
        }
        blob_downloader
    }

    pub fn add_one_blob(&mut self, shard_hashes: Vec<ShardHash>) {
        self.blob_requests.push(BlobRequestState::new(shard_hashes));
    }

    pub fn reset_shards_failing_verification(&self, shards: &mut Shards) {
        for blob in &self.blob_requests {
            for shard in &blob.shard_requests {
                if !shards.all_chunks_received(&shard.hash) {
                    continue;
                }
                if shards.is_hash_verified(&shard.hash){
                    continue;
                }
                if !shards.verify_hash(&shard.hash) {
                    log::warn!(
                        "Shard failed verification.  Deleting for retry.\nShard: {}",
                        &shard.hash
                    );
                    // TODO also reset download state?
                    shards.delete(&shard.hash);
                }
            }
        }

    }

    pub fn get_uploading_peer(&self) -> Option<PeerId> {
        self.possible_uploader.clone()
    }

    /// Are there enough shards downloaded of every blob to do a checkout?
    pub fn enough_shards_for_checkout(&self, shards: &Shards) -> bool {
        for blob in &self.blob_requests {
            let mut complete_shards = 0;
            for shard in &blob.shard_requests {
                if shards.all_chunks_received(&shard.hash) {
                    complete_shards += 1;
                }
            }
            if complete_shards < crate::tune::DATA_SHARDS {
                return false;
            }
        }
        return true;
    }

    /// See if we have enough shards of a blob to reconstruct all shards.
    ///
    /// This only returns each reconstructable blob once.
    pub fn take_one_reconstructable_blob(&mut self, shards: &Shards) -> Option<Vec<ShardHash>> {
        let mut reconstructrable_blob_idx = None;
        for idx in 0..self.blob_requests.len(){
            let mut complete_shards = 0;
            for shard in &self.blob_requests[idx].shard_requests{
                if shards.all_chunks_received(&shard.hash){
                    complete_shards += 1;
                }
            }
            if complete_shards >= crate::tune::DATA_SHARDS{
                reconstructrable_blob_idx = Some(idx);
                break;
            }
        }
        match reconstructrable_blob_idx{
            Some(idx) =>{
                let request = self.blob_requests.swap_remove(idx);
                let out_shards: Vec<ShardHash> = request.shard_requests.iter().map(|s| {s.hash.clone()}).collect();
                return Some(out_shards);
            }
            None => return None,
        }
    }

    /// Download all remaining chunks of all shards
    ///
    /// Returns (True, None) when all chunks have been requested
    pub fn next_chunk_request(
        &mut self,
        shards: &mut Shards,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerId>,
        non_congested_shards: &Vec<bool>,
        account_config: &AccountConfig,
    ) -> (bool, Option<(PeerId, ShardHash, u64)>) {
        if let Some(ref uploading_peer) = self.possible_uploader {
            if congested_peers.contains(uploading_peer) {
                // uploading peer is congested, so can't request anything
                return (false, None);
            }
        }

        let mut all_requests_sent = true;
        for blob in &mut self.blob_requests {
            for shard_idx in 0..NUM_SHARDS {
                if !my_shards[shard_idx] && self.possible_uploader.is_some() {
                    continue;
                }
                if !non_congested_shards[shard_idx] {
                    all_requests_sent = false;
                    continue;
                }
                let shard_request = &mut blob.shard_requests[shard_idx];
                if shards.all_chunks_received(&shard_request.hash) {
                    continue;
                }

                if !shards.is_chunk_received(&shard_request.hash, 0) {
                    if shard_request.chunk_to_request == 0 {
                        let providing_peer = match &self.possible_uploader {
                            Some(p) => p.clone(),
                            None => {
                                match BlobDownloader::get_non_congested_peer(account_config, congested_peers, shard_idx)
                                {
                                    Some(p) => p,
                                    None => {
                                        all_requests_sent = false;
                                        continue;
                                    }
                                }
                            }
                        };
                        let chunk_idx = shard_request.chunk_to_request;
                        let shard_hash = shard_request.hash.clone();
                        shard_request.chunk_to_request += 1;
                        return (false, Some((providing_peer, shard_hash, chunk_idx)));
                    }
                    // Wait for first chunk before requesting remainder so we know how many total
                    // chunks.
                    all_requests_sent = false;
                    continue;
                }

                let total_chunks = shards.get_num_chunks(&shard_request.hash);
                loop {
                    if shard_request.chunk_to_request >= total_chunks {
                        // we have requested last chunk for this shard
                        break;
                    }
                    if shards.is_chunk_received(&shard_request.hash, shard_request.chunk_to_request) {
                        // We already have this chunk
                        shard_request.chunk_to_request += 1;
                        continue;
                    }
                    break;
                }
                if shard_request.chunk_to_request >= total_chunks {
                    // we have requested last chunk for this shard
                    continue;
                }

                let providing_peer = match &self.possible_uploader {
                    Some(p) => p.clone(),
                    None => match BlobDownloader::get_non_congested_peer(account_config, congested_peers, shard_idx) {
                        Some(p) => p,
                        None => {
                            all_requests_sent = false;
                            continue;
                        }
                    },
                };
                let chunk_idx = shard_request.chunk_to_request;
                let shard_hash = shard_request.hash.clone();
                shard_request.chunk_to_request += 1;
                return (false, Some((providing_peer, shard_hash, chunk_idx)));
            }
        }
        if !all_requests_sent {
            // Can't make another request because of congestion,
            // but we are not done downloading yet.
            return (false, None);
        }
        log::debug!("All requests sent");
        if self.do_retry() {
            return (false, None);
        }
        if let Some(_) = self.possible_uploader {
            // We are downloading files because peer_num sent a new head.  No checkout needed.
            return (true, None);
        } else {
            // We are downloading files because of a download request.  All shards recieved,
            // now we wait for checkout.
        }
        (false, None)
    }

    fn get_non_congested_peer(
        account_config: &AccountConfig,
        congested_peers: &HashSet<PeerId>,
        shard_idx: usize,
    ) -> Option<PeerId> {
        for peer in &account_config.storage {
            if !peer.shards[shard_idx] {
                continue;
            }
            if congested_peers.contains(&peer.peer_id) {
                continue;
            }
            return Some(peer.peer_id.clone());
        }
        None
    }

    /// Set all counters back to zero and request all chunks again (that have not already been
    /// received.
    fn do_retry(&mut self) -> bool {
        if self.retries_remaining == 0 {
            return false;
        }
        for blob in &mut self.blob_requests {
            for shard in &mut blob.shard_requests {
                shard.chunk_to_request = 0;
            }
        }
        self.retries_remaining -= 1;
        return true;
    }
}

/*

struct Requestees{
    pub peer: PeerId,
    pub response_percent: u8,  // [0,100] indicating what percentage of responses we got from this peer
}

// 1. Request first chunk from all possible peers (so we get shard size)
// 2. Request all subsequent chunks in round-robin fashion from all peers
// 3. At last chunk request calculate response rate of each peer.  For all un-received chunks
//      re-send requests using round-robin of only peers with response rates above 50% (or the one
//      highest rate)
// 4. Repeat from step 2
struct ShardRequestState{
    pub hash: ShardHash,
    pub num_chunks: usize,  // number of chunks in this shard.  Zero is still unknown.
    pub requestees: Vec<Requestees>,
    pub requested_chunks: Vec<u8>,  // idx of requestees.  255 means chunk received.
    pub next_requestee: u8,  // idx of requestees for next request.
}

enum BlobType{
    AllShards,
    EnoughToReconstruct,
}

struct BlobRequestState{
    pub blob_type: BlobType,
    pub shards: [Option<ShardRequestState>;NUM_SHARDS],
}

/// Stores a queue of blobs to download and keeps track of which chunks to request next
pub struct BlobDownloader{
    blob_requests: Vec<BlobRequestState>,
}

impl BlobDownloader{

    pub fn next_request(&mut self) {

    }

}

impl ShardRequestState{
    pub fn next_request(&mut self) -> Option<(PeerId, u64)>{
        if self.num_chunks == 0{
            if self.next_requestee as usize >= self.requestees.len(){
                return None;
            }
            let peer = self.requestees[self.next_requestee as usize].peer.clone();
            self.next_requestee+=1;
            return Some((peer, 0));
        }

        if self.requested_chunks.len() < self.num_chunks {
            if self.next_requestee as usize >= self.requestees.len(){
                self.next_requestee = 0;
            }
            let peer = self.requestees[self.next_requestee as usize].peer.clone();
            self.requested_chunks.push(self.next_requestee);
            self.next_requestee+=1;
            return Some((peer, 0));
        }

        // TODO: All chunks were requested.  Go back and calculate response_percent for each peer,
        // and request chunks with low responses again.

        None
    }
}
*/
