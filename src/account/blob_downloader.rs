use crate::util::{ShardHash, PeerId};
use crate::payloads::RequestChunk;
use super::shard::Shards;
use std::collections::HashSet;
use super::file_tree::{FileTreeChunkIter, FileTreeShardIter};
use crate::tune::NUM_SHARDS;
use super::download::RequestBy;

pub struct BlobDownloader1{
    pub shard_iter: FileTreeShardIter,
    pub chunk_iters: Vec<FileTreeChunkIter>,
    pub possible_uploader: Option<PeerId>,  // possible peer_num to download from
}

impl BlobDownloader1{

    pub fn new(shard_iter: FileTreeShardIter, possible_uploader: Option<PeerId>) -> BlobDownloader1{
        let chunk_iter = FileTreeChunkIter::new(shard_iter.file_tree.clone());
        let mut chunk_iters = Vec::new();
        for _ in 0..NUM_SHARDS {
            chunk_iters.push(chunk_iter.clone());
        }
        BlobDownloader1{shard_iter, chunk_iters, possible_uploader}
    }

    /// Download all remaining chunks of all shards
    ///
    /// First requests first chunk of each shard, then downloads all remaining chunks
    pub fn next_download_chunk_all(
        &mut self,
        account: &str,
        shards: &mut Shards,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerId>,
        congested_shards: &Vec<bool>,
    ) -> (bool, Option<(RequestChunk, RequestBy)>) {

        // Download the first chunk of every shard
        while let Some((shard_idx, shard_hash)) = self.shard_iter.next() {
            if !my_shards[shard_idx] && self.possible_uploader.is_some() {
                continue;
            }
            if my_shards[shard_idx] && !self.possible_uploader.is_some() {
                continue;
            }
            if shards.all_chunks_received(&shard_hash) {
                continue;
            }
            let request_chunk = RequestChunk::new(String::from(account), String::from("-1"), shard_hash, 0);
            let request_by = match &self.possible_uploader{
                Some(p) => RequestBy::Peer(p.clone()),
                None => RequestBy::ShardIdx(shard_idx.clone()),
            };
            return (false,Some((request_chunk, request_by)));
        }
        log::debug!("Finished requesting first chunk of all shards");

        ///////////////////////

        if let Some(ref uploading_peer) = self.possible_uploader{
            if congested_peers.contains(uploading_peer) {
                // uploading peer is congested, so can't request anything
                return (false, None);
            }
        }
        let mut all_requests_sent = true;
        for (current_shard, chunk_iter) in self.chunk_iters.iter_mut().enumerate() {
            if congested_shards[current_shard] {
                all_requests_sent = false;
                continue;
            }
            while let Some((shard_idx, shard_hash, chunk_idx)) = chunk_iter.current() {
                if shard_idx != current_shard {
                    chunk_iter.next_shard();
                    continue;
                }
                if !my_shards[shard_idx] && self.possible_uploader.is_some() {
                    // We are uploading and I don't need to save this shard, so don't request it
                    chunk_iter.next_shard();
                    continue;
                }
                if !shards.is_chunk_received(shard_hash.clone(), 0) {
                    // Have not yet received first chunk of this shard.  Keep waiting.
                    all_requests_sent = false;
                    break;
                }
                let total_chunks = shards.get_num_chunks(&shard_hash) as usize;
                if chunk_idx >= total_chunks {
                    // we have requested last chunk for this shard
                    chunk_iter.next_shard();
                    continue;
                }
                if shards.is_chunk_received(shard_hash.clone(), chunk_idx as u64) {
                    // We already have this chunk
                    chunk_iter.next();
                    continue;
                }
                let request_chunk =
                    RequestChunk::new(String::from(account), String::from("-1"), shard_hash, chunk_idx as u64);
                chunk_iter.next();
                if let Some(ref p) = self.possible_uploader {
                    return (false, Some((request_chunk, RequestBy::Peer(p.clone()))));
                } else {
                    return (false, Some((request_chunk, RequestBy::ShardIdx(shard_idx.clone()))));
                }
            }
        }
        if !all_requests_sent {
            // Can't make another request because of congestion,
            // but we are not done downloading yet.
            return (false, None);
        }
        log::debug!("Download done");
        if let Some(_) = self.possible_uploader{
            // We are downloading files because peer_num sent a new head.  No checkout needed.
            return (true, None);
        } else {
            // We are downloading files because of a download request.  All shards recieved,
            // now we wait for checkout.
        }
        (false, None)
    }
}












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
