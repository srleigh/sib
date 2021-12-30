use super::file_tree::{FileTree, FileTreeChunkIter, FileTreeShardIter};
use super::shard::Shards;
use super::blob_downloader::BlobDownloader1;
use crate::hash_util::Hash;
use crate::payloads::RequestChunk;
use crate::tune::NUM_SHARDS;
use crate::util::{PeerId, ShardHash};
use std::collections::HashSet;

/// Request a chunk by either a specific peer, or by whichever peer should be storing that shard
pub enum RequestBy {
    Peer(String),
    ShardIdx(usize),
}

/// Keep track of state of download
///
/// Eg which chunks of filetree/shards to request next
pub struct DownloadManager {
    pub state: DownloadState,
}

impl DownloadManager {
    pub fn new() -> DownloadManager {
        DownloadManager {
            state: DownloadState::None,
        }
    }

    pub fn set_done(&mut self) {
        self.state = DownloadState::Done;
    }

    pub fn is_done(&self) -> bool {
        match self.state {
            DownloadState::Done => true,
            _ => false,
        }
    }

    pub fn is_initial(&self) -> bool {
        match self.state {
            DownloadState::None => true,
            _ => false,
        }
    }

    pub fn possibly_enough_shards_for_checkout(&self) -> bool {
        match self.state {
            DownloadState::ShardsChunksAll(_) => true,
            _ => false,
        }
    }

    /// See if we have enough shards of every blob to do a checkout
    pub fn enough_shards_for_checkout(&mut self, shards: &mut Shards) -> bool {
        let file_tree = match self.state {
            DownloadState::ShardsChunksAll((ref chunk_iters, _)) => &chunk_iters[0].shard_iter.file_tree,
            _ => return false,
        };

        for entry in file_tree.blobs.iter() {
            let received_shards = entry
                .shards
                .iter()
                .filter(|x| shards.all_chunks_received(x)) // TODO: should there be a verify here?
                .count();
            if received_shards < crate::tune::DATA_SHARDS {
                return false;
            }
        }
        return true;
    }

    pub fn might_request_download(&self) -> bool {
        match self.state {
            DownloadState::FileTree(_) => true,
            DownloadState::ShardsChunk0(_) => true,
            DownloadState::ShardsChunksAll(_) => true,
            _ => false,
        }
    }

    /// Checks if the complete file tree has been downloaded
    ///
    /// If so, then downloading proceeds onto next step
    pub fn check_file_tree_complete(&mut self, shards: &mut Shards) {
        if let DownloadState::FileTree(ref mut file_tree_state) = self.state {
            if shards.all_chunks_received(&file_tree_state.hash) {
                // TODO: should there be a verify here?
                log::debug!("Downloaded whole file tree");
                let file_tree_str = shards.read_to_string(&file_tree_state.hash);
                let file_tree = FileTree::decode(&file_tree_str);
                let file_tree_shard_iterator = FileTreeShardIter::new(file_tree);
                let shard_chunk_0_state = (file_tree_shard_iterator, Some(file_tree_state.peer_num.clone()));
                self.state = DownloadState::ShardsChunk0(shard_chunk_0_state);
            }
        }
    }

    pub fn begin_download_file_tree(&mut self, file_tree_hash: Hash, uploading_peer: PeerId) {
        let file_tree_state = FileTreeRequestState::new(file_tree_hash, uploading_peer, 0);
        self.state = DownloadState::FileTree(file_tree_state);
    }

    pub fn begin_download_shards(&mut self, shard_iter: FileTreeShardIter, peer_id: Option<PeerId>) {
        self.state = DownloadState::ShardsChunk0((shard_iter, peer_id));
    }

    /// If a shard has all chunks but final hash does not match then delete whole shard
    pub fn reset_shards_failing_verification(&mut self, shards: &mut Shards) {
        let file_tree = match self.state {
            DownloadState::ShardsChunksAll((ref chunk_iters, _)) => &chunk_iters[0].shard_iter.file_tree,
            _ => {
                return;
            }
        };

        let mut fully_received_shards: Vec<ShardHash> = Vec::new();
        for entry in file_tree.blobs.iter() {
            let mut failed_verify: Vec<ShardHash> = entry
                .shards
                .iter()
                .filter(|x| shards.all_chunks_received(x))
                .map(|x| x.clone())
                .collect();
            fully_received_shards.append(&mut failed_verify);
        }
        for shard_hash in fully_received_shards {
            if !shards.is_hash_verified(&shard_hash) && !shards.verify_hash(&shard_hash) {
                log::warn!(
                    "Shard failed verification.  Deleting for retry.\nShard: {}",
                    &shard_hash
                );
                shards.delete(&shard_hash);
            }
        }
    }

    /// Get next chunk to request for download
    ///
    /// congested_shards:  Dont request shards from any in this list.  This is useful for peer
    /// connections that are currently congested.
    pub fn get_next_download(
        &mut self,
        shards: &mut Shards,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerId>,
        congested_shards: &Vec<bool>,
        account: &str,
    ) -> Option<(RequestChunk, RequestBy)> {
        match self.state {
            DownloadState::FileTree(_) => self.next_download_file_tree(account, shards),
            DownloadState::ShardsChunk0(_) => self.next_download_chunk_0(account, shards, my_shards),
            DownloadState::ShardsChunksAll(_) => {
                self.next_download_chunk_all(account, shards, my_shards, congested_peers, congested_shards)
            }
            _ => None,
        }
    }

    /// Download all chunks of file tree
    fn next_download_file_tree(&mut self, account: &str, shards: &mut Shards) -> Option<(RequestChunk, RequestBy)> {
        let file_tree_state = match &mut self.state {
            DownloadState::FileTree(x) => x,
            _ => {
                log::error!("Called next_download_file_tree from wrong download_state");
                return None;
            }
        };

        let total_chunks = shards.get_num_chunks(&file_tree_state.hash);
        let chunk_idx_out = file_tree_state.chunk_idx;
        if chunk_idx_out >= total_chunks {
            return None; // wait for last file tree chunk
        }
        file_tree_state.chunk_idx += 1;
        let request_by = RequestBy::Peer(file_tree_state.peer_num.clone());
        let request_chunk = RequestChunk::new(
            String::from(account),
            String::from("-1"),
            file_tree_state.hash.clone(),
            chunk_idx_out,
        );
        return Some((request_chunk, request_by));
    }

    /// Download the first chunk of every shard
    fn next_download_chunk_0(
        &mut self,
        account: &str,
        shards: &mut Shards,
        my_shards: &Vec<bool>,
    ) -> Option<(RequestChunk, RequestBy)> {
        let (file_tree_shard_iterator, peer_num) = match &mut self.state {
            DownloadState::ShardsChunk0(x) => x,
            _ => {
                log::error!("Called next_download_chunk_0 from wrong download.state");
                return None;
            }
        };
        while let Some((shard_idx, shard_hash)) = file_tree_shard_iterator.next() {
            if !my_shards[shard_idx] && peer_num.is_some() {
                continue;
            }
            if my_shards[shard_idx] && !peer_num.is_some() {
                continue;
            }
            if shards.all_chunks_received(&shard_hash) {
                continue;
            }
            let request_chunk = RequestChunk::new(String::from(account), String::from("-1"), shard_hash, 0);
            let request_by = match peer_num {
                Some(p) => RequestBy::Peer(p.clone()),
                None => RequestBy::ShardIdx(shard_idx.clone()),
            };
            return Some((request_chunk, request_by));
        }
        log::debug!("Finished requesting first chunk of all shards");
        let chunk_iter = FileTreeChunkIter::new(file_tree_shard_iterator.file_tree.clone());
        let mut chunk_iters = Vec::new();
        for _ in 0..NUM_SHARDS {
            chunk_iters.push(chunk_iter.clone());
        }
        self.state = DownloadState::ShardsChunksAll((chunk_iters, peer_num.clone()));
        return None;
    }

    /// Download all remaining chunks of all shards
    fn next_download_chunk_all(
        &mut self,
        account: &str,
        shards: &mut Shards,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerId>,
        congested_shards: &Vec<bool>,
    ) -> Option<(RequestChunk, RequestBy)> {
        let (chunk_iters, peer_num) = match &mut self.state {
            DownloadState::ShardsChunksAll(x) => x,
            _ => {
                log::error!("Called next_download_chunk_all from wrong download_state");
                return None;
            }
        };

        if let Some(uploading_peer) = peer_num {
            if congested_peers.contains(uploading_peer) {
                // uploading peer is congested, so can't request anything
                return None;
            }
        }
        let mut all_requests_sent = true;
        for (current_shard, chunk_iter) in chunk_iters.iter_mut().enumerate() {
            if congested_shards[current_shard] {
                all_requests_sent = false;
                continue;
            }
            while let Some((shard_idx, shard_hash, chunk_idx)) = chunk_iter.current() {
                if shard_idx != current_shard {
                    chunk_iter.next_shard();
                    continue;
                }
                if !my_shards[shard_idx] && peer_num.is_some() {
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
                if let Some(p) = peer_num {
                    return Some((request_chunk, RequestBy::Peer(p.clone())));
                } else {
                    return Some((request_chunk, RequestBy::ShardIdx(shard_idx.clone())));
                }
            }
        }
        if !all_requests_sent {
            // Can't make another request because of congestion,
            // but we are not done downloading yet.
            return None;
        }
        log::debug!("Download done");
        if let Some(_) = peer_num {
            // We are downloading files because peer_num sent a new head.  No checkout needed.
            self.state = DownloadState::Done;
        } else {
            // We are downloading files because of a download request.  All shards recieved,
            // now we wait for checkout.
        }
        None
    }
}

/// Iterates though all pieces of data needed to checkout a specific hash
///
/// Downloads file tree, first chunks of all shards, then all chunks of all shards
pub enum DownloadState {
    None,
    FileTree(FileTreeRequestState),
    // File tree shard iterator, possible peer_num to download from
    ShardsChunk0((FileTreeShardIter, Option<PeerId>)),
    // Vec of chunk iters for each shard, possible peer to download from
    //ShardsChunksAll(BlobDownloader1), // TODO make array instead of vec?
    ShardsChunksAll((Vec<FileTreeChunkIter>, Option<PeerId>)), // TODO make array instead of vec?
    Done,
}

pub struct FileTreeRequestState {
    pub hash: ShardHash,
    pub peer_num: String,
    pub chunk_idx: u64,
}

impl FileTreeRequestState {
    pub fn new(hash: ShardHash, peer_num: String, chunk_idx: u64) -> FileTreeRequestState {
        FileTreeRequestState {
            hash,
            peer_num,
            chunk_idx,
        }
    }
}
