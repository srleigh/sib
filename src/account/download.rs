use super::file_tree::FileTree;
use super::shard::Shards;
use super::account_config::AccountConfig;
use super::blob_downloader::BlobDownloader;
use crate::hash_util::Hash;
use crate::util::{PeerId, ShardHash};
use crate::tune::NUM_SHARDS;
use std::collections::HashSet;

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
            DownloadState::AllShards(_) => true,
            _ => false,
        }
    }

    /// See if we have enough shards of every blob to do a checkout
    pub fn enough_shards_for_checkout(&mut self, shards: &mut Shards) -> bool {
        let file_tree = match self.state {
            DownloadState::AllShards((_, ref file_tree)) => 
                file_tree,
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
            DownloadState::AllShards(_) => true,
            _ => false,
        }
    }

    /// Checks if the complete file tree has been downloaded
    ///
    /// If so, then downloading proceeds onto next step
    pub fn check_file_tree_complete(&mut self, shards: &mut Shards) {
        if let DownloadState::FileTree((ref mut blob_downloader, ref file_tree_hash)) = self.state {
            if shards.all_chunks_received(&file_tree_hash) {
                // TODO: should there be a verify here?
                log::debug!("Downloaded whole file tree");
                let file_tree_str = shards.read_to_string(&file_tree_hash);
                let file_tree = FileTree::decode(&file_tree_str);
                let blob_downloader = BlobDownloader::new(&file_tree, blob_downloader.get_uploading_peer());
                self.state = DownloadState::AllShards((blob_downloader, file_tree));
            }
        }
    }

    pub fn begin_download_file_tree(&mut self, file_tree_hash: Hash, uploading_peer: PeerId) {
        //let file_tree_state = FileTreeRequestState::new(file_tree_hash, uploading_peer, 0);
        let blob_downloader = BlobDownloader::new_one_shard(&file_tree_hash, Some(uploading_peer));
        self.state = DownloadState::FileTree((blob_downloader, file_tree_hash));
    }

    pub fn begin_download_shards(&mut self, file_tree: FileTree, peer_id: Option<PeerId>) {
        self.state = DownloadState::AllShards((BlobDownloader::new(&file_tree, peer_id), file_tree));
    }

    /// If a shard has all chunks but final hash does not match then delete whole shard
    pub fn reset_shards_failing_verification(&mut self, shards: &mut Shards) {
        let file_tree = match self.state {
            DownloadState::AllShards((_, ref file_tree)) =>
                file_tree,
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
        non_congested_shards: &Vec<bool>,
        account_config: &AccountConfig,
    ) -> Option<(PeerId, ShardHash, u64)> {
        match &mut self.state {
            DownloadState::FileTree((blob_downloader, _)) => {
                // Overwrite my_shards with all true.  That way we can request the file tree from
                // every peer.
                let mut my_shards = Vec::new();
                for _ in 0..NUM_SHARDS{
                    my_shards.push(true);
                }
                let (_, possible_request) = blob_downloader.next_download_chunk_all(
                    shards,
                    &my_shards,
                    congested_peers,
                    non_congested_shards,
                    account_config);
                possible_request
            }
            DownloadState::AllShards((blob_downloader, _)) => {
                let (done, possible_request) = blob_downloader.next_download_chunk_all(
                    shards,
                    my_shards,
                    congested_peers,
                    non_congested_shards,
                    account_config);
                if done {
                    self.state = DownloadState::Done;
                }
                possible_request
            }
            _ => None,
        }
    }

//    /// Download all chunks of file tree
//    fn next_download_file_tree(&mut self, shards: &mut Shards) -> Option<(PeerId, ShardHash, u64)> {
//        let file_tree_state = match &mut self.state {
//            DownloadState::FileTree(x) => x,
//            _ => {
//                log::error!("Called next_download_file_tree from wrong download_state");
//                return None;
//            }
//        };
//
//        let total_chunks = shards.get_num_chunks(&file_tree_state.hash);
//        let chunk_idx_out = file_tree_state.chunk_idx;
//        if chunk_idx_out >= total_chunks {
//            return None; // wait for last file tree chunk
//        }
//        file_tree_state.chunk_idx += 1;
//        return Some((file_tree_state.peer_num.clone(), file_tree_state.hash.clone(), chunk_idx_out));
//
//    }

}

/// Iterates though all pieces of data needed to checkout a specific hash
///
/// Downloads file tree, then all chunks of all shards
pub enum DownloadState {
    None,
    //FileTree(FileTreeRequestState),
    FileTree((BlobDownloader, ShardHash)),
    // Vec of chunk iters for each shard, possible peer to download from
    AllShards((BlobDownloader, FileTree)), // TODO make array instead of vec?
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
