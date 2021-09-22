use crate::file_tree::{FileTreeChunkIter, FileTreeShardIter};
use crate::util::{PeerId, ShardHash};

/// Keep track of state of download
///
/// Eg. Get filetree, which shards/chunks to request next.
pub struct DownloadManager {
    pub state: DownloadState,
}

impl DownloadManager {
    pub fn new() -> DownloadManager {
        DownloadManager{state: DownloadState::None}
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

