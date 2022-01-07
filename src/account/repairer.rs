use super::file_tree::FileTree;
use super::blob_downloader::BlobDownloader;
use crate::util::{ShardHash, PeerId};
use super::account_config::AccountConfig;
use std::collections::HashSet;
use super::shard::Shards;

enum RepairerState {
    Init,       // Begin repair process
    Processing, //
    Verifying,  //
    Fixed,      // Repair finished
}

/// When peers are missing shards that they should have this class attempts to repair them
///
/// Main steps:
///  - Init
///      Start the repair process.  This will query all peers if they are missing any shards
///  - Processing
///      In the repair process.  Reconstructs a missing shard, sends notification to
///      peers to download, and then goes back to Init
///  - Fixed
///      Repair done
pub struct Repairer {
    state: RepairerState,
    blob_downloader: BlobDownloader,
    repaired_shards: Vec<Vec<ShardHash>>,
}

impl Repairer {
    pub fn new() -> Repairer {
        Repairer {
            state: RepairerState::Init,
            blob_downloader: BlobDownloader::new(),
            repaired_shards: Vec::new(),
        }
    }

    pub fn init(&mut self) {
        *self = Repairer::new();
    }

    pub fn repair(&mut self, shard_hashes: Vec<ShardHash>, file_tree: &FileTree) {
        for hash in shard_hashes{
            if let Some(shards) = file_tree.get_sibiling_shards(&hash) {
                // TODO: Identify when we have enough shards to reconstruct all missing shards and do
                // the reconstruction.
                // TODO: Send head back to all peers
                // TODO: make sure we don't download same blob twice
                self.blob_downloader.add_one_blob(shards);
            }
        }
    }

    pub fn cycle(&mut self, shards: &mut Shards){
        let shards_to_repair = match self.blob_downloader.take_one_reconstructable_blob(shards){
            Some(s) => s,
            None => return,
        };
        shards.re_encode(&shards_to_repair);
        self.repaired_shards.push(shards_to_repair);
    }

    pub fn get_repaired_shards(&mut self) -> Option<Vec<ShardHash>>{
        return self.repaired_shards.pop();
    }

    pub fn might_request_download(&self) -> bool {
        // TODO: impl
        return false;
    }

    pub fn next_chunk_request(
        &mut self,
        shards: &mut Shards,
        my_shards: &Vec<bool>,
        congested_peers: &HashSet<PeerId>,
        non_congested_shards: &Vec<bool>,
        account_config: &AccountConfig,
    ) -> (bool, Option<(PeerId, ShardHash, u64)>) {
        self.blob_downloader.next_chunk_request(shards, my_shards, congested_peers, non_congested_shards, account_config)
    }
}
