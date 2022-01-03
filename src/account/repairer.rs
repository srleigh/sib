use super::file_tree::FileTree;
use crate::util::ShardHash;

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
    shards_to_repair: Vec<ShardHash>,
}

impl Repairer {
    pub fn new() -> Repairer {
        Repairer {
            state: RepairerState::Init,
            shards_to_repair: Vec::new(),
        }
    }

    pub fn init(&mut self) {
        *self = Repairer::new();
    }

    pub fn repair(&mut self, hash: &ShardHash, file_tree: &FileTree) {
        if let Some(shards) = file_tree.get_sibiling_shards(hash) {
            // TODO: Create chunk iterator for each shard
            // TODO: Implement get_next_download() to return next chunk to request
            // TODO: Identify when we have enough shards to reconstruct all missing shards and do
            // the reconstruction.
            // TODO: Send head back to all peers
            self.shards_to_repair.extend(shards);
        }
    }
}
