use crate::util::ShardHash;


enum RepairerState{
    Init,        // Begin repair process
    Processing,  //
    Verifying,   //
    Fixed,       // Repair finished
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
pub struct Repairer{
    state: RepairerState,
    shard_to_repair: ShardHash,
}

impl Repairer {
    pub fn new() -> Repairer {
        Repairer {
            state: RepairerState::Init,
            shard_to_repair: String::new(),
        }
    }

    pub fn init(&mut self) {
        *self = Repairer::new();
    }
}


