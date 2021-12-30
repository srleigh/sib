use crate::util::{ShardHash, PeerId};
use super::file_tree::FileTreeChunkIter;
use crate::tune::NUM_SHARDS;

pub struct BlobDownloader1{
    pub chunk_iters: Vec<FileTreeChunkIter>,
    pub possible_uploader: Option<PeerId>,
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
