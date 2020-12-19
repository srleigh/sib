use sha2::{Digest, Sha256};
use std::convert::TryInto;

pub fn sha256_hash(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let result_arr: [u8; 32] = hasher
        .finalize()
        .try_into()
        .expect("Could not compute file hash");
    hex::encode(result_arr)
}

pub const CHUNK_SIZE: usize = 256;
pub const NUM_SHARDS: usize = 8;
pub type ShardHash = String;
