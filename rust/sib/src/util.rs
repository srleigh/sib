use sha2::{Sha256, Digest};
use std::convert::TryInto;

pub fn sha256_hash(data: &[u8]) -> String{
    let mut hasher = Sha256::new();
    hasher.update(data);
    let result_arr: [u8;32] = hasher.finalize().try_into().expect("Could not compute file hash");
    hex::encode(result_arr)
}
