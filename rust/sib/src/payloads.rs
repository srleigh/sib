use crate::util::{ShardHash, CHUNK_SIZE};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum Payload {
    None,
    Ping,
    Pong,
    Exit,
    Upload,
    Download,
    Verify,
    Clean,
    SaveChunk(SaveChunk),
    RequestChunk(RequestChunk),
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct SaveChunk {
    pub hash: ShardHash,
    pub shard_size: u64,
    pub chunk_offset: u64,
    pub data: Vec<u8>, // serde can't do arrays??
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct RequestChunk {
    pub hash: ShardHash,
    pub chunk_offset: u64,
}

impl Payload {
    pub fn encode(&self) -> std::result::Result<Vec<u8>, Box<bincode::ErrorKind>> {
        bincode::serialize(&self)
    }

    pub fn decode(raw: &[u8]) -> Payload {
        bincode::deserialize(&raw).expect("Packet decoding error")
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;
    use std::{thread, time};

    #[test]
    fn encode_decode() -> Result<(), Box<dyn Error>> {
        let p_in = Payload::None {};
        let encoded: Vec<u8> = p_in.encode().unwrap();
        let p_out = Payload::decode(&encoded);
        assert_eq!(p_in, p_out);
        Ok(())
    }
}
