use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum Payload {
    None,
    Ping,
    Pong,
    Exit,
    Upload,
    Download,
    RequestChunk,
    Verify,
    Clean,
    SaveChunk(Vec<u8>),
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
