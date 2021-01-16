use crate::util::string_to_vec_bool;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::fs::{read_to_string, write};


#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Accounts{
    pub peer_storage: HashMap<i16, PeerStorage>,  // key: account num
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerStorage {
    pub peer_num: i16,
    pub shards: Vec<bool>,
}


impl Accounts{
    pub fn new() -> Accounts {
        Accounts{ peer_storage: HashMap::new()}
    }

    pub fn add_peer(&mut self, account_num: i16, peer_num: i16, shards: &str) {
        let ps = PeerStorage{peer_num, shards: string_to_vec_bool(shards)};
        self.peer_storage.insert(account_num, ps);
    }

    pub fn read(path: &Path) -> Accounts {
        let json_str = read_to_string(path).expect(&format!("Could not open peer ID file: {:?}", path));
        serde_json::from_str(&json_str).expect("Could not parse peer ID json file")
    }

    pub fn write(&self, path: &Path) {
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode peer IDs to json format");
        write(&path, json_str).expect("Could not write peer IDs to json file");
    }
}



#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::net::*;
    use std::result::Result;

    #[test]
    fn read_write() -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}

