use log::{debug, error, info, trace, warn};
use crate::util::PeerKey;

/// Xor distance between two strings
fn dist(key1: &PeerKey, key2: &PeerKey) -> u32 {
    if key1.len() != key2.len() {
        return u32::MAX;
    }
    let mut xor = 0_u32;
    for i in 0..key1.len(){
        let mut x = key1.as_bytes()[i] ^ key2.as_bytes()[i];
        for _j in 0..8 {
            xor += (x & 1_u8) as u32;
            x = x >> 1;
        }
    }
    xor
}


pub struct Dht {
    my_key: PeerKey,
    neighbours: Vec<PeerKey>,


}

impl Dht {
    pub fn new(key: PeerKey) -> Dht {
        Dht{
            my_key: key,
            neighbours: Vec::new(),
        }
    }

    fn sort(&mut self, key: &PeerKey) {
        todo!()
    }
}


#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::create_dir_all;

    #[test]
    fn dht_init() -> Result<(), Box<dyn Error>> {
        init_logger();
        let key = String::from("123");
        let _dht = Dht::new(key);

        Ok(())
    }

    #[test]
    fn dist_test() -> Result<(), Box<dyn Error>> {
        init_logger();
        let key1 = String::from("123");
        let key2 = String::from("123");
        assert_eq!(dist(&key1, &key2), 0_u32);

        let key3 = String::from_utf8([1_u8,2_u8,3_u8].to_vec()).unwrap();
        let key4 = String::from_utf8([1_u8,2_u8,2_u8].to_vec()).unwrap();
        assert_eq!(dist(&key3, &key4), 1_u32);

        let key5 = String::from("121233123");
        let key6 = String::from("421233123");
        let key7 = String::from("456456456");
        assert!(dist(&key6, &key7) > dist(&key5, &key6));
        assert_eq!(dist(&key6, &key7), dist(&key7, &key6));

        Ok(())
    }
}
