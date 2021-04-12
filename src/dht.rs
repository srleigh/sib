use log::{debug, error, info, trace, warn};
use crate::util::PeerKey;

pub struct Dht {
    my_key: PeerKey
}

impl Dht {
    pub fn new(key: PeerKey) -> Dht {
        Dht{my_key: key}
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
        let dht = Dht::new(key);

        Ok(())
    }
}
