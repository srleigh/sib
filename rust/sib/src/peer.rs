use crate::local_fs::LocalFS;
use crate::peer_net::Net;

pub struct Peer {
    local_fs: LocalFS,
    net: Net,
}

impl Peer {
    pub fn new() -> Peer {
        Peer {
            local_fs: LocalFS::new(),
            net: Net::new(),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let _p = Peer::new();
        Ok(())
    }
}
