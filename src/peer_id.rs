use crate::crypto::Crypto;
use crate::payloads::PeerId;
use crate::util::string_to_vec_bool;
use serde::{Deserialize, Serialize};
use std::fs::{create_dir_all, read_to_string, write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::Path;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct PeerIds {
    pub ids: Vec<PeerId>,
}

impl PeerIds {
    /// Construct a default set of peers for testing purposes
    ///
    /// Use a port offset so tests don't interfere with eachother
    pub fn new_default_test(num_peers: u8, port_offset: u16, ip: &str) -> PeerIds {
        fn home_addr(ip: &str, port: u16) -> SocketAddr {
            (ip.to_string() + ":" + &port.to_string()).parse().unwrap()
            //SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port)
            //SocketAddr::new(ip, port)
        }
        let mut pids = PeerIds { ids: vec![] };
        for i in 0..num_peers {
            pids.add(Crypto::new(i.to_string()).pub_hex(), home_addr(ip, port_offset + i as u16));
        }
        pids
    }

    pub fn new() -> PeerIds {
        PeerIds{ ids: Vec::new()}
    }

    /// Create new peer IDs with a single peer at local host
    pub fn new_single_peer(pwd: String, port: u16) -> PeerIds {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
        let mut pids = PeerIds { ids: vec![] };
        pids.add(Crypto::new(pwd).pub_hex(), addr);
        pids
    }

    /// Add a new peer to the list
    pub fn add<S: AsRef<str>>(&mut self, peer_num: S, addr: SocketAddr) {
        self.ids.push(PeerId {
            peer_num: peer_num.as_ref().to_string(),
            addr,
        });
    }

    /// Load peer ids from json file
    pub fn load(path: &Path) -> PeerIds {
        let json_str = read_to_string(path).expect(&format!("Could not open peer ID file: {:?}", path));
        let peer_ids: PeerIds = serde_json::from_str(&json_str).expect("Could not parse peer ID json file");
        peer_ids
    }

    pub fn save(&self, path: &Path) {
        let _ = create_dir_all(path.parent().unwrap());
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode peer IDs to json format");
        write(&path, json_str).expect("Could not write peer IDs to json file");
    }

    pub fn set(&mut self, peer_id: &PeerId) {
        if let Some(pos) = self.ids.iter().position(|x| x.peer_num == peer_id.peer_num) {
            self.ids.remove(pos);
        }
        self.ids.push(peer_id.clone());
    }

    pub fn get_address(&self, peer_num: &str) -> Option<SocketAddr> {
        Some(self.get_peer_id(peer_num).addr)
    }

    // TODO propogate Option instead of the expect
    pub fn get_peer_id(&self, peer_num: &str) -> PeerId {
        let peer = self
            .ids
            .iter()
            .find(|x| x.peer_num == peer_num)
            .expect("Tried to get peer address by peer num, but peer num not found");
        peer.clone()
    }

    pub fn get_peer_num_by_addr(&self, addr: &SocketAddr) -> Option<String> {
        let maybe_peer = self.ids.iter().find(|x| x.addr == *addr);
        if let Some(peer) = maybe_peer {
            return Some(peer.peer_num.clone());
        }
        return None;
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
    fn save_load() -> Result<(), Box<dyn Error>> {
        let pids_in = PeerIds::new_default_test(2, 9000, "127.0.0.1");
        let p = Path::new("./temp_PeerIds/test.json");
        create_dir_all(p.parent().ok_or("")?)?;
        pids_in.save(p);
        let pids_out = PeerIds::load(p);
        assert_eq!(pids_in, pids_out);
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }

    #[test]
    fn save_default_configs() -> Result<(), Box<dyn Error>> {
        // This is not actually a test, but just writes some default
        // config files so it is easier to setup a new sib system.
        let peer_ids = PeerIds::new_default_test(2, 20000, "127.0.0.1");
        let p = Path::new("./peers.json.2");
        peer_ids.save(&p);
        let peer_ids = PeerIds::new_default_test(3, 20000, "127.0.0.1");
        let p = Path::new("./peers.json.3");
        peer_ids.save(&p);
        let peer_ids = PeerIds::new_default_test(8, 20000, "127.0.0.1");
        let p = Path::new("./peers.json.8");
        peer_ids.save(&p);
        Ok(())
    }
}
