use serde::{Deserialize, Serialize};
use std::path::Path;
use std::fs::{read_to_string, write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct PeerId{
    peer_num: u8,
    addr: SocketAddr,
}

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct PeerIds{
    ids: Vec<PeerId>,
}

impl PeerIds{
    pub fn new() -> PeerIds {
        PeerIds{ids: vec![]}
    }

    /// Construct a default set of peers for testing purposes
    pub fn default(num_peers:u8) -> PeerIds {
        let mut pids = PeerIds{ids: vec![]};
        match num_peers{
            2 =>{
                let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9040);
                pids.ids.push(PeerId{peer_num: 0, addr: addr});
                let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9041);
                pids.ids.push(PeerId{peer_num: 1, addr: addr});
            }
            1 =>{
                let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9040);
                pids.ids.push(PeerId{peer_num: 0, addr: addr});
            }
            _ => panic!("Unknown number of default peers"),
        }
        pids
    }

    pub fn read(path: &Path) -> PeerIds {
        let json_str = read_to_string(path)
            .expect("Could not open peer ID file: {}");
        let peer_ids: PeerIds = serde_json::from_str(&json_str)
            .expect("Could not parse peer ID json file");
        peer_ids
    }

    pub fn write(&self, path: &Path){
        let json_str = serde_json::to_string_pretty(&self)
            .expect("Could not encode peer IDs to json format");
        write(&path, json_str).expect("Could not write peer IDs to json file");
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::net::*;
    use std::fs::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn init() -> Result<(), Box<dyn Error>> {
        let pids_in = PeerIds::default(2);
        let p = Path::new("./temp_PeerIds/test.json");
        create_dir_all(p.parent().ok_or("")?)?;
        pids_in.write(p);
        let pids_out = PeerIds::read(p);
        assert_eq!(pids_in, pids_out);
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }
}
