use crate::payloads::PeerId;
use crate::util::string_to_vec_bool;
use serde::{Deserialize, Serialize};
use std::fs::{read_to_string, write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::Path;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct PeerIds {
    pub ids: Vec<PeerId>,
}

fn home_addr(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port)
}

impl PeerIds {
    pub fn new(path: &Path) -> PeerIds {
        PeerIds::read(path)
    }

    /// Construct a default set of peers for testing purposes
    ///
    /// Use a port offset so tests don't interfere with eachother
    pub fn new_default_test(num_peers: u8, port_offset: u16) -> PeerIds {
        let mut pids = PeerIds { ids: vec![] };
        match num_peers {
            1 => {
                pids.ids.push(PeerId {
                    peer_num: 0,
                    addr: home_addr(port_offset),
                    shards: string_to_vec_bool("11111111"),
                });
            }
            2 => {
                pids.ids.push(PeerId {
                    peer_num: 0,
                    addr: home_addr(port_offset),
                    shards: string_to_vec_bool("00001111"),
                });
                pids.ids.push(PeerId {
                    peer_num: 1,
                    addr: home_addr(port_offset + 1),
                    shards: string_to_vec_bool("11110000"),
                });
            }
            3 => {
                pids.ids.push(PeerId {
                    peer_num: 0,
                    addr: home_addr(port_offset),
                    shards: string_to_vec_bool("11000000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 1,
                    addr: home_addr(port_offset + 1),
                    shards: string_to_vec_bool("00110000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 2,
                    addr: home_addr(port_offset + 2),
                    shards: string_to_vec_bool("00001111"),
                });
            }
            8 => {
                pids.ids.push(PeerId {
                    peer_num: 0,
                    addr: home_addr(port_offset),
                    shards: string_to_vec_bool("10000000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 1,
                    addr: home_addr(port_offset + 1),
                    shards: string_to_vec_bool("01000000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 2,
                    addr: home_addr(port_offset + 2),
                    shards: string_to_vec_bool("00100000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 3,
                    addr: home_addr(port_offset + 3),
                    shards: string_to_vec_bool("00010000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 4,
                    addr: home_addr(port_offset + 4),
                    shards: string_to_vec_bool("00001000"),
                });
                pids.ids.push(PeerId {
                    peer_num: 5,
                    addr: home_addr(port_offset + 5),
                    shards: string_to_vec_bool("00000100"),
                });
                pids.ids.push(PeerId {
                    peer_num: 6,
                    addr: home_addr(port_offset + 6),
                    shards: string_to_vec_bool("00000110"), // Some peers store same shards
                });
                pids.ids.push(PeerId {
                    peer_num: 7,
                    addr: home_addr(port_offset + 7),
                    shards: string_to_vec_bool("00000011"),
                });
            }
            _ => panic!("Unknown number of default peers"),
        }
        pids
    }

    pub fn read(path: &Path) -> PeerIds {
        let json_str = read_to_string(path).expect(&format!("Could not open peer ID file: {:?}", path));
        let peer_ids: PeerIds = serde_json::from_str(&json_str).expect("Could not parse peer ID json file");
        peer_ids
    }

    pub fn write(&self, path: &Path) {
        let json_str = serde_json::to_string_pretty(&self).expect("Could not encode peer IDs to json format");
        write(&path, json_str).expect("Could not write peer IDs to json file");
    }

    pub fn set(&mut self, peer_id: &PeerId) {
        if let Some(pos) = self.ids.iter().position(|x| x.peer_num == peer_id.peer_num) {
            self.ids.remove(pos);
        }
        self.ids.push(peer_id.clone());
    }

    pub fn get_address(&self, peer_num: i16) -> SocketAddr {
        self.get_peer_id(peer_num).addr
    }

    pub fn get_peer_id(&self, peer_num: i16) -> PeerId {
        let peer = self
            .ids
            .iter()
            .find(|x| x.peer_num == peer_num)
            .expect("Tried to get peer address by peer num, but peer num not found");
        peer.clone()
    }

    pub fn get_address_by_shard(&self, shard: i16) -> SocketAddr {
        let peer = self
            .ids
            .iter()
            .find(|x| x.shards[shard as usize])
            .expect("Tried to get peer address by shard, but peer num not found");
        peer.addr
    }

    pub fn get_peer_num_by_addr(&self, addr: &SocketAddr) -> i16 {
        let peer = self
            .ids
            .iter()
            .find(|x| x.addr == *addr)
            .expect("Tried to get peer num by address, but peer with address not found");
        peer.peer_num
    }

    pub fn get_shards(&self, peer_num: i16) -> &Vec<bool> {
        let peer = self
            .ids
            .iter()
            .find(|x| x.peer_num == peer_num)
            .expect("Tried to get peer shards by peer num, but peer num not found");
        &peer.shards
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
        let pids_in = PeerIds::new_default_test(2, 9000);
        let p = Path::new("./temp_PeerIds/test.json");
        create_dir_all(p.parent().ok_or("")?)?;
        pids_in.write(p);
        let pids_out = PeerIds::read(p);
        assert_eq!(pids_in, pids_out);
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }

    #[test]
    fn write_default_configs() -> Result<(), Box<dyn Error>> {
        // this is not actually a test, but just writes some default
        // config files so it is easier to setup a new sib system
        let peer_ids = PeerIds::new_default_test(2, 20000);
        let p = Path::new("./peerIds.json.2");
        peer_ids.write(&p);
        let peer_ids = PeerIds::new_default_test(3, 20000);
        let p = Path::new("./peerIds.json.3");
        peer_ids.write(&p);
        let peer_ids = PeerIds::new_default_test(8, 20000);
        let p = Path::new("./peerIds.json.8");
        peer_ids.write(&p);
        Ok(())
    }
}
