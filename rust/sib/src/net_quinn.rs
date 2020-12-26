use quiche::Config;
use quiche::ConnectionId;
use quiche::{connect, accept};
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};

struct Quiche{
    socket: Option<UdpSocket>,
}

impl Quiche {
    pub fn new() -> Quiche {
        Quiche {socket: None}
    }

    pub fn bind(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        let s = UdpSocket::bind(addr)?;
        s.set_nonblocking(true)?;
        s.set_broadcast(true)?;
        self.socket = Some(s);
        Ok(())
    }

    pub fn send(&self, data: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        match self.socket {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    pub fn recv(&self) -> Option<(Vec<u8>, SocketAddr)> {
        let mut buf = [0_u8; 1024];
        match &self.socket {
            Some(ref s) => match s.recv_from(&mut buf) {  // todo: this system call takes 50% of cycle time.  Make async?
                Ok((len_bytes_received, addr)) => {
                    let mut buf_vec = buf.to_vec();
                    buf_vec.resize(len_bytes_received, 0);
                    Some((buf_vec, addr))
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => None,
                Err(ref e) => panic!("Error receiveing from socket: {:?}", e),
            },
            e => panic!("Tried to receive data over unconnected socket: {:?}", e),
        }
    }

    pub fn connect(&self) {
        let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);

        let scid = vec![1,2,3];
        //let scid = quiche::ConnectionId::from_vec(scid);
        //let id = quiche::ConnectionId{};
    }

    pub fn accept(&self) {
        let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);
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
    fn init() -> Result<(), Box<dyn Error>> {
        let mut quiche1 = Quiche::new();
        let addr1: SocketAddr = "127.0.0.1:7991".parse().unwrap();
        quiche1.bind(addr1).unwrap();
        let mut quiche2 = Quiche::new();
        let addr2: SocketAddr = "127.0.0.1:7992".parse().unwrap();
        quiche2.bind(addr2).unwrap();
        let data = vec![1,2,3]; 
        quiche1.send(&data, addr2).unwrap();
        quiche1.connect();
        quiche2.accept();
        Ok(())
    }
}

