use quiche::Config;
use quiche::ConnectionId;
use quiche::{connect, accept};
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::pin::Pin;

struct Quiche{
    socket: Option<UdpSocket>,
    quic_conn: Option<Pin<Box<quiche::Connection>>>
}

impl Quiche {
    pub fn new() -> Quiche {
        Quiche {socket: None, quic_conn: None}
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

    pub fn connect(&mut self) {
        let mut config = Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);
        let scid = vec![1,2,3];
        let scid = ConnectionId::from_vec(scid);
        let server_name = String::from("testServer");
        self.quic_conn = Some(connect(Some(&server_name), &scid, &mut config).unwrap());
    }

    pub fn accept(&mut self) {
        let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);
        let scid = vec![1,2,3];
        let scid = ConnectionId::from_vec(scid);
        self.quic_conn = Some(accept(&scid, None, &mut config).unwrap());
    }


    pub fn cycle(&mut self) {
        let mut buf = [0_u8; 1024*1024];
        if let Some(sock) = &self.socket{
            let read = sock.recv(&mut buf).unwrap();
            if let Some(ref mut conn) = self.quic_conn{
                let _read = match conn.recv(&mut buf[..read]) {
                    Ok(v) => v,
                    Err(quiche::Error::Done) => {
                        // Done reading.
                        return;
                    },
                    Err(_e) => {
                        // An error occurred, handle it.
                        return;
                    },
                };

                let write = match conn.send(&mut buf) {
                    Ok(v) => v,
                    Err(quiche::Error::Done) => {
                        // Done writing.
                        return;
                    },
                    Err(_e) => {
                        // An error occurred, handle it.
                        return;
                    },
                };
                sock.send(&buf[..write]).unwrap();
            }
        }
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
        //quiche1.cycle();
        Ok(())
    }
}

