use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};

pub struct Net {
    socket: Option<UdpSocket>,
}

impl Net {
    pub fn new(addr: SocketAddr) -> Net {
        let mut net = Net { socket: None };
        net.bind(addr).expect("Could not establish network connection");
        net
    }

    pub fn bind(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        let s = UdpSocket::bind(addr)?;
        s.set_nonblocking(true)?;
        s.set_broadcast(true)?;
        self.socket = Some(s);
        Ok(())
    }

    pub fn broadcast(&self, data: &[u8], port: u16) -> std::io::Result<usize> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(255, 255, 255, 255)), port);
        match self.socket {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    /// Returns number of bytes sent
    pub fn send(&self, data: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        match self.socket {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    /// Non-blocking recieve
    ///
    /// Returns None if no packet was received
    pub fn recv(&self) -> Option<(Vec<u8>, SocketAddr)> {
        let mut buf = [0_u8; 1024];
        match &self.socket {
            Some(ref s) => match s.recv_from(&mut buf) {
                // todo: this system call takes 50% of cycle time.  Make async?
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
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;
    use std::{thread, time};

    #[test]
    fn send_receive() -> Result<(), Box<dyn Error>> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9001);
        let n = Net::new(addr);
        let data_in = vec![1, 2, 3];
        let bytes_sent = n.send(&data_in, addr)?;
        assert_eq!(bytes_sent, 3);
        let (data_out, _addr) = n.recv().unwrap();
        assert_eq!(data_in, data_out);
        Ok(())
    }
}
