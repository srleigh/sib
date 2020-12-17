use std::net::{UdpSocket, SocketAddr, IpAddr, Ipv4Addr};
use std::io::{Error, ErrorKind};

pub struct Net{
    socket: Option<UdpSocket>,
}

impl Net {
    pub fn new() -> Net {
        Net{socket: None}
    }

    pub fn bind(&mut self) -> std::io::Result<()> {
        let s = UdpSocket::bind("127.0.0.1:9001")?;
        s.set_nonblocking(true)?;
        self.socket = Some(s);
        Ok(())
    }

    pub fn send(&self, data: &[u8]) -> std::io::Result<usize> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9009);
        match self.socket{
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(ErrorKind::NotConnected, "tried to send data over unconnected socket")),
        }
    }

    pub fn recv(&self) -> std::io::Result<Option<(Vec<u8>, SocketAddr)>> {
        let mut buf = vec![0_u8; 1024];
        match self.socket{
            Some(ref s) => {
                match s.recv_from(&mut buf){
                    Ok((len_bytes_received, addr)) => {
                        buf.resize(len_bytes_received, 0);
                        Ok(Some((buf, addr)))
                    }
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => Ok(None),
                    Err(e) => Err(e),
                }
            },
            _ => Err(Error::new(ErrorKind::NotConnected, "tried to send data over unconnected socket")),
        }
    }
}


#[cfg(test)]
mod test{
    use super::*;
    use std::result::Result;
    use std::error::Error;
    use std::{thread, time};

    #[test]
    fn send_receive() -> Result<(), Box<dyn Error>> {
        let mut n = Net::new();
        n.bind()?;
        let data_in = vec![1,2,3];
        let bytes_sent = n.send(&data_in)?;
        assert_eq!(bytes_sent, 3);
        thread::sleep(time::Duration::from_millis(100));
        let (data_out, _addr) = n.recv().unwrap().unwrap();
        assert_eq!(data_in, data_out);
        Ok(())
    }
}

