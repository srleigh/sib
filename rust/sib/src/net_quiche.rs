use log::{debug, trace};
use quiche::Config;
use quiche::ConnectionId;
use quiche::{accept, connect};
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::pin::Pin;
use std::convert::TryInto;
use std::collections::VecDeque;

const MAX_DATAGRAM_SIZE: usize = 1350;

struct Quiche {
    socket: Option<UdpSocket>,
    quic_conn: Option<Pin<Box<quiche::Connection>>>,
    name: String,
    in_byte_stream: VecDeque<u8>,
}

impl Quiche {
    pub fn new(name: String) -> Quiche {
        Quiche {
            socket: None,
            quic_conn: None,
            name,
            in_byte_stream: VecDeque::new(),
        }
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
        let mut buf = [0_u8; 1024 * 2];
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

    pub fn recv_quic(&mut self) -> Option<(Vec<u8>, SocketAddr)> {
        if let Some(mut buf) = self.recv() {
            if let Some(ref mut conn) = self.quic_conn {
                let _read = match conn.recv(&mut buf.0[..]) {
                    Ok(v) => {
                        let mut out: Vec<u8> = buf.0.to_vec();
                        out.resize(v, 0);
                        return Some((out, buf.1));
                    }
                    Err(quiche::Error::Done) => {
                        // Done reading.
                        return None;
                    }
                    Err(_e) => {
                        // An error occurred, handle it.
                        return None;
                    }
                };
            }
        }
        None
    }

    pub fn send_quic(&mut self, data: &mut [u8], addr: SocketAddr) -> std::io::Result<usize> {
        if let Some(ref mut conn) = self.quic_conn {
            match conn.send(data) {
                Ok(bytes_sent) => {
                    let mut buf: Vec<u8> = data.to_vec();
                    buf.resize(bytes_sent, 0);
                    self.send(&buf, addr)
                }
                Err(quiche::Error::Done) => {
                    // Done writing.
                    return Err(Error::new(
                        ErrorKind::NotConnected,
                        "Tried to send data over closed Quic connection",
                    ));
                }
                Err(_e) => {
                    // An error occurred, handle it.
                    return Err(Error::new(
                        ErrorKind::NotConnected,
                        "Error sending data over Quic connection: ",
                    ));
                }
            }
        } else {
            Err(Error::new(ErrorKind::NotConnected, "Tried"))
        }
    }

    pub fn cycle_recv(&mut self, addr: SocketAddr) {
        let mut data = [0_u8; 1024 * 1024];
        // send all data from quic out socket
        loop {
            let mut bytes_sent = 0;
            if let Some(ref mut conn) = self.quic_conn {
                bytes_sent = match conn.send(&mut data) {
                    Ok(b) => b,
                    Err(quiche::Error::Done) => {
                        trace!("{}: send done", self.name);
                        break;
                    }
                    Err(_e) => {
                        trace!("{}: send error", self.name);
                        break;
                    }
                };
            }
            let mut buf: Vec<u8> = data.to_vec();
            buf.resize(bytes_sent, 0);
            self.send(&buf, addr).unwrap();
            trace!("sent to {}", addr);
        }
    }

    pub fn cycle_send(&mut self, addr: SocketAddr) {
        // read all data from socket and forward to quic
        while let Some(buf) = self.recv() {
            let mut recv_buf: Vec<u8> = buf.0.to_vec();
            recv_buf.resize(1024 * 1024, 0);
            let len = buf.0.len();
            trace!("{:?}", len);
            if let Some(ref mut conn) = self.quic_conn {
                let _read = match conn.recv(&mut recv_buf[0..len]) {
                    Ok(_v) => {
                        trace!("{}: recv from {}", self.name, addr);
                    }
                    Err(quiche::Error::Done) => {
                        trace!("{}: recv done", self.name);
                        return;
                    }
                    Err(e) => {
                        trace!("{}: recv error {}, {:?}", self.name, addr, e);
                        return;
                    }
                };
            }
        }
    }

    pub fn recv_quic_packet(&mut self) ->Option<Vec<u8>> {
        if let Some(ref mut conn) = &mut self.quic_conn {
            let mut data = [0_u8; 1024 * 1024];
            for s in conn.readable() {
                while let Ok((read, _fin)) = conn.stream_recv(s, &mut data) {
                    debug!("received stream data");
                    let mut d: VecDeque<u8> = VecDeque::from(data[0..read].to_vec());
                    self.in_byte_stream.append(&mut d);
                }
            }
        }
        if self.in_byte_stream.len() < 8{
            return None;
        }
        let len_array: Vec<u8> = self.in_byte_stream.iter().take(8).map(|x| *x).collect();
        let len = u64::from_be_bytes(len_array[..].try_into().unwrap()) as usize;
        if self.in_byte_stream.len() < 8 + len {
            return None;
        }
        debug!("full packet received");
        self.in_byte_stream.drain(0..8);
        let data: Vec<u8> = self.in_byte_stream.drain(0..len).collect();
        debug!("{:?}", data);
        return Some(data);
    }

    pub fn cycle(&mut self, addr: SocketAddr) {
        trace!("cycle {}", self.name);
        self.cycle_recv(addr);
        self.cycle_send(addr);
    }

    pub fn connect(&mut self) {
        let mut config = Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);
        config
            .set_application_protos(b"\x05hq-29\x05hq-28\x05hq-27\x08http/0.9")
            .unwrap();
        config.set_max_idle_timeout(5000);
        config.set_max_recv_udp_payload_size(MAX_DATAGRAM_SIZE);
        config.set_max_send_udp_payload_size(MAX_DATAGRAM_SIZE);
        config.set_initial_max_data(10_000_000);
        config.set_initial_max_stream_data_bidi_local(1_000_000);
        config.set_initial_max_stream_data_bidi_remote(1_000_000);
        config.set_initial_max_streams_bidi(100);
        config.set_initial_max_streams_uni(100);
        config.set_disable_active_migration(true);

        let scid = vec![1, 2, 3];
        let scid = ConnectionId::from_vec(scid);
        let server_name = String::from("testServer");
        self.quic_conn = Some(connect(Some(&server_name), &scid, &mut config).unwrap());
    }

    pub fn accept(&mut self) {
        let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);
        config.load_cert_chain_from_pem_file("./src/cert.crt").unwrap();
        config.load_priv_key_from_pem_file("./src/cert.key").unwrap();
        config
            .set_application_protos(b"\x05hq-29\x05hq-28\x05hq-27\x08http/0.9")
            .unwrap();
        config.set_max_idle_timeout(5000);
        config.set_max_recv_udp_payload_size(MAX_DATAGRAM_SIZE);
        config.set_max_send_udp_payload_size(MAX_DATAGRAM_SIZE);
        config.set_initial_max_data(10_000_000);
        config.set_initial_max_stream_data_bidi_local(1_000_000);
        config.set_initial_max_stream_data_bidi_remote(1_000_000);
        config.set_initial_max_stream_data_uni(1_000_000);
        config.set_initial_max_streams_bidi(100);
        config.set_initial_max_streams_uni(100);
        config.set_disable_active_migration(true);
        config.enable_early_data();

        let scid = vec![1, 2, 3];
        let scid = ConnectionId::from_vec(scid);
        self.quic_conn = Some(accept(&scid, None, &mut config).unwrap());
    }

    pub fn is_quic_connect(&self) -> bool {
        if let Some(ref conn) = self.quic_conn {
            return conn.is_established();
        }
        false
    }

    pub fn send_quic_packet(&mut self, data: &[u8]) {
        if let Some(ref mut conn) = &mut self.quic_conn {
            let data_len = data.len().to_be_bytes();
            let stream_id = 4_u64;
            conn.stream_send(stream_id, &data_len, false).unwrap();
            conn.stream_send(stream_id, &data, false).unwrap();
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::setup_logger;
    use std::error::Error;
    use std::fs::*;
    use std::net::*;
    use std::result::Result;

    #[test]
    fn handshake() -> Result<(), Box<dyn Error>> {
        setup_logger(log::LevelFilter::Trace);
        let mut quiche1 = Quiche::new(String::from("client"));
        let addr1: SocketAddr = "127.0.0.1:7991".parse().unwrap();
        quiche1.bind(addr1).unwrap();
        let mut quiche2 = Quiche::new(String::from("server"));
        let addr2: SocketAddr = "127.0.0.1:7992".parse().unwrap();
        quiche2.bind(addr2).unwrap();
        quiche1.connect();
        quiche2.accept();
        for _i in 0..7 {
            quiche1.cycle(addr2);
            quiche2.cycle(addr1);
        }
        assert!(quiche1.is_quic_connect());
        assert!(quiche2.is_quic_connect());
        debug!("handshake complete");

        let data = vec![1, 2, 3];
        quiche1.send_quic_packet(&data);
        for _i in 0..5 {
            quiche1.cycle(addr2);
            quiche2.cycle(addr1);
        }
        quiche2.recv_quic_packet();
        quiche2.recv_quic_packet();

        Ok(())
    }
}
