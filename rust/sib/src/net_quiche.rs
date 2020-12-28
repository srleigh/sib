use log::{debug, error, trace};
use quiche::Config;
use quiche::ConnectionId;
use quiche::{accept, connect};
use std::collections::{HashMap, VecDeque};
use std::convert::TryInto;
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::pin::Pin;

const MAX_DATAGRAM_SIZE: usize = 1350;
const STREAM_ID: u64 = 2;

struct Quiche {
    socket: Option<UdpSocket>,
    quic_conn: Option<Pin<Box<quiche::Connection>>>,
    name: String,
    quic_recieved_bytes: VecDeque<u8>,
    // Currently one bad peer can block communication for all.  Might need this buffer for every connection.
    quic_to_send_bytes: VecDeque<u8>,  
    quic_connections: HashMap<SocketAddr, Pin<Box<quiche::Connection>>>,
}

impl Quiche {
    pub fn new(name: String) -> Quiche {
        Quiche {
            socket: None,
            quic_conn: None,
            name,
            quic_recieved_bytes: VecDeque::new(),
            quic_to_send_bytes: VecDeque::new(),
            quic_connections: HashMap::new(),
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

    /// Send all data from quic out socket
    fn cycle_recv(&mut self) {
        let mut data = [0_u8; 1024 * 4];
        let addrs:Vec<SocketAddr> = self.quic_connections.keys().map(|x| x.clone()).collect();
        for addr in addrs {
            loop {
                let bytes_sent;
                if let Some(ref mut conn) = self.quic_connections.get_mut(&addr) {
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
                else {
                    break;
                }
                let mut buf: Vec<u8> = data.to_vec();
                buf.resize(bytes_sent, 0);
                self.send(&buf, addr).unwrap();
                trace!("sent to {}", addr);
            }
        }
    }

    /// Read all data from socket and forward to quic
    fn cycle_send(&mut self) {
        while let Some((mut data, addr)) = self.recv() {
            let len = data.len();
            data.resize(1024 * 4, 0);
            if let Some(ref mut conn) = self.quic_connections.get_mut(&addr) {
                let _read = match conn.recv(&mut data[0..len]) {
                    Ok(_v) => {
                        trace!("{}: recv from {}", self.name, addr);
                    }
                    Err(quiche::Error::Done) => {
                        trace!("{}: recv done", self.name);
                    }
                    Err(e) => {
                        trace!("{}: recv error {}, {:?}", self.name, addr, e);
                    }
                };
            } else {
                error!("can't find connection");
            }
        }
    }

    /// Read from quic stream and try to reconstruct packet
    ///
    /// Can/should be called repeatedly until None is returned
    pub fn recv_quic_packet(&mut self, addr: SocketAddr) -> Option<Vec<u8>> {
        if let Some(ref mut conn) = &mut self.quic_connections.get_mut(&addr) {
            let mut data = [0_u8; 1024 * 1024];
            for s in conn.readable() {
                while let Ok((read, _fin)) = conn.stream_recv(s, &mut data) {
                    debug!("received stream data");
                    let mut d: VecDeque<u8> = VecDeque::from(data[0..read].to_vec());
                    self.quic_recieved_bytes.append(&mut d);
                }
            }
        }
        if self.quic_recieved_bytes.len() < 2 {
            return None;
        }
        let len = u16::from_be_bytes([self.quic_recieved_bytes[0], self.quic_recieved_bytes[1]]) as usize;
        if self.quic_recieved_bytes.len() < 2 + len {
            return None;
        }
        debug!("full packet received");
        self.quic_recieved_bytes.drain(0..2);
        let data: Vec<u8> = self.quic_recieved_bytes.drain(0..len).collect();
        debug!("{:?}", data);
        return Some(data);
    }

    pub fn cycle(&mut self) {
        trace!("cycle {}", self.name);
        self.cycle_recv();
        self.cycle_send();
    }

    fn default_config() -> quiche::Config {
        let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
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
        config.set_initial_max_stream_data_uni(1_000_000);
        config.set_initial_max_streams_bidi(100);
        config.set_initial_max_streams_uni(100);
        config.set_disable_active_migration(true);
        config.enable_early_data();
        config
    }

    /// Connect/accept Quic
    ///
    /// Quic is server/client with slightly asymetric connections, and we want p2p with
    /// symmetric connections.  For consistency this will map the larger peer number to the server.
    pub fn quic_bind(&mut self, addr: SocketAddr, peer_num: i16, my_peer_num: i16){
        if my_peer_num < peer_num{
            self.connect(addr);
        } else {
            self.accept(addr);
        }
    }

    /// Quic connect
    fn connect(&mut self, addr: SocketAddr) {
        let mut config = Quiche::default_config();
        let scid = ConnectionId::from_vec(vec![1, 2, 3]);
        let server_name = String::from("testServer");
        self.quic_connections
            .insert(addr, connect(Some(&server_name), &scid, &mut config).unwrap());
    }

    /// Quic accept
    fn accept(&mut self, addr: SocketAddr) {
        let mut config = Quiche::default_config();
        config.load_cert_chain_from_pem_file("./src/cert.crt").unwrap();
        config.load_priv_key_from_pem_file("./src/cert.key").unwrap();
        let scid = ConnectionId::from_vec(vec![1, 2, 3]);
        self.quic_connections
            .insert(addr, accept(&scid, None, &mut config).unwrap());
    }

    pub fn is_quic_connect(&self, addr: SocketAddr) -> bool {
        if let Some(ref conn) = self.quic_connections.get(&addr) {
            return conn.is_established();
        }
        false
    }

    /// Sends data through Quic connection
    ///
    /// Never fails (as long as the connection actually exists), but the data may wait in a queue
    /// until congestion is reduced.
    pub fn send_quic_packet(&mut self, data: &[u8], addr: SocketAddr) {
        let mut data_len: VecDeque<u8> = VecDeque::from((data.len() as u16).to_be_bytes().to_vec());
        self.quic_to_send_bytes.append(&mut data_len);
        let mut data_queue: VecDeque<u8> = VecDeque::from(data.to_vec());
        self.quic_to_send_bytes.append(&mut data_queue);

        if let Some(ref mut conn) = &mut self.quic_connections.get_mut(&addr) {
            let to_send = self.quic_to_send_bytes.make_contiguous();
            let bytes_sent = conn.stream_send(STREAM_ID, &to_send, false).unwrap();
            self.quic_to_send_bytes.drain(0..bytes_sent);
        }
        else{
            error!("tried to send quic packet on non-existant connection");
        }
    }

    pub fn can_send_quic_packet(&self) -> bool {
        return self.quic_to_send_bytes.len() == 0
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
        quiche1.quic_bind(addr2, 2, 1);
        quiche2.quic_bind(addr1, 1, 2);
        for _i in 0..10 {
            quiche1.cycle();
            quiche2.cycle();
        }
        assert!(quiche1.is_quic_connect(addr2));
        assert!(quiche2.is_quic_connect(addr1));


        let data_in1 = vec![1, 2, 3];
        let data_in2 = vec![4, 5];
        quiche1.send_quic_packet(&data_in1, addr2);
 //       quiche2.send_quic_packet(&data_in2, addr1);
        for _i in 0..5 {
            quiche1.cycle();
            quiche2.cycle();
        }
        let data_out1 = quiche2.recv_quic_packet(addr1).unwrap();
//        let data_out2 = quiche1.recv_quic_packet(addr2).unwrap();
        assert_eq!(data_in1, data_out1);
        //assert_eq!(data_in2, data_out2);

        Ok(())
    }
}
