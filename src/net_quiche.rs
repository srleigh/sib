use log::{debug, error, info, trace};
use mio::net::UdpSocket;
use quiche::{accept, connect, Config, ConnectionId};
use std::collections::{HashMap, VecDeque};
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const MAX_DATAGRAM_SIZE: usize = 1350;

struct ConnectionState {
    conn: std::pin::Pin<Box<quiche::Connection>>,
    is_server: bool,
    to_send: VecDeque<u8>,  // Tried using VecDeque here but it was leaking a lot for some reason
    received: VecDeque<u8>,
    next_timeout: Option<Instant>,
}

impl ConnectionState {
    pub fn new(
        conn: std::pin::Pin<Box<quiche::Connection>>,
        is_server: bool,
        next_timeout: Option<Instant>,
    ) -> ConnectionState {
        ConnectionState {
            conn,
            is_server,
            to_send: VecDeque::new(),
            received: VecDeque::new(),
            next_timeout,
        }
    }
}

pub struct Net {
    socket_quic: Option<UdpSocket>,
    socket_insecure: Option<UdpSocket>,
    quic_connections: HashMap<SocketAddr, ConnectionState>,
}

impl Net {
    pub fn new(addr: SocketAddr) -> Net {
        let mut q = Net {
            socket_quic: None,
            socket_insecure: None,
            quic_connections: HashMap::new(),
        };
        q.bind_quic(addr)
            .expect(&format!("Failed to bind quic socket {}", addr));
        let addr_insecure = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), addr.port() + 100);
        q.bind_insecure(addr_insecure).expect("Failed to bind insecure socket");
        q
    }

    fn bind_quic(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        let s = UdpSocket::bind(addr)?;
        self.socket_quic = Some(s);
        Ok(())
    }

    /// An insecure UDP socket is opened 100 ports above normal Quic port
    ///
    /// This is for eg. peer discovery broadcasts
    fn bind_insecure(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        let s = UdpSocket::bind(addr)?;
        s.set_broadcast(true)?;
        self.socket_insecure = Some(s);
        Ok(())
    }

    fn send_insecure(&self, data: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        match self.socket_insecure {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    fn recv_quic(&self) -> Option<(Vec<u8>, SocketAddr)> {
        let mut buf = [0_u8; 1024 * 2];
        match &self.socket_quic {
            Some(ref s) => match s.recv_from(&mut buf) {
                // todo: this system call takes 50% of cycle time.  Use Mio?
                Ok((len_bytes_received, addr)) => {
                    let mut buf_vec = buf.to_vec();
                    buf_vec.resize(len_bytes_received, 0);
                    Some((buf_vec, addr))
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => None,
                Err(ref e) => panic!("Error receiveing from quic socket: {:?}", e),
            },
            e => panic!("Tried to receive data over unconnected quic socket: {:?}", e),
        }
    }

    pub fn recv_insecure(&self) -> Option<(Vec<u8>, SocketAddr)> {
        let mut buf = [0_u8; 1024 * 2];
        match &self.socket_insecure {
            Some(ref s) => match s.recv_from(&mut buf) {
                // todo: this system call takes 50% of cycle time.  Use Mio
                Ok((len_bytes_received, addr)) => {
                    let mut buf_vec = buf.to_vec();
                    buf_vec.resize(len_bytes_received, 0);
                    Some((buf_vec, addr))
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => None,
                Err(ref e) => panic!("Error receiveing from insecure socket: {:?}", e),
            },
            e => panic!("Tried to receive data over unconnected insecure socket: {:?}", e),
        }
    }

    /// Send all data from quic out socket
    ///
    /// Returns true if data was transfered happened
    fn cycle_quic_recv(&mut self) -> bool {
        let mut action = false;
        let mut data = [0_u8; 1024 * 4];
        for (addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            loop {
                let bytes_sent = match conn_state.conn.send(&mut data) {
                    Ok(b) => {
                        b
                    }
                    Err(quiche::Error::Done) => {
                        //trace!("send done");
                        break;
                    }
                    Err(_e) => {
                        error!("quic send error");
                        break;
                    }
                };
                action = (bytes_sent>0) | action;
                if let Some(ref s) = self.socket_quic {
                    s.send_to(&data[0..bytes_sent], *addr).unwrap();
                } else {
                    panic!("Tried to send data over unconnected socket");
                }
            }
        }
        action
    }

    /// Read all data from socket and forward to quic
    ///
    /// Returns true if some data was transfered
    fn cycle_quic_send(&mut self, sync_path: &Path) -> bool {
        let mut action = false;
        while let Some((mut data, addr)) = self.recv_quic() {
            let len = data.len();
            action = (len>0) | action;
            data.resize(1024 * 4, 0);
            if !self.quic_connections.contains_key(&addr) {
                self.accept(addr, sync_path);
                debug!("Accepted new quic connection {:?}", addr);
            }
            if let Some(ref mut conn_state) = self.quic_connections.get_mut(&addr) {
                let _read = match conn_state.conn.recv(&mut data[0..len]) {
                    Ok(_v) => {
                        //trace!("recv from {}", addr);
                    }
                    Err(quiche::Error::Done) => {
                        //trace!("recv done");
                    }
                    Err(e) => {
                        error!("recv error {}, {:?}", addr, e);
                    }
                };
            } else {
                error!("Can't find quic connection {:?}", addr);
            }
        }
        action
    }

    /// Read from quic stream and try to reconstruct packet
    ///
    /// Can/should be called repeatedly until None is returned
    pub fn recv_quic_packet(&mut self, addr: SocketAddr) -> Option<(Vec<u8>, SocketAddr)> {
        if let Some(ref mut conn_state) = &mut self.quic_connections.get_mut(&addr) {
            let mut data = [0_u8; 1024 * 2];
            for s in conn_state.conn.readable() {
                while let Ok((read, _fin)) = conn_state.conn.stream_recv(s, &mut data) {
                    //trace!("received stream data from {:?}", addr);
                    let mut d: VecDeque<u8> = VecDeque::from(data[0..read].to_vec());
                    conn_state.received.append(&mut d);
                }
            }
            if conn_state.received.len() < 2 {
                return None;
            }
            let packet_len = u16::from_be_bytes([conn_state.received[0], conn_state.received[1]]) as usize;
            if conn_state.received.len() < 2 + packet_len {
                return None;
            }
            //debug!("Full packet received");
            conn_state.received.drain(0..2);
            let data: Vec<u8> = conn_state.received.drain(0..packet_len).collect();
            //trace!("{:?}", data);
            return Some((data, addr));
        } else {
            error!("Connection doesn't exists!");
            None
        }
    }

    pub fn recv_any_quic_packet(&mut self) -> Option<(Vec<u8>, SocketAddr)> {
        let addrs: Vec<SocketAddr> = self.quic_connections.keys().map(|key| key.clone()).collect();
        for addr in addrs {
            let packet = self.recv_quic_packet(addr);
            if packet.is_some() {
                return packet;
            }
        }
        None
    }

    /// Read/write socket connections and cycle QUIC until no data left to transfer
    pub fn cycle(&mut self, sync_path: &Path) {
        trace!("quiche cycle");
        let mut action = true;
        while action{
            action = false;
            action = self.cycle_quic_send(sync_path) | action;
            action = self.cycle_quic_stream_send() | action;
            action = self.cycle_quic_recv() | action;
        }
        self.cycle_timeouts();
        self.cycle_remove_closed();
    }

    /// Try to send and data in send stream buffer
    fn cycle_quic_stream_send(&mut self) -> bool {
        let mut action = false;
        let addrs: Vec<SocketAddr> = self.quic_connections.keys().map(|key| key.clone()).collect();
        for addr in addrs {
            if let Some(conn_state) = self.quic_connections.get_mut(&addr) {
                if !conn_state.conn.is_established() || conn_state.to_send.len() == 0 {
                    continue;
                }
                let to_send = conn_state.to_send.make_contiguous();
                //let to_send = conn_state.to_send;
                // this is needed because without this tests break because reasons
                let stream_id = 4 + (conn_state.is_server as u64);
                trace!("{:?}", to_send);
                let bytes_sent = conn_state.conn.stream_send(stream_id, &to_send, false).unwrap();
                //let bytes_sent = conn_state.conn.stream_send(stream_id, &conn_state.to_send, false).unwrap();
                conn_state.to_send.drain(0..bytes_sent);
                //let remaining_bytes = conn_state.to_send.split_off(bytes_sent);
                //conn_state.to_send = remaining_bytes;
                action = (bytes_sent>0) | action;
            }
        }
        action
    }

    fn cycle_remove_closed(&mut self) {
        let addrs: Vec<SocketAddr> = self.quic_connections.keys().map(|key| key.clone()).collect();
        for addr in addrs {
            let remove: bool;
            if let Some(conn_state) = self.quic_connections.get(&addr) {
                remove = conn_state.conn.is_closed();
            } else {
                remove = false;
            }
            if remove {
                self.quic_connections.remove(&addr);
                debug!("Removed connection {:?}", addr);
            }
        }
    }

    fn cycle_timeouts(&mut self) {
        let now = Instant::now();
        for (_addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            if let Some(timeout) = conn_state.next_timeout {
                if timeout < now {
                    conn_state.conn.on_timeout();
                    conn_state.next_timeout = Net::next_timeout(conn_state.conn.timeout());
                }
            } else {
                conn_state.next_timeout = Net::next_timeout(conn_state.conn.timeout());
            }
        }
    }

    fn default_config() -> quiche::Config {
        let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
        config.verify_peer(false);
        config
            .set_application_protos(b"\x05hq-29\x05hq-28\x05hq-27\x08http/0.9")
            .unwrap();
        config.set_max_idle_timeout(20000); // 20 sec
                                            //config.set_max_idle_timeout(5000);  // 5 sec  // TODO use above for release.  5 is for faster test
        config.set_max_recv_udp_payload_size(MAX_DATAGRAM_SIZE);
        config.set_max_send_udp_payload_size(MAX_DATAGRAM_SIZE);
        config.set_initial_max_data(10_000_000);
        config.set_initial_max_stream_data_bidi_local(1_000_000);
        config.set_initial_max_stream_data_bidi_remote(1_000_000);
        config.set_initial_max_stream_data_uni(1_000_000);
        config.set_initial_max_streams_bidi(4);
        config.set_initial_max_streams_uni(4);
        config.set_disable_active_migration(false);
        config.enable_early_data();
        config
    }

    pub fn broadcast(&self, data: &[u8], port: u16) -> std::io::Result<usize> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(255, 255, 255, 255)), port);
        match self.socket_insecure {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    /// Connect/accept Quic
    ///
    /// Quic is server/client with slightly asymetric connections, and we want p2p with
    /// symmetric connections.  For consistency this will map the larger peer number to the server.
    pub fn quic_bind(&mut self, addr: SocketAddr, peer_num: &str, my_peer_num: &str, sync_path: &Path) {
        if my_peer_num < peer_num {
            self.connect(addr);
        } else {
            self.accept(addr, sync_path);
        }
    }

    fn next_timeout(maybe_dur: Option<Duration>) -> Option<Instant> {
        if let Some(dur) = maybe_dur {
            return Some(Instant::now() + dur);
        }
        None
    }

    /// Quic connect
    pub fn connect(&mut self, addr: SocketAddr) {
        let mut config = Net::default_config();
        let scid = [0x0; 1];
        let server_name = String::from("testServer");
        let conn = connect(Some(&server_name), &scid, &mut config).unwrap();
        let next_timeout = Net::next_timeout(conn.timeout());
        let conn_state = ConnectionState::new(conn, false, next_timeout);
        self.quic_connections.insert(addr, conn_state);
    }

    /// Quic accept
    ///
    /// Makes some self signed certs if they don't exist
    fn accept(&mut self, addr: SocketAddr, sync_path: &Path) {
        use rcgen::generate_simple_self_signed;
        use std::fs::{create_dir_all, write};
        let mut config = Net::default_config();

        let sib_path = Path::new(sync_path).join(".sib");
        let mut cert_path = PathBuf::from(std::env::current_dir().unwrap());
        if sib_path.exists() {
            cert_path = PathBuf::from(sib_path);
        }
        let mut key_path = cert_path.clone();
        let mut der_path = cert_path.clone();
        cert_path.push("peer.crt");
        key_path.push("peer.key");
        der_path.push("peer.der");
        // der file is needed for verifying a peer.
        // quiche connection.peer_cert() is der format.
        // A peer will sign his der and send that to the other peer as verification.
        if !cert_path.exists() || !key_path.exists() || !der_path.exists() {
            let _ = create_dir_all(cert_path.parent().unwrap());
            let subject_alt_names = vec![String::from("sib")];
            let cert = generate_simple_self_signed(subject_alt_names).unwrap();
            info!("Generating new peer certificate");
            trace!("New cert:\n{}", cert.serialize_pem().unwrap());
            trace!("New key:\n{}", cert.serialize_private_key_pem());
            write(&cert_path, &cert.serialize_pem().unwrap()).expect("Failed to write cert file");
            write(&key_path, &cert.serialize_private_key_pem()).expect("Failed to write key file");
            write(&der_path, &cert.serialize_der().unwrap()).expect("Failed to write der file");
        }
        config
            .load_cert_chain_from_pem_file(&cert_path.to_str().unwrap())
            .unwrap();
        config.load_priv_key_from_pem_file(&key_path.to_str().unwrap()).unwrap();

        let scid = [0x0; 1];
        let conn = accept(&scid, None, &mut config).unwrap();
        let next_timeout = Net::next_timeout(conn.timeout());
        let conn_state = ConnectionState::new(conn, true, next_timeout);
        self.quic_connections.insert(addr, conn_state);
    }

    /// Sends data through Quic connection
    ///
    /// Never fails (as long as the connection actually exists), but the data may wait in a queue
    /// until connection is made or congestion is reduced.
    pub fn send_quic_packet(&mut self, data: Vec<u8>, addr: SocketAddr) {
//        let mut new_queue: VecDeque<u8> = VecDeque::new();
//        new_queue.append(&mut VecDeque::from((data.len() as u16).to_be_bytes().to_vec()));
//        new_queue.append(&mut VecDeque::from(data.to_vec()));

        if let Some(ref mut conn_state) = &mut self.quic_connections.get_mut(&addr) {
            //let data_len_vec = (data.len() as u16).to_be_bytes().to_vec();
            //let mut data_len_dequeue = VecDeque::from(data_len_vec);
            //conn_state.to_send.append(&mut data_len_dequeue);

            //let data_vec = data.to_vec();
            //let mut data_dequeue: VecDeque<u8> = VecDeque::from(data_vec);
            //conn_state.to_send.append(&mut data_dequeue);

            //let mut data_len_vec = (data.len() as u16).to_be_bytes().to_vec();
            let data_len_array = (data.len() as u16).to_be_bytes();
            //conn_state.to_send.push(data_len_array[0]);
            //conn_state.to_send.push(data_len_array[1]);
            conn_state.to_send.push_back(data_len_array[0]);
            conn_state.to_send.push_back(data_len_array[1]);
            let mut data_deque: VecDeque<u8> = VecDeque::from(data);

            conn_state.to_send.append(&mut data_deque);

            //conn_state.to_send.append(&mut new_queue);
            if !conn_state.conn.is_established() {
                error!("Tried to send data over unestablished connection");
                return;
            }
            let to_send = conn_state.to_send.make_contiguous();
            //let to_send = conn_state.to_send;
            // this is needed because without this tests break because reasons
            let stream_id = 4 + (conn_state.is_server as u64);
            //trace!("{:?}", to_send);
//            let len = conn_state.to_send.len();
//            error!("to_send size: {}", len);
            let bytes_sent = conn_state.conn.stream_send(stream_id, &to_send, false).unwrap();
            //let bytes_sent = conn_state.conn.stream_send(stream_id, &conn_state.to_send, false).unwrap();
            conn_state.to_send.drain(0..bytes_sent);
            //let remaining_bytes = conn_state.to_send.split_off(bytes_sent);
            //conn_state.to_send = remaining_bytes;
        } else {
            self.connect(addr);
        }
    }

    pub fn is_established(&self, addr: SocketAddr) -> bool {
        if let Some(ref conn_state) = self.quic_connections.get(&addr) {
            return conn_state.conn.is_established();
        }
        return false;
    }

    /// Check to see if we can send data to this peer
    ///
    /// If is not connected, or another packet is already waiting we should not try to send more
    pub fn can_send_quic_packet(&self, addr: SocketAddr) -> bool {
        if let Some(ref conn_state) = self.quic_connections.get(&addr) {
            if !conn_state.conn.is_established() {
                return false;
            }
            if conn_state.to_send.len() > 0 {
                return false;
            }
            return true;
        }
        false
    }

    pub fn close(&mut self, addr: SocketAddr) {
        if let Some(ref mut conn_state) = self.quic_connections.get_mut(&addr) {
            let app = true;
            let err = 0_u64;
            let reason = [0_u8; 1];
            let _ = conn_state.conn.close(app, err, &reason);
        }
    }

    pub fn is_closed(&self, addr: SocketAddr) -> bool {
        if let Some(ref conn_state) = self.quic_connections.get(&addr) {
            conn_state.conn.is_closed()
        } else {
            true
        }
    }

    pub fn error_stats(&self, addr: SocketAddr) {
        if let Some(ref conn_state) = self.quic_connections.get(&addr) {
            error!("{:?}", conn_state.conn.stats());
        }
    }

    /// Format network status as nice string
    ///
    /// Prints nince table of packet information for each connection
    pub fn status(&mut self) -> String {
        let mut status = String::from("Net status");
        status.push_str(&format!(
            "\n  {:^20} | {:^7} | {:^7} | {:^6} | {:^7} | {:^10} | {:^10} |",
            "addr", "recv", "sent", "lost", "rtt[ms]", "cwnd", "rate[Mbps]"
        ));
        let mut total = quiche::Stats {
            recv: 0,
            sent: 0,
            lost: 0,
            rtt: Duration::new(0, 0),
            cwnd: 0,
            delivery_rate: 0,
        };
        for (addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            let stats = conn_state.conn.stats();
            status.push_str(&format!(
                "\n  {:20?} | {:>7?} | {:>7?} | {:>6?} | {:>7?} | {:>10?} | {:>10.3?} |",
                addr,
                stats.recv,
                stats.sent,
                stats.lost,
                stats.rtt.as_millis(),
                stats.cwnd,
                (stats.delivery_rate as f32) / 1024.0 / 1024.0 * 8.0
            ));
            total.recv += stats.recv;
            total.sent += stats.sent;
            total.lost += stats.lost;
            total.delivery_rate += stats.delivery_rate;
        }
        status.push_str(&format!(
            "\n  {:^20} | {:>7?} | {:>7?} | {:>6?} | {:>7} | {:>10} | {:>10.3?} |",
            "total",
            total.recv,
            total.sent,
            total.lost,
            "-",
            "-",
            (total.delivery_rate as f32) / 1024.0 / 1024.0 * 8.0
        ));
        status
    }

    /// Register Mio events
    ///
    /// Currently only registering Quic socket because that one has by far the most traffic
    pub fn register_events(&mut self, poll: &mut mio::Poll) {
        if let Some(ref mut s) = self.socket_quic {
            poll.registry()
                .register(s, mio::Token(0), mio::Interest::READABLE | mio::Interest::WRITABLE)
                .expect("Failed to register udp socket event");
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::net::*;
    use std::result::Result;

    #[test]
    fn handshake_transmit() -> Result<(), Box<dyn Error>> {
        init_logger();
        let addr1: SocketAddr = "127.0.0.1:7991".parse().unwrap();
        let mut quiche1 = Net::new(addr1);
        let addr2: SocketAddr = "127.0.0.1:7992".parse().unwrap();
        let mut quiche2 = Net::new(addr2);
        let sync_path = PathBuf::from(&std::env::current_dir().unwrap());
        quiche1.quic_bind(addr2, &String::from("2"), &String::from("1"), &sync_path);
        quiche2.quic_bind(addr1, &String::from("1"), &String::from("2"), &sync_path);
        for _i in 0..10 {
            quiche1.cycle(&sync_path);
            quiche2.cycle(&sync_path);
        }
        assert!(quiche1.is_established(addr2));
        assert!(quiche2.is_established(addr1));

        let data_in1 = vec![1, 2, 3];
        let data_in2 = vec![4, 5];
        quiche1.send_quic_packet(data_in1.clone(), addr2);
        quiche2.send_quic_packet(data_in2.clone(), addr1);
        for _i in 0..5 {
            quiche1.cycle(&sync_path);
            quiche2.cycle(&sync_path);
        }
        quiche1.send_quic_packet(data_in2.clone(), addr2);
        for _i in 0..5 {
            quiche1.cycle(&sync_path);
            quiche2.cycle(&sync_path);
        }
        let (data_out1, _) = quiche2.recv_quic_packet(addr1).unwrap();
        let (data_out2, _) = quiche1.recv_quic_packet(addr2).unwrap();
        assert_eq!(data_in1, data_out1);
        assert_eq!(data_in2, data_out2);

        Ok(())
    }
}
