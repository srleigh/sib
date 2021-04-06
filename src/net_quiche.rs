use crate::non_block_udp_socket::NonBlockingUdpSocket;
use log::{debug, error, info, trace, warn};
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
    to_send: VecDeque<u8>,
    // This is naturally a VecDeque because it is FIFO.
    // But I could not figure out how to make this work with quiche
    // without causing a lot of system calls for allocations.
    // This receive buffer can be bottle-neck for transfer heavy task.
    // Current solution with Vec does well in profiling and benchmarks.
    received: Vec<u8>,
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
            received: Vec::new(),
            next_timeout,
        }
    }
}

pub struct Net {
    socket_quic: Option<UdpSocket>,
    socket_insecure: Option<UdpSocket>,
    socket_insecure2: Option<NonBlockingUdpSocket>,
    quic_connections: HashMap<SocketAddr, ConnectionState>,
    // Buffer between quic and send socket in case send socket gets full
    quic_send_buffer: Vec<u8>,
}

impl Net {
    pub fn new(addr: SocketAddr) -> Net {
        let mut q = Net {
            socket_quic: None,
            socket_insecure: None,
            socket_insecure2: None,
            quic_connections: HashMap::new(),
            quic_send_buffer: Vec::new(),
        };
        q.bind_quic(addr)
            .expect(&format!("Failed to bind quic socket {}", addr));
        let addr_insecure = SocketAddr::new(addr.ip(), addr.port() + 10);
        q.bind_insecure(addr_insecure).expect("Failed to bind insecure socket");
        q
    }

    fn bind_quic(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        let s = UdpSocket::bind(addr)?;
        self.socket_quic = Some(s);
        Ok(())
    }

    /// An insecure UDP socket is opened 10 ports above normal Quic port
    ///
    /// This is for eg. peer discovery broadcasts
    fn bind_insecure1(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        let s = UdpSocket::bind(addr)?;
        s.set_broadcast(true)?;
        self.socket_insecure = Some(s);
        Ok(())
    }

    fn bind_insecure(&mut self, addr: SocketAddr) -> std::io::Result<()> {
        self.socket_insecure2 = Some(NonBlockingUdpSocket::new(addr, true));
        Ok(())
    }

    fn send_insecure1(&self, data: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        match self.socket_insecure {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    fn send_insecure(&self, data: &[u8], addr: SocketAddr) -> std::io::Result<usize> {
        let ref s = match self.socket_insecure2 {
            Some(ref s) => s,
            None => {
                return Err(Error::new(
                    ErrorKind::NotConnected,
                    "Tried to send data over unconnected socket",
                ));
            }
        };
        if s.send(data, addr) {
            return Ok(data.len());
        } else {
            return Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            ));
        }
    }

    /// Read data from the quic socket
    ///
    /// Return num bytes received and address.
    /// Return 0 bytes if nothing received.
    fn recv_quic(&self, buffer: &mut [u8]) -> (usize, SocketAddr) {
        let no_addr: std::net::SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0);
        let ref s = match &self.socket_quic {
            Some(s) => s,
            e => {
                error!("Tried to receive data over unconnected quic socket: {:?}", e);
                return (0, no_addr);
            }
        };
        match s.recv_from(buffer) {
            Ok((len_bytes_received, addr)) => {
                return (len_bytes_received, addr);
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(ref e) if e.kind() == ErrorKind::ConnectionReset => {
                // This error happens a lot on windows, but no information seems be get lost
                debug!("Error receiving from quic socket: {:?}", e);
            }
            Err(ref e) => {
                error!("Error receiving from quic socket: {:?}", e)
            }
        }
        return (0, no_addr);
    }

    /// Read data from the discovery socket
    pub fn recv_insecure1(&self, buf: &mut [u8]) -> (usize, SocketAddr) {
        let no_addr: std::net::SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0);
        let ref s = match &self.socket_insecure {
            Some(s) => s,
            e => {
                error!("Tried to receive data over unconnected insecure socket: {:?}", e);
                return (0, no_addr);
            }
        };
        match s.recv_from(buf) {
            Ok((len_bytes_received, addr)) => {
                return (len_bytes_received, addr);
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(ref e) => {
                error!("Error receiving from insecure socket: {:?}", e);
            }
        }
        return (0, no_addr);
    }

    pub fn recv_insecure(&self, buf: &mut [u8]) -> (usize, SocketAddr) {
        let no_addr: std::net::SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0);
        let ref s = match &self.socket_insecure2 {
            Some(s) => s,
            None => {
                error!("Tried to receive data over unconnected insecure socket");
                return (0, no_addr);
            }
        };
        s.recv(buf)
    }

    /// Try to send all data from quic out socket
    fn cycle_quic_recv(&mut self, packet_buffer: &mut [u8]) {
        for (addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            loop {
                // Try to send data out socket
                if self.quic_send_buffer.len() > 0 {
                    if let Some(ref s) = self.socket_quic {
                        match s.send_to(&self.quic_send_buffer.as_slice(), *addr) {
                            Ok(bytes_sent) => {
                                if bytes_sent == self.quic_send_buffer.len() {
                                    self.quic_send_buffer.clear();
                                } else {
                                    // Not able to send all data in buffer.  Save it for next
                                    // cycle.
                                    self.quic_send_buffer = self.quic_send_buffer.split_off(bytes_sent);
                                    return;
                                }
                            }
                            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                                return;
                            }
                            Err(e) => {
                                error!("Error sending data over quic socket to addr {}.\nError: {:?}", *addr, e);
                            }
                        }
                    } else {
                        error!("Tried to send data over unconnected socket to addr {}", *addr);
                    }
                }

                // Get data to send from quic
                //self.quic_send_buffer.resize(4096, 0_u8);
                //let bytes_sent = match conn_state.conn.send(&mut self.quic_send_buffer.as_mut_slice()) {
                let bytes_sent = match conn_state.conn.send(packet_buffer) {
                    Ok(b) => b,
                    Err(quiche::Error::Done) => {
                        //self.quic_send_buffer.clear();
                        break;
                    }
                    Err(e) => {
                        error!("Quic send error\n{:?}", e);
                        //self.quic_send_buffer.clear();
                        break;
                    }
                };
                //self.quic_send_buffer.resize(bytes_sent, 0_u8);
                self.quic_send_buffer.extend(&packet_buffer[0..bytes_sent]);
            }
        }
    }

    /// Read all data from socket and forward to quic
    ///
    /// Returns true if a new connection was made
    fn cycle_quic_send(&mut self, sync_path: &Path, packet_buffer: &mut [u8]) -> bool {
        let mut new_connection = false;
        loop {
            let (len, addr) = self.recv_quic(packet_buffer);
            if len == 0 {
                return new_connection;
            }
            if !self.quic_connections.contains_key(&addr) {
                self.accept(addr, sync_path);
                debug!("Accepted new quic connection {:?}", addr);
                new_connection = true;
            }
            if let Some(ref mut conn_state) = self.quic_connections.get_mut(&addr) {
                let _read = match conn_state.conn.recv(&mut packet_buffer[0..len]) {
                    Ok(_v) => {
                        //trace!("recv from {}", addr);
                    }
                    Err(quiche::Error::Done) => {
                        //trace!("recv done");
                    }
                    Err(e) => {
                        warn!("recv error {}, {:?}", addr, e);
                    }
                };
            } else {
                error!("Can't find quic connection {:?}", addr);
            }
        }
    }

    fn get_quic_packet_from_buffers(&mut self, buffer: &mut [u8]) -> (usize, SocketAddr) {
        for (addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            if conn_state.received.len() < 2 {
                continue;
            }
            let packet_len = u16::from_be_bytes([conn_state.received[0], conn_state.received[1]]) as usize;
            if conn_state.received.len() < 2 + packet_len {
                continue;
            }
            if buffer.len() < packet_len {
                error!("Recieved packet larger than allowable buffer size.  Ignoring.");
                error!("buffer.len(): {:?}", buffer.len());
                error!("packet_len: {:?}", packet_len);
                conn_state.received = conn_state.received.split_off(packet_len + 2);
                continue;
            }
            for i in 0..packet_len {
                // two bytes at beginning are lenth of packet
                buffer[i] = conn_state.received[i + 2];
            }
            conn_state.received = conn_state.received.split_off(packet_len + 2);
            trace!("Full packet received\n{:?}", buffer[0..packet_len].to_vec());
            return (packet_len, addr.clone());
        }
        let no_addr: std::net::SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0);
        return (0, no_addr);
    }

    /// Read from quic stream and try to reconstruct packet
    ///
    /// Returns number of bytes in packet and address it came from.
    /// Returns len 0 if no packet, or only a partial packet is ready.
    /// Should likely be called repeatedly until None is returned
    pub fn recv_any_quic_packet(&mut self, buffer: &mut [u8]) -> (usize, SocketAddr) {
        // Reading from quic_connections is slow, so first try to take data from buffers before
        // doing any read.
        let packet = self.get_quic_packet_from_buffers(buffer);
        if packet.0 > 0 {
            return packet;
        }
        for (_addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            for s in conn_state.conn.readable() {
                while let Ok((read, _fin)) = conn_state.conn.stream_recv(s, buffer) {
                    conn_state.received.append(&mut buffer[0..read].to_vec());
                }
            }
        }
        self.get_quic_packet_from_buffers(buffer)
    }

    /// Read/write socket connections and cycle QUIC until no data left to transfer
    ///
    /// Returns true if a new connection was made
    pub fn cycle(&mut self, sync_path: &Path, now: &Instant, packet_buffer: &mut [u8]) -> bool {
        trace!("quiche cycle");
        self.cycle_timeouts(now);
        let new_connection = self.cycle_quic_send(sync_path, packet_buffer);
        self.cycle_quic_stream_send();
        self.cycle_quic_recv(packet_buffer);
        self.cycle_remove_closed();
        new_connection
    }

    /// Try to send and data in send stream buffer
    ///
    /// Returns true if data was transfered
    fn cycle_quic_stream_send(&mut self) -> bool {
        let mut action = false;
        for (_addr, conn_state) in self.quic_connections.iter_mut() {
            if !conn_state.conn.is_established() || conn_state.to_send.len() == 0 {
                continue;
            }
            let to_send = conn_state.to_send.make_contiguous();
            // this is needed because without this tests break because reasons
            let stream_id = 4 + (conn_state.is_server as u64);
            trace!("{:?}", to_send);
            match conn_state.conn.stream_send(stream_id, &to_send, false) {
                Ok(bytes_sent) => {
                    conn_state.to_send.drain(0..bytes_sent);
                    action = (bytes_sent > 0) | action;
                }
                Err(e) => error!("Quic stream_send error: {:?}", e),
            }
        }
        action
    }

    fn cycle_remove_closed(&mut self) {
        self.quic_connections.retain(|addr, conn_state| {
            let is_closed = conn_state.conn.is_closed();
            if is_closed {
                debug!("Removed connection {:?}", addr);
            }
            !is_closed
        });
    }

    fn cycle_timeouts(&mut self, now: &Instant) {
        for (_addr, ref mut conn_state) in self.quic_connections.iter_mut() {
            if let Some(timeout) = conn_state.next_timeout {
                if timeout > *now {
                    continue;
                }
                conn_state.conn.on_timeout();
            }
            if let Some(dur) = conn_state.conn.timeout() {
                conn_state.next_timeout = Some(*now + dur);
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
                                            //config.set_max_idle_timeout(0);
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

    pub fn broadcast1(&self, data: &[u8], port: u16) -> std::io::Result<usize> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(255, 255, 255, 255)), port);
        match self.socket_insecure {
            Some(ref s) => s.send_to(data, addr),
            _ => Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            )),
        }
    }

    pub fn broadcast(&self, data: &[u8], port: u16) -> std::io::Result<usize> {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(255, 255, 255, 255)), port);
        let ref s = match self.socket_insecure2 {
            Some(ref s) => s,
            None => {
                return Err(Error::new(
                    ErrorKind::NotConnected,
                    "Tried to send data over unconnected socket",
                ));
            }
        };
        if s.send(data, addr) {
            return Ok(data.len());
        } else {
            return Err(Error::new(
                ErrorKind::NotConnected,
                "Tried to send data over unconnected socket",
            ));
        }
    }

    /// Connect Quic
    ///
    /// Quic is server/client with slightly asymetric connections, and we want p2p with
    /// symmetric connections.  For consistency we will map the larger peer number to the server.
    pub fn quic_bind(&mut self, addr: SocketAddr, peer_num: &str, my_peer_num: &str) {
        if my_peer_num < peer_num {
            self.connect(addr);
        }
    }

    /// Connect Quic
    pub fn quic_bind_symmetric(&mut self, addr: SocketAddr) {
        self.connect(addr);
    }

    fn next_timeout(maybe_dur: Option<Duration>) -> Option<Instant> {
        if let Some(dur) = maybe_dur {
            return Some(Instant::now() + dur);
        }
        None
    }

    /// Quic connect
    ///
    /// Wont reconnect if already connected
    pub fn connect(&mut self, addr: SocketAddr) {
        if self.quic_connections.contains_key(&addr) {
            return;
        }
        let mut config = Net::default_config();
        let scid = [0x0; 1];
        let conn_id = ConnectionId::from_ref(&scid);
        let server_name = String::from("testServer");
        let conn = connect(Some(&server_name), &conn_id, &mut config).unwrap();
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
        let conn_id = ConnectionId::from_ref(&scid);
        let conn = accept(&conn_id, None, &mut config).unwrap();
        let next_timeout = Net::next_timeout(conn.timeout());
        let conn_state = ConnectionState::new(conn, true, next_timeout);
        self.quic_connections.insert(addr, conn_state);
    }

    /// Sends data through Quic connection
    ///
    /// Never fails (as long as the connection actually exists), but the data may wait in a queue
    /// until connection is made or congestion is reduced.
    pub fn send_quic_packet(&mut self, data: Vec<u8>, addr: SocketAddr) {
        if let Some(ref mut conn_state) = &mut self.quic_connections.get_mut(&addr) {
            // push data onto double ended queue.  Length of data preceeds data.
            let data_len_array = (data.len() as u16).to_be_bytes();
            conn_state.to_send.push_back(data_len_array[0]);
            conn_state.to_send.push_back(data_len_array[1]);
            let mut data_deque: VecDeque<u8> = VecDeque::from(data);
            conn_state.to_send.append(&mut data_deque);

            if !conn_state.conn.is_established() {
                error!("Tried to send data over unestablished connection");
                return;
            }
            let to_send = conn_state.to_send.make_contiguous();
            // this is needed because without this tests break because reasons
            let stream_id = 4 + (conn_state.is_server as u64);
            trace!("{:?}", to_send);
            let bytes_sent = conn_state.conn.stream_send(stream_id, &to_send, false).unwrap();
            conn_state.to_send.drain(0..bytes_sent);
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

    pub fn close(&mut self, addr: &SocketAddr) {
        if let Some(ref mut conn_state) = self.quic_connections.get_mut(addr) {
            let app = true;
            let err = 0_u64;
            let reason = [0_u8; 1];
            let _ = conn_state.conn.close(app, err, &reason);
        }
    }

    /// Close all connections
    pub fn close_all(&mut self) {
        for (_addr, conn_state) in self.quic_connections.iter_mut() {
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
            "\n  {:^20} | {:^7} | {:^7} | {:^7} | {:^7} | {:^10} | {:^10} |",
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
                "\n  {:20?} | {:>7?} | {:>7?} | {:>7?} | {:>7?} | {:>10?} | {:>10.3?} |",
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
            "\n  {:^20} | {:>7?} | {:>7?} | {:>7?} | {:>7} | {:>10} | {:>10.3?} |",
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
                // Would be nice to get notifications on writable, but would have to only trigger
                // on edge.  I think an older mio version can do this??
                //.register(s, mio::Token(0), mio::Interest::READABLE | mio::Interest::WRITABLE)
                .register(s, mio::Token(0), mio::Interest::READABLE)
                .expect("Failed to register udp socket event");
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::tune::*;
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
        quiche1.quic_bind(addr2, &String::from("2"), &String::from("1"));
        quiche2.quic_bind(addr1, &String::from("1"), &String::from("2"));
        let mut buf = [0_u8; PACKET_BUFFER_LEN];
        for _i in 0..10 {
            let now = Instant::now();
            quiche1.cycle(&sync_path, &now, &mut buf);
            quiche2.cycle(&sync_path, &now, &mut buf);
        }
        assert!(quiche1.is_established(addr2));
        assert!(quiche2.is_established(addr1));

        let data_in1 = vec![1, 2, 3];
        let data_in2 = vec![4, 5];
        quiche1.send_quic_packet(data_in1.clone(), addr2);
        quiche2.send_quic_packet(data_in2.clone(), addr1);
        for _i in 0..5 {
            let now = Instant::now();
            quiche1.cycle(&sync_path, &now, &mut buf);
            quiche2.cycle(&sync_path, &now, &mut buf);
        }
        quiche1.send_quic_packet(data_in2.clone(), addr2);
        for _i in 0..5 {
            let now = Instant::now();
            quiche1.cycle(&sync_path, &now, &mut buf);
            quiche2.cycle(&sync_path, &now, &mut buf);
        }
        let mut buffer1 = [0_u8; PACKET_BUFFER_LEN];
        let mut buffer2 = [0_u8; PACKET_BUFFER_LEN];
        let (len1, _) = quiche2.recv_any_quic_packet(&mut buffer1);
        let (len2, _) = quiche1.recv_any_quic_packet(&mut buffer2);
        assert_eq!(len1, data_in1.len());
        for i in 0..len1 {
            assert_eq!(buffer1[i], data_in1[i]);
        }
        assert_eq!(len2, data_in2.len());
        for i in 0..len2 {
            assert_eq!(buffer2[i], data_in2[i]);
        }
        Ok(())
    }
}
