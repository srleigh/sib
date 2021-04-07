use crate::tune::{MAX_UDP_QUEUE_LENGTH, PACKET_BUFFER_LEN};
use log::{debug, error, info, trace, warn};
use mio::net::UdpSocket;
use mio::{Events, Interest, Poll, Token};
use std::collections::VecDeque;
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn no_addr() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0)
}

#[derive(Debug, PartialEq, Clone)]
struct NetPacket {
    pub addr: SocketAddr,
    pub payload: [u8; PACKET_BUFFER_LEN],
    pub len: usize,
}

impl NetPacket {
    pub fn new() -> NetPacket {
        NetPacket {
            addr: no_addr(),
            payload: [0_u8; PACKET_BUFFER_LEN],
            len: 0,
        }
    }
}

/// Partial implementation of Non-blocking UDP socket
///
/// It might be a bit faster than a mio socket because one thread
/// is dedicated completely to this socket.  It turns out implementing
/// this well is pretty complicated, involving shared queues, mutexes,
/// condition vars.  Maybe in future this will be used but for now
/// the complexity is not worth the benefit.
struct UdpThread {
    s: UdpSocket,
    in_queue: Arc<Mutex<VecDeque<NetPacket>>>,
    out_queue: Arc<Mutex<VecDeque<NetPacket>>>,
    rx: mpsc::Receiver<()>,
    notifier: UdpNotifier,
    packet_out_begin: usize,
    packet_out: NetPacket,
    packet_in: NetPacket,

}

impl UdpThread {
    pub fn new(
        addr: SocketAddr,
        broadcast: bool,
        in_queue: Arc<Mutex<VecDeque<NetPacket>>>,
        out_queue: Arc<Mutex<VecDeque<NetPacket>>>,
        rx: mpsc::Receiver<()>,
        notifier: UdpNotifier,
    ) -> UdpThread {
        let s = UdpSocket::bind(addr).unwrap();
        s.set_broadcast(broadcast).unwrap();
        let packet_out_begin = 0_usize;
        let packet_out = NetPacket::new();
        let packet_in = NetPacket::new();
        UdpThread {
            s,
            in_queue,
            out_queue,
            rx,
            notifier,
            packet_out_begin,
            packet_out,
            packet_in,
        }
    }

    fn send_loop(&mut self) {
        loop {
            if self.packet_out.len == 0 {
                if let Ok(ref mut queue) = self.out_queue.try_lock() {
                    if let Some(packet) = (*queue).pop_front() {
                        self.packet_out = packet;
                        self.packet_out_begin = 0;
                    }
                }
            }
            if self.packet_out.len == 0 {
                break; // nothing to send
            }

            match self.s.send_to(
                &self.packet_out.payload[self.packet_out_begin..self.packet_out.len],
                self.packet_out.addr,
            ) {
                Ok(bytes_sent) => {
                    self.packet_out_begin += bytes_sent;
                    if self.packet_out_begin == self.packet_out.len {
                        self.packet_out.len = 0; // finished sending packet
                    } else {
                        break; // could not send all bytes.  register send notification
                    }
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                    // could not send all bytes.  register send notification
                    break;
                }
                Err(e) => {
                    error!(
                        "Error sending data over to addr {}.\nError: {:?}",
                        self.packet_out.addr, e
                    );
                    break;
                }
            }
        }
    }

    fn recv_loop(&mut self) {
        loop {
            if let Ok(ref queue) = self.in_queue.try_lock() {
                if (*queue).len() >= MAX_UDP_QUEUE_LENGTH {
                    break;
                }
            } else {
                break;
            }
            if self.packet_in.len > 0 {
                if let Ok(ref mut queue) = self.in_queue.try_lock() {
                    (*queue).push_back(self.packet_in.clone());
                    let ref mut l = self.notifier.m.lock().unwrap();
                    match self.notifier.notify_type{
                        UdpNotifierType::Quic => {l.quic = true;},
                        UdpNotifierType::Insecure => {l.insecure = true;},
                        UdpNotifierType::None => {},
                    };
                    self.notifier.cond_var.notify_all();
                } else {
                    break;
                }
            }

            match self.s.recv_from(&mut self.packet_in.payload) {
                Ok((len_bytes_received, addr)) => {
                    self.packet_in.len = len_bytes_received;
                    self.packet_in.addr = addr;
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                    break;
                }
                Err(ref e) if e.kind() == ErrorKind::ConnectionReset => {
                    // This error happens a lot on windows, but no information seems be get lost
                    debug!("Error receiving from socket: {:?}", e);
                    break;
                }
                Err(ref e) => {
                    error!("Error receiving from socket: {:?}", e);
                    break;
                }
            }
        }
    }

    pub fn cycle(&mut self) {
        let mut poll = Poll::new().unwrap();
        let mut events = Events::with_capacity(4);
        poll.registry()
            // Would be nice to get notifications on writable, but would have to only trigger
            // on edge.  I think an older mio version can do this??
            //.register(s, mio::Token(0), mio::Interest::READABLE | mio::Interest::WRITABLE)
            .register(&mut self.s, mio::Token(0), mio::Interest::READABLE)
            .expect("Failed to register udp socket event");

        loop {
            poll.poll(&mut events, Some(Duration::from_millis(5))).unwrap();
            if let Ok(_) = self.rx.try_recv() {
                return;
            }
            self.send_loop();
            self.recv_loop();
        }
    }
}

pub struct UdpEvent{
    pub quic: bool,
    pub insecure: bool,
}

pub enum UdpNotifierType {
    Quic,
    Insecure,
    None
}
 
pub struct UdpNotifier {
    pub m: Arc<Mutex<UdpEvent>>,
    pub cond_var: Arc<Condvar>,
    pub notify_type: UdpNotifierType,
}

impl UdpNotifier {
    pub fn new() -> UdpNotifier {
        let m = Arc::new(Mutex::new(UdpEvent{quic: false, insecure: false}));
        let cond_var = Arc::new(Condvar::new());
        let notify_type = UdpNotifierType::None;
        UdpNotifier{m, cond_var, notify_type}
    }
}

pub struct NonBlockingUdpSocket {
    in_queue: Arc<Mutex<VecDeque<NetPacket>>>,
    out_queue: Arc<Mutex<VecDeque<NetPacket>>>,
    thread: thread::JoinHandle<()>,
    tx: mpsc::Sender<()>,
}

impl NonBlockingUdpSocket {
    pub fn new(addr: SocketAddr, broadcast: bool) -> NonBlockingUdpSocket {
        let in_queue = Arc::new(Mutex::new(VecDeque::new()));
        let out_queue = Arc::new(Mutex::new(VecDeque::new()));
        let (tx, rx) = mpsc::channel();
        let notifier = UdpNotifier::new();
        let thread = NonBlockingUdpSocket::spawn_thread(addr, broadcast, in_queue.clone(), out_queue.clone(), rx, notifier);
        NonBlockingUdpSocket {
            in_queue,
            out_queue,
            thread,
            tx,
        }
    }

    fn spawn_thread(
        addr: SocketAddr,
        broadcast: bool,
        in_queue: Arc<Mutex<VecDeque<NetPacket>>>,
        out_queue: Arc<Mutex<VecDeque<NetPacket>>>,
        rx: mpsc::Receiver<()>,
        notifier: UdpNotifier,
    ) -> thread::JoinHandle<()> {
        let thread = thread::spawn(move || {
            let mut udp_thread = UdpThread::new(addr, broadcast, in_queue, out_queue, rx, notifier);
            udp_thread.cycle();
        });
        thread
    }

    pub fn can_send(&self) -> bool {
        if let Ok(ref queue) = self.out_queue.lock() {
            if (*queue).len() < MAX_UDP_QUEUE_LENGTH {
                return true;
            }
        }
        false
    }

    pub fn send(&self, data: &[u8], addr: SocketAddr) -> bool {
        use std::convert::TryInto;
        let mut packet_out = NetPacket {
            addr,
            payload: [0_u8; PACKET_BUFFER_LEN],
            len: data.len(),
        };
        for idx in 0..data.len() {
            packet_out.payload[idx] = data[idx];
        }
        if let Ok(ref mut queue) = self.out_queue.lock() {
            if (*queue).len() >= MAX_UDP_QUEUE_LENGTH {
                return false;
            }
            (*queue).push_back(packet_out);
        } else {
            return false;
        }
        true
    }

    pub fn recv(&self, buffer: &mut [u8]) -> (usize, SocketAddr) {
        let ref mut queue = match self.in_queue.lock() {
            Ok(q) => q,
            Err(_) => {
                return (0, no_addr());
            }
        };
        let packet_in = match (*queue).pop_front() {
            Some(p) => p,
            None => {
                return (0, no_addr());
            }
        };
        for idx in 0..packet_in.len {
            buffer[idx] = packet_in.payload[idx];
        }
        return (packet_in.len, packet_in.addr);
    }
}

impl Drop for NonBlockingUdpSocket {
    fn drop(&mut self) {
        if let Err(e) = self.tx.send(()) {
            error!("Error closing socket thread: {:?}", e);
        }
    }
}
