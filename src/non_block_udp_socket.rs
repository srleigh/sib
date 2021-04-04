use log::{debug, error, info, trace, warn};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use mio::net::UdpSocket;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::io::{Error, ErrorKind};
use crate::tune::{PACKET_BUFFER_LEN, MAX_UDP_QUEUE_LENGTH};
use mio::{Events, Interest, Poll, Token};

fn no_addr() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0)
}

#[derive(Debug, PartialEq, Clone)]
struct NetPacket{
    pub addr: SocketAddr,
    pub payload: [u8;PACKET_BUFFER_LEN],
    pub len: usize,
}

impl NetPacket {
    pub fn new() -> NetPacket {
        NetPacket{ addr: no_addr(), payload: [0_u8;PACKET_BUFFER_LEN], len: 0}
    }
}

pub struct NonBlockingUdpSocket {
//    socket: Option<UdpSocket>,
    in_queue: Arc<Mutex<VecDeque<NetPacket>>>,
    out_queue: Arc<Mutex<VecDeque<NetPacket>>>,
    thread: thread::JoinHandle<()>,
    tx: mpsc::Sender<bool>,
}

impl NonBlockingUdpSocket {
    pub fn new(addr: SocketAddr, broadcast: bool) -> NonBlockingUdpSocket {
        let in_queue = Arc::new(Mutex::new(VecDeque::new()));
        let out_queue = Arc::new(Mutex::new(VecDeque::new()));
        let (tx, rx) = mpsc::channel();
        let thread = NonBlockingUdpSocket::spawn_thread(addr, broadcast, in_queue.clone(), out_queue.clone(), rx);
        NonBlockingUdpSocket{in_queue, out_queue, thread, tx}
    }

    fn spawn_thread(addr: SocketAddr, broadcast: bool, in_queue: Arc<Mutex<VecDeque<NetPacket>>>, out_queue: Arc<Mutex<VecDeque<NetPacket>>>, rx: mpsc::Receiver<bool>) -> thread::JoinHandle<()> {
        let thread = thread::spawn(move || {
            let mut s = UdpSocket::bind(addr).unwrap();
            s.set_broadcast(broadcast).unwrap();

            let mut poll = Poll::new().unwrap();
            let mut events = Events::with_capacity(4);
            poll.registry()
                // Would be nice to get notifications on writable, but would have to only trigger
                // on edge.  I think an older mio version can do this??
                //.register(s, mio::Token(0), mio::Interest::READABLE | mio::Interest::WRITABLE)
                .register(&mut s, mio::Token(0), mio::Interest::READABLE)
                .expect("Failed to register udp socket event");

            let mut packet_out_begin = 0_usize;
            let mut packet_out = NetPacket::new();
            let mut packet_in = NetPacket::new();

            let mut send_loop = || {
                loop{
                    if packet_out.len == 0{
                        if let Ok(ref mut queue) = out_queue.try_lock() {
                            if let Some(packet) = (*queue).pop_front(){
                                packet_out = packet;
                                packet_out_begin = 0;
                            }
                        }
                    }
                    if packet_out.len == 0 {
                        break; // nothing to send
                    }

                    match s.send_to(&packet_out.payload[packet_out_begin..packet_out.len], packet_out.addr){
                        Ok(bytes_sent) => {
                            packet_out_begin += bytes_sent;
                            if packet_out_begin == packet_out.len {
                                packet_out.len = 0;  // finished sending packet
                            }
                            else{
                                break; // could not send all bytes.  register send notification
                            }
                        }
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                            // could not send all bytes.  register send notification
                            break;
                        }
                        Err(e) => {
                            error!("Error sending data over to addr {}.\nError: {:?}", addr, e);
                            break;
                        }
                    }
                }
            };

            let mut recv_loop = || {
                loop{
                    if let Ok(ref queue) = in_queue.try_lock() {
                        if (*queue).len() >= MAX_UDP_QUEUE_LENGTH {
                            break;
                        }
                    }
                    else {
                        break;
                    }
                    if packet_in.len > 0 {
                        if let Ok(ref mut queue) = in_queue.try_lock() {
                            (*queue).push_back(packet_in.clone());
                        }
                        else{
                            break;
                        }
                    }

                    match s.recv_from(&mut packet_in.payload) {
                        Ok((len_bytes_received, addr)) => {
                            packet_in.len = len_bytes_received;
                            packet_in.addr = addr;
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
            };

            loop{
                poll.poll(&mut events, Some(Duration::from_millis(5))).unwrap();
                if let Ok(_) = rx.try_recv() {
                    return;
                }
                send_loop();
                recv_loop();
            }
        });
        thread
    }

    pub fn can_send(&self) -> bool {
        if let Ok(ref queue) = self.out_queue.lock() {
            if (*queue).len() < MAX_UDP_QUEUE_LENGTH{
                return true;
            }
        }
        false
    }

    pub fn send(&self, data: &[u8], addr: SocketAddr) -> bool{
        use std::convert::TryInto;
        let mut packet_out = NetPacket{
            addr,
            payload: [0_u8; PACKET_BUFFER_LEN],
            len: data.len(),
        };
        for idx in 0..data.len(){
            packet_out.payload[idx] = data[idx];
        }
        if let Ok(ref mut queue) = self.out_queue.lock() {
            if (*queue).len() >= MAX_UDP_QUEUE_LENGTH{
                return false;
            }
            (*queue).push_back(packet_out);
        }
        else
        {
            return false;
        }
        true
    }


    pub fn recv(&self, buffer: &mut[u8]) -> (usize, SocketAddr){
        let ref mut queue = match self.in_queue.lock() {
            Ok(q) => q,
            Err(_) => {return (0, no_addr());}
        };
        let packet_in = match (*queue).pop_front(){
            Some(p) => p,
            None => {return (0, no_addr());}
        };
        for idx in 0..packet_in.len{
            buffer[idx] = packet_in.payload[idx];
        }
        return (packet_in.len, packet_in.addr);
    }
}

impl Drop for NonBlockingUdpSocket {
    fn drop(&mut self) {
        if let Err(e) = self.tx.send(true) {
            error!("Error closing socket thread: {:?}",e);
        }
    }
}

