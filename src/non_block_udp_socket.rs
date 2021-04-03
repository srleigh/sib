use log::{debug, error, info, trace, warn};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use mio::net::UdpSocket;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

struct NetPacket{
    pub addr: SocketAddr,
    pub payload: [u8;crate::tune::PACKET_BUFFER_LEN],
    pub len: usize,
}

impl NetPacket {
    pub fn new() -> NetPacket {
        let addr: std::net::SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0);
        NetPacket{ addr, payload: [0_u8;crate::tune::PACKET_BUFFER_LEN], len:0_usize}
    }
}

pub struct NonBlockingUdpSocket {
//    io_thread: thread::JoinHandle<()>,
//    socket: Option<UdpSocket>,
    out_queue: Arc<Mutex<VecDeque<NetPacket>>>,
}

impl NonBlockingUdpSocket {
    pub fn new(addr: SocketAddr, broadcast: bool) -> NonBlockingUdpSocket {
        NonBlockingUdpSocket{out_queue: Arc::new(Mutex::new(VecDeque::new()))}
    }

    fn spawn_thread(addr: SocketAddr, broadcast: bool, out_queue: Arc<Mutex<VecDeque<NetPacket>>>,) -> (thread::JoinHandle<()>, mpsc::Receiver<bool>) {
        let (tx, rx) = mpsc::channel();
        let io_thread = thread::spawn(move || {

            let s = UdpSocket::bind(addr).unwrap();
            s.set_broadcast(broadcast).unwrap();

            let mut packet_out = NetPacket::new();
            loop{

                if packet_out.len == 0{
                    if let Ok(ref mut queue) = out_queue.try_lock() {
                        if let Some(packet) = (*queue).pop_front(){
                            packet_out = packet;
                        }
                    }
                }
                if packet_out.len == 0 {
                    continue; // nothing to send
                }
                s.send_to(&packet_out.payload[0..packet_out.len], packet_out.addr);

//                match s.send_to(&self.quic_send_buffer.as_slice(), *addr) {
//                    Ok(bytes_sent) => {
//                        if bytes_sent == self.quic_send_buffer.len() {
//                            self.quic_send_buffer.clear();
//                        } else {
//                            // Not able to send all data in buffer.  Save it for next
//                            // cycle.
//                            self.quic_send_buffer = self.quic_send_buffer.split_off(bytes_sent);
//                            return;
//                        }
//                    }
//                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
//                        return;
//                    }
//                    Err(e) => {
//                        error!("Error sending data over quic socket to addr {}.\nError: {:?}", *addr, e);
//                    }


            }
        });
        (io_thread, rx)


    //    let (tx, rx) = mpsc::channel();
    //    let io_thread = thread::spawn(move || {
    //        use std::io::{self, Read};
    //        let mut buffer = [0_u8; 1];
    //        let stdin = io::stdin();
    //        loop {
    //            thread::sleep(Duration::from_secs(1));
    //            {
    //                let mut handle = stdin.lock();
    //                if !handle.read(&mut buffer).is_ok() {
    //                    continue;
    //                }
    //                debug!("Got user terminal keypress: {:?}", buffer);
    //                if buffer[0] != 113_u8 && buffer[0] != 81_u8 {
    //                    // press q or Q
    //                    continue;
    //                }
    //                if let Err(e) = tx.send(true) {
    //                    error!("term tx error: {:?}", e);
    //                } else {
    //                    return;
    //                }
    //            }
    //        }
    //    });
    //    (io_thread, rx)
    }

    /// Returns true when user entered "q" or "Q" into terminal
    pub fn cycle(&mut self, now: &Instant) -> bool {
    //    if self.next_cycle_time > *now {
    //        return false;
    //    }
    //    self.next_cycle_time = *now + Duration::new(1, 0);
    //    if let Ok(_) = self.rx.try_recv() {
    //        return true;
    //    }
        false
    }
}
