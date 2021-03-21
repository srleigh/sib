use crate::crypto::Crypto;
use crate::net_quiche::Net;
use crate::payloads::{payload_to_str, Clean, Download, Payload, VerifyOverall, VerifyOverallStatusTransfering};
use crate::util::PeerKey;
use log::{debug, error, info, trace, warn};
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::{thread, time};
use std::io::Write;

/// Show simple, or detailed info for CLI verification feedback
pub enum VerifyInfo{
    Simple,
    Detailed,
}

pub struct Cli {
    net: Net,
    peer_addr: SocketAddr,
    master_key: Crypto,
}

impl Cli {
    /// New CLI with random port near 19999
    ///
    /// port:  Peer port
    /// pwd:   Account master key for signing commands
    pub fn new(port: u16, pwd: String) ->  Result<Cli, Box<dyn Error>> {
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let cli_port_offset: u8 = rng.gen();
        let cli_port: u16 = 19999 + cli_port_offset as u16;
        Cli::new_with_port(cli_port, port, pwd)
    }

    pub fn new_with_port(my_port: u16, peer_port: u16, pwd: String) -> Result<Cli, Box<dyn Error>>{
        let peer_addr = String::from("127.0.0.1:") + &peer_port.to_string();
        let my_addr = String::from("127.0.0.1:") + &my_port.to_string();
        Cli::new_base(my_addr, peer_addr, pwd)
    }

    /// New CLI
    ///
    /// my_addr:    Addr of CLI [ip:port]
    /// peer_addr:  Addr of peer [ip:port]
    /// pwd:        Account master key for signing commands
    pub fn new_base(my_addr: String, peer_addr: String, pwd: String) -> Result<Cli, Box<dyn Error>>{
        let my_addr_parsed: SocketAddr = my_addr.parse().unwrap();
        let peer_addr_parsed: SocketAddr = peer_addr.parse().unwrap();
        let master_key = Crypto::new(&pwd);
        let mut cli = Cli {
            net: Net::new(my_addr_parsed),
            peer_addr: peer_addr_parsed,
            master_key,
        };
        cli.establish_quic()?;
        Ok(cli)
    }

    /// Send exit command
    pub fn exit(&mut self) -> Result<(), Box<dyn Error>> {
        info!("Sending exit command");
        self.send(Payload::Exit)?;
        Ok(())
    }

    /// Send upload command
    pub fn upload(&mut self) -> Result<(), Box<dyn Error>> {
        info!("Sending upload command");
        self.send(Payload::Upload(hex::encode(self.master_key.raw_public_key())))?;
        Ok(())
    }

    /// Detect if we can connect with peer
    pub fn ping(&mut self) -> Result<(), Box<dyn Error>> {
        info!("Sending ping command");
        // First ping is very slow because it includes connection setup time
        self.send(Payload::Ping)?;
        let _ = self.wait_for_payload("ping")?;
        let start = time::Instant::now();
        self.send(Payload::Ping)?;
        let payload = self.wait_for_payload("ping")?;
        match payload {
            Payload::Pong => {
                info!("Latency {}ms", start.elapsed().as_millis());
                return Ok(());
            }
            _ => {}
        }
        error!("Never got pong response from peer");
        Err("")?
    }

    /// Send download command, and wait until finished
    pub fn download(&mut self, timeout_sec: u32) -> Result<bool, Box<dyn Error>> {
        let account = hex::encode(self.master_key.raw_public_key());
        let payload = Download::Init(account.clone());
        self.send(Payload::Download(payload))?;
        info!("Sent download command");
        let payload = Download::RequestStatus(account.clone());
        let mut secs = 0;
        let mut percent_header = false;
        loop {
            debug!("Sending request for download status");
            self.send(Payload::Download(payload.clone()))?;
            let payload = self.wait_for_payload("download")?;
            if let Payload::Download(download) = payload.clone() {
                match download {
                    Download::StatusDone() => {
                        info!("Download finished");
                        return Ok(true);
                    }
                    Download::StatusPending(ver, tot) => {
                        if !percent_header{
                            info!("[ verified chunks /    total chunks ]  percnt%");
                            percent_header = true;
                        }
                        let mut per = 100_f64 * ver as f64 / tot as f64;
                        if per < 0_f64 {
                            per = 0_f64;
                        }
                        info!("[{:16} /{:16} ]  {:6.2}%", ver, tot, per);
                        let _ = std::io::stdout().flush();
                    }
                    Download::StatusNotStarted() => {
                        info!("Download not started");
                    }
                    Download::StatusFailed() => {
                        error!("Download failed");
                        return Ok(false);
                    }
                    _ => {
                        error!("Unexpected payload: {:?}", payload);
                        Err("")?
                    }
                }
            }
            thread::sleep(time::Duration::from_secs(4));
            secs += 4;
            if secs > timeout_sec {
                warn!("Download timeout");
                Err("Download timeout")?
            }
        }
    }

    /// Send clean command
    pub fn clean(&mut self) -> Result<(), Box<dyn Error>> {
        let key = hex::encode(self.master_key.raw_public_key());
        info!("Sending clean command");
        self.send(Payload::Clean(Clean::Init(key)))?;
        Ok(())
    }

    fn print_verify_stats_detailed_header() {
    }

    fn print_verify_stats_detailed(stats: &VerifyOverallStatusTransfering) {
        info!("");
        Cli::print_verify_stats_simple_header();
        Cli::print_verify_stats_simple(stats);
        info!("  Peers: ------");
        let mut peer_stats_sorted: Vec<(PeerKey, i16)> = stats.peer_stats.iter().map(|(k,v)|{(k.clone(), v.clone())}).collect();
        peer_stats_sorted.sort_by(|a,b|{a.0.cmp(&b.0)});  // sort by peer key
        for (peer_key, percent) in peer_stats_sorted.iter(){
            let percent: f32 = *percent as f32 / 100_f32;
            if percent < 0_f32 {
                info!("   {:4}:   ??? %", peer_key[0..4].to_string());
            }
            else {
                info!("   {:4}: {:6.2}%", peer_key[0..4].to_string(), percent);
            }
        }
        info!(" Shards: ------");
        for (idx, percent) in stats.shard_stats.iter().enumerate() {
            let percent: f32 = *percent as f32 / 100_f32;
            if percent < 0_f32 {
                info!("   {:4}:   ??? %", idx);
            }else{
                info!("   {:4}: {:6.2}%", idx, percent);
            }
        }
    }

    fn print_verify_stats_simple_header() {
        info!("-------:       %  [ Verified Chunks /   Total Chunks   ]");
    }

    fn print_verify_stats_simple(stat: &VerifyOverallStatusTransfering) {
        let per = 100_f64 * stat.verified_chunks as f64 / stat.total_chunks as f64;
        if per < 0_f64 || stat.total_chunks < 0{
            info!("Overall:   ??? %  [{:16} / {:16} ]", stat.verified_chunks, "???");
        } else {
            info!("Overall: {:6.2}%  [{:16} / {:16} ] ", per, stat.verified_chunks, stat.total_chunks);
        }
    }

    fn print_header(detail: &VerifyInfo){
        match *detail {
            VerifyInfo::Simple => Cli::print_verify_stats_simple_header(),
            VerifyInfo::Detailed => Cli::print_verify_stats_detailed_header(),
        };
    }

    fn print_stats(detail: &VerifyInfo, stats: &VerifyOverallStatusTransfering){
        match *detail {
            VerifyInfo::Simple => Cli::print_verify_stats_simple(stats),
            VerifyInfo::Detailed => Cli::print_verify_stats_detailed(stats),
        };
    }

    /// Ok on success, Err if failed
    pub fn verify(&mut self, timeout_sec: u32, detail: VerifyInfo) -> Result<(), Box<dyn Error>> {
        let key = hex::encode(self.master_key.raw_public_key());
        self.send(Payload::VerifyOverall(VerifyOverall::Init(key.clone())))?;
        self.send(Payload::VerifyOverall(VerifyOverall::StatusRequest(key.clone())))?;
        info!("Sent verify command");
        Cli::print_header(&detail);
        let mut secs = 0;
        loop {
            let payload = self.wait_for_payload("verify")?;
            if let Payload::VerifyOverall(verify) = payload.clone() {
                match verify {
                    VerifyOverall::StatusTransfering(stat) => {
                        Cli::print_stats(&detail, &stat);
                        if stat.verified_chunks > 0 && stat.verified_chunks == stat.total_chunks{
                            info!("Verification success");
                            return Ok(());
                        }
                    }
                    VerifyOverall::StatusStaging(_) => {
                        info!("Staging...");
                    }
                    VerifyOverall::StatusNotStarted(_) => {
                        error!("Not Started");
                        Err("Not Started")?
                    }
                    VerifyOverall::StatusFailed(_) => {
                            error!("Verification failed");
                            Err("Verification failed")?
                    }
                    _ => {
                        warn!("Unexpected payload: {:?}", payload);
                    }
                }
            } else {
                warn!("Unexpected payload: {:?}", payload);
            }
            // TODO cycle faster and update terminal whenever status changes, or every 5 sec
            debug!("Sending request for verification status");
            self.send(Payload::VerifyOverall(VerifyOverall::StatusRequest(key.clone())))?;
            thread::sleep(time::Duration::from_secs(5));
            secs += 5;
            if secs > timeout_sec {
                warn!("Verification timeout");
                Err("Verification timeout")?
            }
        }
    }

    fn cwd() -> PathBuf {
        PathBuf::from(&std::env::current_dir().unwrap())
    }

    /// Do Quic handshake
    fn establish_quic(&mut self) -> Result<(), Box<dyn Error>> {
        self.net.connect(self.peer_addr);
        // try for 1 sec
        for _i in 0..1000 {
            for _j in 0..10 {
                self.net.cycle(&Cli::cwd());
            }
            if self.net.is_established(self.peer_addr) {
                break;
            }
            thread::sleep(time::Duration::from_millis(1));
        }

        if !self.net.can_send_quic_packet(self.peer_addr) {
            return Err(format!("Failed to connect to server {:?}", self.peer_addr).into());
        }
        Ok(())
    }

    /// Close Quic connection
    ///
    /// For more robustness call this before dropping peer because somewhere in here we can panic
    pub fn close_quic(&mut self) -> Result<(), Box<dyn Error>> {
        info!("Closing connection");
        if self.net.is_closed(self.peer_addr) {
            return Ok(());
        }
        // try 20 times for 1 sec each.  TODO this is slow :(
        for _i in 0..20 {
            self.net.close(&self.peer_addr);
            for _j in 0..1000 {
                for _k in 0..10 {
                    self.net.cycle(&Cli::cwd());
                }
                if self.net.is_closed(self.peer_addr) {
                    return Ok(());
                }
                thread::sleep(time::Duration::from_millis(1));
            }
        }
        self.net.error_stats(self.peer_addr);
        let error_msg = format!("Failed to close connection to peer properly {:?}", self.peer_addr);
        error!("{}", &error_msg);
        Err(error_msg)?
    }

    /// Send a quic payload
    fn send(&mut self, payload: Payload) -> Result<(), Box<dyn Error>> {
        debug!("Sending command: {:?}", payload);
        let encoded = payload.encode()?;
        self.net.send_quic_packet(encoded, self.peer_addr);
        for _i in 0..5 {
            for _j in 0..100 {
                self.net.cycle(&Cli::cwd());
            }
            thread::sleep(time::Duration::from_millis(1));
        }
        Ok(())
    }

    /// Waits for a payload for max 5 seconds
    ///
    /// Returns the first payload, error otherwise
    fn wait_for_payload(&mut self, payload_name: &str) -> Result<Payload, Box<dyn Error>> {
        for _i in 0..5000 {
            for _j in 0..10 {
                self.net.cycle(&Cli::cwd());
            }
            let mut buffer = [0_u8; 1024 * 8];
            let (len, _addr) = self.net.recv_any_quic_packet(&mut buffer);
            if len > 0 {
                if let Ok(payload) = Payload::decode(&buffer[0..len]) {
                    debug!("Got payload {}", payload_to_str(&payload));
                    return Ok(payload);
                } else {
                    let error_msg = format!("Quic packet decoding error. Expecting payload: {}", payload_name);
                    error!("{}", &error_msg);
                    Err(error_msg)?
                }
            }
            thread::sleep(time::Duration::from_millis(1));
        }
        let error_msg = format!("Never got response from peer. Expecting payload: {}", payload_name);
        error!("{}", &error_msg);
        Err(error_msg)?
    }
}

impl Drop for Cli {
    fn drop(&mut self) {
        let _ = self.close_quic();
    }
}

