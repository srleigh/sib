use crate::crypto::Crypto;
use crate::net_quiche::Net;
use crate::payloads::{
    payload_to_str, Clean, Download, Payload, RequestAccountUpdate, Signed, Upload, VerifyOverall,
    VerifyOverallStatusTransfering,
};
use crate::tune::{CHUNK_SIZE, PACKET_BUFFER_LEN};
use crate::util::{AccountKey, PeerKey};
use log::{debug, error, info, warn};
use std::error::Error;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use std::{thread, time};

/// Show simple, or detailed info for CLI verification feedback
pub enum VerifyInfo {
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
    pub fn new(port: u16, pwd: String) -> Result<Cli, Box<dyn Error>> {
        use rand::Rng;
        let mut rng = rand::thread_rng();
        let cli_port_offset: u8 = rng.gen();
        let cli_port: u16 = 19999 + cli_port_offset as u16;
        Cli::new_with_port(cli_port, port, pwd)
    }

    pub fn new_with_port(my_port: u16, peer_port: u16, pwd: String) -> Result<Cli, Box<dyn Error>> {
        let peer_addr = String::from("127.0.0.1:") + &peer_port.to_string();
        let my_addr = String::from("127.0.0.1:") + &my_port.to_string();
        Cli::new_base(my_addr, peer_addr, pwd)
    }

    /// New CLI
    ///
    /// my_addr:    Addr of CLI [ip:port]
    /// peer_addr:  Addr of peer [ip:port]
    /// pwd:        Account master key for signing commands
    pub fn new_base(my_addr: String, peer_addr: String, pwd: String) -> Result<Cli, Box<dyn Error>> {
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
        let account = self.master_key.pub_hex();
        let nonce = self.get_next_nonce(account.clone())?;
        let mut upload = Upload {
            account,
            signature: Vec::new(),
            nonce,
        };
        upload.sign(&self.master_key);
        self.send(Payload::Upload(upload))?;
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
        Err("Never got pong response from peer")?
    }

    /// Send download command, and wait until finished
    pub fn download(&mut self, timeout_sec: u32) -> Result<bool, Box<dyn Error>> {
        let start_time = Instant::now();
        let account = self.master_key.pub_hex();
        let payload = Download::Init(account.clone());
        self.send(Payload::Download(payload))?;
        info!("Sent download command");
        let payload = Download::RequestStatus(account.clone());
        let mut last_report_secs = 6; // last time message was printed
        let mut doing_checkout = false;
        loop {
            debug!("Sending request for download status");
            self.send(Payload::Download(payload.clone()))?;
            let payload = self.wait_for_payload("download")?;
            if let Payload::Download(download) = payload.clone() {
                match download {
                    Download::StatusDone() => {
                        let total_time = Instant::now() - start_time;
                        info!("Download finished.  Total time: {:?}s", total_time.as_secs());
                        return Ok(true);
                    }
                    Download::StatusPending(ver, tot) => {
                        let transfer_complete = ver > 0 && ver == tot;
                        if transfer_complete && !doing_checkout {
                            let trasfer_time = Instant::now() - start_time;
                            info!(
                                "Data transfer finished in {:?}s.  Doing checkout...",
                                trasfer_time.as_secs()
                            );
                            doing_checkout = true;
                        }
                        if last_report_secs > 5 {
                            if doing_checkout {
                                info!("Doing checkout...");
                            } else {
                                info!(" {}", Cli::format_chunks(ver, tot));
                            }
                            last_report_secs = 0;
                        }
                    }
                    Download::StatusNotStarted() => {
                        if last_report_secs > 5 {
                            info!("Download not started");
                            last_report_secs = 0;
                        }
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
            last_report_secs += 1;
            thread::sleep(time::Duration::from_secs(1));
            if Instant::now() > (start_time + Duration::from_secs(timeout_sec as u64)) {
                warn!("Download timeout");
                Err("Download timeout")?
            }
        }
    }

    /// Get latest account nonce so we can send authenticated commands
    fn get_next_nonce(&mut self, account: AccountKey) -> Result<u64, Box<dyn Error>> {
        debug!("Requesting nonce for account:\n{:?}", account);
        let request = RequestAccountUpdate { account };
        self.send(Payload::RequestAccountUpdate(request))?;
        let payload = self.wait_for_payload("account_update")?;
        match payload {
            Payload::AccountUpdate(a) => Ok(a.nonce + 1),
            _ => {
                error!("Unexpected payload: {:?}", payload);
                Err("Nonce request failed")?
            }
        }
    }

    /// Send clean command
    pub fn clean(&mut self) -> Result<(), Box<dyn Error>> {
        info!("Sending clean command");
        let key = self.master_key.pub_hex();
        let nonce = self.get_next_nonce(key.clone())?;
        let mut clean = Clean {
            init: true,
            account: key,
            signature: Vec::new(),
            nonce: nonce,
        };
        clean.sign(&self.master_key);
        self.send(Payload::Clean(clean))?;
        Ok(())
    }

    fn print_verify_stats_detailed(stats: &VerifyOverallStatusTransfering) {
        info!("");
        info!(" Shards ");
        for (idx, percent) in stats.shard_stats.iter().enumerate() {
            info!("   {:4}:{}", idx, Cli::format_percent(*percent));
        }
        info!("  Peers ");
        let mut peer_stats_sorted: Vec<(PeerKey, i16)> =
            stats.peer_stats.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        peer_stats_sorted.sort_by(|a, b| a.0.cmp(&b.0)); // sort by peer key
        for (peer_key, percent) in peer_stats_sorted.iter() {
            info!("   {:4}:{}", peer_key[0..4].to_string(), Cli::format_percent(*percent));
        }
        Cli::print_verify_stats_simple(stats);
    }

    fn print_verify_stats_simple(stat: &VerifyOverallStatusTransfering) {
        info!(
            "Overall:{}",
            Cli::format_chunks(stat.verified_chunks, stat.total_chunks)
        );
    }

    fn format_percent(per: i16) -> String {
        let per: f32 = per as f32 / 100_f32;
        if per < 0_f32 {
            return format!("   ??? %");
        } else {
            return format!(" {:6.2}%", per);
        }
    }

    fn format_chunks(verified: i64, total: i64) -> String {
        let verified_mb = verified * CHUNK_SIZE as i64 / 1024 / 1024;
        let per = 100_f64 * verified as f64 / total as f64;
        if per < 0_f64 || total < 0 {
            return format!("   ??? %  [{:>10} / {:>10} ]MB", verified_mb, "???");
        } else {
            let total_mb = {
                let real_tot = total * CHUNK_SIZE as i64 / 1024 / 1024;
                if per < 99.9999_f64 && real_tot == verified_mb {
                    // Ensure verified is less than total if not 100 complete
                    verified_mb - 1
                } else {
                    real_tot
                }
            };
            return format!(" {:6.2}%  [{:>10} / {:>10} ]MB", per, verified_mb, total_mb);
        }
    }

    fn print_stats(detail: &VerifyInfo, stats: &VerifyOverallStatusTransfering) {
        match *detail {
            VerifyInfo::Simple => Cli::print_verify_stats_simple(stats),
            VerifyInfo::Detailed => Cli::print_verify_stats_detailed(stats),
        };
    }

    fn is_staging_payload(p: &Payload) -> bool {
//        if let Payload::VerifyOverall(p) = p {
//            if let VerifyOverall::StatusStaging(_) = p {
//                return true;
//            }
//        }
        false
    }

    /// Ok on success, Err if failed or timed out
    pub fn verify(&mut self, timeout_sec: u32, detail: VerifyInfo) -> Result<(), Box<dyn Error>> {
        let start_time = Instant::now();
        let key = self.master_key.pub_hex();
        self.send(Payload::VerifyOverall(VerifyOverall::Init(key.clone())))?;
        info!("Sent verify command");
        let mut last_report_secs = 0; // last time message was printed
        let mut last_payload = Payload::None; // last payload received
        loop {
            debug!("Sending request for verification status");
            self.send(Payload::VerifyOverall(VerifyOverall::StatusRequest(key.clone())))?;
            let payload = self.wait_for_payload("verify")?;
            let is_new_info = payload != last_payload;

            if let Payload::VerifyOverall(verify) = payload.clone() {
                match verify {
                    VerifyOverall::StatusTransfering(stat) => {
                        if stat.verified_chunks > 0 && stat.verified_chunks == stat.total_chunks {
                            Cli::print_stats(&detail, &stat);
                            let total_time = Instant::now() - start_time;
                            info!("Verification success.  Total time: {:?}s", total_time.as_secs());
                            return Ok(());
                        }
                        if Cli::is_staging_payload(&last_payload) {
                            let staging_time = Instant::now() - start_time;
                            info!("Staging finished in {:?}s", staging_time.as_secs());
                        }
                        if last_report_secs > 5 || Cli::is_staging_payload(&last_payload) {
                            Cli::print_stats(&detail, &stat);
                            last_report_secs = 0;
                        }
                    }
                    //VerifyOverall::StatusStaging(_) => {
                    //    if is_new_info || last_report_secs > 5 {
                    //        info!("Staging...");
                    //        last_report_secs = 0;
                    //    }
                    //}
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
            last_report_secs += 1;
            last_payload = payload;
            thread::sleep(Duration::from_secs(1));
            if Instant::now() > (start_time + Duration::from_secs(timeout_sec as u64)) {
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
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        // try for 1 sec
        for _i in 0..1000 {
            for _j in 0..10 {
                let now = Instant::now();
                self.net.cycle(&Cli::cwd(), &now, &mut packet_buffer);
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
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        for _i in 0..20 {
            self.net.close(&self.peer_addr);
            for _j in 0..1000 {
                for _k in 0..10 {
                    let now = Instant::now();
                    self.net.cycle(&Cli::cwd(), &now, &mut packet_buffer);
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
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        let size = payload.encode_into(&mut packet_buffer)?;
        self.net.send_quic_packet(&packet_buffer[0..size], self.peer_addr);
        for _i in 0..5 {
            for _j in 0..100 {
                let now = Instant::now();
                self.net.cycle(&Cli::cwd(), &now, &mut packet_buffer);
            }
            thread::sleep(time::Duration::from_millis(1));
        }
        Ok(())
    }

    /// Waits for a payload for max 5 seconds
    ///
    /// Returns the first payload, error otherwise
    fn wait_for_payload(&mut self, payload_name: &str) -> Result<Payload, Box<dyn Error>> {
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        for _i in 0..5000 {
            for _j in 0..10 {
                let now = Instant::now();
                self.net.cycle(&Cli::cwd(), &now, &mut packet_buffer);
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
