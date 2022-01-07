use crate::account::accounts::Accounts;
use crate::congestion::Congestion;
use crate::crypto::Crypto;
use crate::dht::Dht;
use crate::net_quiche::Net;
use crate::non_block_term::NonBlockingTerm;
use crate::payloads::*;
use crate::stats::PeerStats;
use crate::util::PeerId;
use log::{debug, error, info, trace, warn};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Possible events that can happen while cycling
#[derive(PartialEq)]
pub enum CycleEvent {
    Exit,             // We shall stop cycling and exit
    DownloadFinished, // A download was finished
    StagingFinished,  // Staging was finished
    None,             // No event
}

pub struct Peer {
    congestion: Congestion,
    stats: PeerStats,
    net: Net,
    peer_ids: Dht,
    accounts: Accounts,
    key: Crypto,
    sync_path: PathBuf,
    ticks: u64,                            // Ticks of cycle since program start
    next_repair_time: Instant,             // Next time to check for newly repaired shards
    next_discovery_time: Instant,          // Next time to send out peer discovery messages
    next_broadcast_read_time: Instant,     // Next time to read from broadcast socket
    next_keep_alive_time: Instant,         // Next time to send out keep alive messages
    next_uptime_measure_time: Instant,     // Next time to ping peers for uptime
    next_status_time: Instant,             // Next time to send status to terminal
    next_forward_connection_time: Instant, // Next time to send connection info to other peers
    next_reconnect_time: Instant,          // Next time to try reconnecting to unconnected peers
    next_exit_time: Instant,               // Next time to stop cycling and exit
    next_dht_update_time: Instant,         // Next time to update DHT
    next_verify_time: Instant,             // Next time to request verification while uploading
    // All peers and all of their active connections (to other peers).  Used for relaying.
    // Key:           Peer we can contact
    // i32:           Timeout.  When reaches 0 we should consider data to be expired.
    // Vec<PeerId>:  Peers the other peer can contact.
    peer_connections: HashMap<PeerId, (i32, Vec<PeerId>)>,
    term: NonBlockingTerm,
}

impl Peer {
    fn new_base(sync_path: &Path, my_addr: &SocketAddr, peer_ids: Dht, key: Crypto, accounts: Accounts) -> Peer {
        let peer_id = key.pub_hex();
        info!("[{}] Initializing peer", peer_id[0..4].to_string());
        let stats = PeerStats::load(sync_path);
        let mut p = Peer {
            congestion: Congestion::new(),
            stats,
            net: Net::new(my_addr.clone()),
            peer_ids,
            accounts,
            key,
            sync_path: PathBuf::from(sync_path),
            ticks: 0,
            next_repair_time: Instant::now() + Duration::new(1, 0),
            next_discovery_time: Instant::now() + Duration::new(1, 0),
            next_broadcast_read_time: Instant::now() + Duration::new(2, 0),
            next_keep_alive_time: Instant::now() + Duration::new(2, 0),
            next_uptime_measure_time: Instant::now() + Duration::new(20, 0),
            next_status_time: Instant::now() + Duration::new(3, 0),
            next_forward_connection_time: Instant::now() + Duration::new(4, 0),
            next_reconnect_time: Instant::now() + Duration::new(5, 0),
            next_exit_time: Instant::now() + Duration::new(60 * 60 * 24 * 365 * 100, 0), // exit in 100 years
            next_dht_update_time: Instant::now() + Duration::new(3, 0),
            next_verify_time: Instant::now() + Duration::new(60 * 60 * 24 * 365 * 100, 0),
            peer_connections: HashMap::new(),
            term: NonBlockingTerm::new(),
        };
        p.quic_connect(false);
        debug!("p.peer_id: {:?}", p.peer_id());
        debug!("p.peer_ids: {:?}", p.peer_ids);
        p
    }

    pub fn new_default_test(
        test_path: &Path,
        pwd: String,
        num_peers: u8,
        port_offset: u16,
        peer_idx: i16,
        ip: &str,
    ) -> Peer {
        let key = Crypto::new(pwd);
        let peer_id = key.pub_hex();
        let peer_ids = Dht::new_default_test(num_peers, port_offset, ip);
        let my_addr = peer_ids.get_address(&peer_id).unwrap();
        let sync_path = Path::new(test_path).join(String::from("sync") + &peer_idx.to_string());
        let accounts = Accounts::new_default_test(&sync_path, num_peers);
        Peer::new_base(&sync_path, &my_addr, peer_ids, key, accounts)
    }

    pub fn new_with_pwd(sync_path: &Path, pwd: String) -> Peer {
        let key = Crypto::new(pwd);
        let sib_path = Path::new(sync_path).join(".sib");
        key.save(&sib_path);
        Peer::new(sync_path)
    }

    pub fn new(sync_path: &Path) -> Peer {
        let key = Peer::load_key(&sync_path);
        let peer_id = key.pub_hex();
        info!("My PeerId: {}", peer_id);
        let peer_id_path = Path::new(sync_path).join(".sib/peers.json");
        let peer_ids = Dht::load(&peer_id_path);
        let my_addr = peer_ids.get_address(&peer_id).unwrap();
        let accounts = Accounts::new();
        let mut p = Peer::new_base(sync_path, &my_addr, peer_ids, key, accounts);
        p.write_addr_json(&my_addr);
        p.load_accounts();
        p
    }

    /// Write current peer address to json so CLI can easily connect if in correct folder
    fn write_addr_json(&self, addr: &SocketAddr) {
        let path = Path::new(&self.sync_path).join(".sib/addr.json");
        let _ = crate::util::write_to_json(addr, &path); // just log error on fail
    }

    /// Only log first 4 chars of peer key to keep log messages reasonable length
    fn log_id(&self) -> String {
        self.peer_id()[0..4].to_string()
    }

    fn peer_id(&self) -> String {
        self.key.pub_hex()
    }

    /// Try to establish quic connections
    ///
    /// @symmetric:  Means either peer will try to connection.  Non-symmetric means only one peer
    /// will try to connect, and the other will only accept.
    pub fn quic_connect(&mut self, symmetric: bool) {
        for (peer_id, dht_val) in self.peer_ids.iter() {
            if *peer_id == self.peer_id() {
                continue;
            }
            if self.net.is_established(dht_val.addr) {
                continue;
            }
            if symmetric {
                self.net.quic_bind_symmetric(dht_val.addr);
            } else {
                self.net.quic_bind(dht_val.addr, peer_id, &self.peer_id());
            }
        }
    }

    /// Run main event loop with Mio polling
    ///
    /// Much more responsive than without Mio because it will cycle any
    /// time sockets have new events.
    pub fn loop_mio_poll(&mut self) {
        info!("[{}] Beginning main loop", self.log_id());
        let mut poll = mio::Poll::new().unwrap();
        let mut events = mio::Events::with_capacity(4);
        self.net.register_events(&mut poll);
        // This is a funny buffer.  It is oddly shared in various places.
        // Main reason is because network interfaces read data into a buffer and
        // Rust wont allow using an uninitilized buffer.  This means actually a lot
        // of time can be spent initializing a buffer over and over again
        // (seen in profiling).  This shared buffer is only initilized once to avoid that.
        let mut packet_buffer = vec![0_u8; crate::tune::CHUNK_SIZE * 2];

        loop {
            // cycle again in 5ms even with no events
            poll.poll(&mut events, Some(Duration::from_millis(5))).unwrap();
            if self.cycle(packet_buffer.as_mut_slice()) == CycleEvent::Exit {
                return;
            }
        }
    }

    /// Returns any actions that took place
    ///
    /// None if no actions took place and thread should probably sleep
    // TODO return list of events since multiple can occur at once?
    pub fn cycle(&mut self, packet_buffer: &mut [u8]) -> CycleEvent {
        let mut cycle_event = CycleEvent::None;
        trace!("[XXXX] tick {}", self.ticks); // log_id too slow to call in hot loop
        self.ticks += 1;
        let now = Instant::now(); // expensive call, so do once and share result throughout this cycle

        if self.cycle_staging(&now, packet_buffer) {
            cycle_event = CycleEvent::StagingFinished;
        }
        if self.net.cycle(&self.sync_path, &now, packet_buffer) {
            // True when got new peer connection.  Send out new connection info to all peers.
            self.next_forward_connection_time = now.clone();
        }
        self.cycle_process_payloads_in(packet_buffer, &now);
        self.cycle_upload_verify(&now, packet_buffer);
        self.cycle_request_chunks(packet_buffer);
        self.cycle_repair(&now, packet_buffer);
        self.congestion.cycle(&now);
        self.cycle_forward_connections(&now, packet_buffer);
        self.cycle_reconnect(&now);
        self.cycle_discovery(&now, packet_buffer);
        self.cycle_dht(&now, packet_buffer);
        self.cycle_keep_alive(&now, packet_buffer);
        self.cycle_uptime_measure(&now, packet_buffer);
        self.cycle_status(&now);
        if self.accounts.cycle(&now) {
            cycle_event = CycleEvent::DownloadFinished;
        }
        if self.term.cycle(&now) {
            info!("[{}] Got user quit command from terminal.  Exiting.", self.log_id());
            self.next_exit_time = Instant::now() + Duration::new(1, 0); // give 1 sec to shutdown
        }
        // Highest prio cycle event is exit, so keep last
        if self.cycle_exit(&now) {
            cycle_event = CycleEvent::Exit;
        }
        cycle_event
    }

    /// Request verifications periodically while uploading
    fn cycle_upload_verify(&mut self, now: &Instant, packet_buffer: &mut [u8]) {
        if self.next_verify_time > *now {
            return;
        }
        debug!("[{}] Cycle upload verify", self.log_id());
        self.next_verify_time = *now + Duration::new(10, 0);
        let (account_id, _perc) = match self.accounts.any_accounts_verifying() {
            Some(a) => a,
            None => {
                self.next_verify_time = Instant::now() + Duration::new(60 * 60 * 24 * 365 * 100, 0); // 100 years
                return;
            }
        };
        self.verify_retry(account_id, packet_buffer);
    }

    /// Poll localFs to see if staging has finished
    ///
    /// True when staging just finished.
    /// Sends out verification to all peers.
    fn cycle_staging(&mut self, now: &Instant, packet_buffer: &mut [u8]) -> bool {
        if let Some((_account_id, perc)) = self.accounts.any_accounts_verifying() {
            if perc <= 0.6 {
                // We can send the next partial head once the account is over 60% verified.
                return false;
            }
        }
        let peers_to_notify = match self.accounts.get_next_staging_head() {
            Some(p) => p,
            None => {
                return false;
            }
        };
        let (head, account_id, account_update, peers) = peers_to_notify;
        for p in peers {
            if p == self.peer_id() {
                continue; // don't notify self
            }
            let addr = match self.peer_ids.get_address(&p) {
                Some(a) => a,
                None => {
                    error!("[{}] Staging notification failed.", self.log_id());
                    error!("Could not find peer addr.");
                    continue;
                }
            };
            let payload = Payload::AccountUpdate(account_update.clone());
            self.send(payload, addr, packet_buffer);
            trace!("[{}] Sending new head to {}", self.log_id(), p[0..4].to_string());
            let payload = Payload::Head(head.clone());
            self.send(payload, addr, packet_buffer);
        }
        info!("[{}] Staging finished.  Notification sent to peers.", self.log_id());
        self.verify_retry(account_id, packet_buffer);
        self.next_verify_time = *now + Duration::new(2, 0);
        true
    }

    /// Forwards connections from this peer to all other connected peers
    ///
    /// This information is used for relaying.
    /// Also ticks connection timeouts in case relay information gets too old.
    fn cycle_forward_connections(&mut self, now: &Instant, packet_buffer: &mut [u8]) {
        if self.next_forward_connection_time > *now {
            return;
        }
        debug!("[{}] Cycle forward connections", self.log_id());
        self.next_forward_connection_time = *now + Duration::new(10, 0);

        for (_peer, (ref mut timeout, _peers)) in self.peer_connections.iter_mut() {
            if *timeout >= 0 {
                *timeout -= 1;
            }
        }
        self.peer_connections.retain(|_, (timeout, _)| *timeout > 0);

        let connected_peers: Vec<PeerId> = self
            .peer_ids
            .iter()
            .filter(|(_, peer)| self.net.is_established(peer.addr))
            .map(|(peer_id, _)| peer_id.clone())
            .collect();
        let payload = Payload::Connections(Connections {
            peer_nums: connected_peers,
        });
        for (peer_id, peer) in self.peer_ids.clone().iter() {
            if *peer_id == self.peer_id() {
                continue;
            }
            if self.net.is_established(peer.addr) {
                self.send(payload.clone(), peer.addr, packet_buffer);
            }
        }
    }

    /// Keep connections alive
    ///
    /// Quic has the capability to restart connections with almost no overhead, but
    /// in this case it might have be difficult to establish the connection through NATs
    /// again so better to try and keep it alive.
    fn cycle_keep_alive(&mut self, now: &Instant, packet_buffer: &mut [u8]) {
        if self.next_keep_alive_time > *now {
            return;
        }
        debug!("[{}] Cycle keep-alive", self.log_id());
        self.next_keep_alive_time = *now + Duration::new(10, 0);
        for (peer_id, peer) in self.peer_ids.clone().iter() {
            if *peer_id == self.peer_id() {
                continue;
            }
            if self.net.is_established(peer.addr) {
                self.send(Payload::Ping, peer.addr, packet_buffer);
            }
        }
    }

    /// Peridically ping all peers to gather uptime stats
    fn cycle_uptime_measure(&mut self, now: &Instant, packet_buffer: &mut [u8]) {
        if self.next_uptime_measure_time > *now {
            return;
        }
        debug!("[{}] Cycle uptime measure", self.log_id());
        self.next_uptime_measure_time = *now + Duration::new(60, 0);
        self.stats.update();
        for (peer_id, peer) in self.peer_ids.clone().iter() {
            if *peer_id == self.peer_id() {
                continue;
            }
            self.stats.set_requested(&peer_id);
            if self.net.is_established(peer.addr) {
                self.send(Payload::Ping, peer.addr, packet_buffer);
            }
        }
    }

    /// Periodically log status info to terminal
    fn cycle_status(&mut self, now: &Instant) {
        if self.next_status_time > *now {
            return;
        }
        self.next_status_time = *now + Duration::new(10, 0);
        info!("[{}] Tick: {:10}", self.log_id(), self.ticks);
        info!("[{}] {}", self.log_id(), &self.net.status());
        self.accounts.log_status(&self.log_id());
        self.congestion.log_status(&self.log_id());
    }

    /// Periodically try to connect to any disconnected peers
    fn cycle_reconnect(&mut self, now: &Instant) {
        if self.next_reconnect_time > *now {
            return;
        }
        if self.next_exit_time < *now + Duration::new(1, 0) {
            // Don't try to reconnect when we are trying to shutdown
            return;
        }
        debug!("[{}] Cycle reconnect", self.log_id());
        self.next_reconnect_time = *now + Duration::new(10, 0);
        self.quic_connect(true);
    }

    /// Handle shutdown process
    ///
    /// True when we should stop cycling
    fn cycle_exit(&mut self, now: &Instant) -> bool {
        if self.next_exit_time < *now {
            return true;
        } else if self.next_exit_time < *now + Duration::new(1, 0) {
            self.net.close_all();
        }
        false
    }

    /// Request chunks for any shards we need
    ///
    /// Keep sending requests until there are none left to send, or connections get congested.
    fn cycle_request_chunks(&mut self, packet_buffer: &mut [u8]) {
        if !self.accounts.might_request_download() {
            return;
        }
        for i in 0..500 {
            let congested_peers = self.congestion.get_congested_peers();
            if i % 64 == 0 {
                self.accounts.update_shard_caches(&self.peer_id(), &congested_peers);
            }
            let next = self.accounts.get_next_download(&congested_peers);
            let (account, providing_peer, hash, chunk_idx) = match next {
                Some(x) => x,
                None => {
                    return;
                }
            };
            let addr = self.peer_ids.get_address(&providing_peer);
            self.congestion.increment(providing_peer);
            if let Some(addr) = addr {
                let request = RequestChunk::new(account, self.peer_id(), hash, chunk_idx);
                self.send(Payload::RequestChunk(request), addr, packet_buffer);
            } else {
                error!(
                    "[{}] Tried to request packet, but could not find peer addr.  Skipping.",
                    self.log_id()
                );
            }
        }
    }

    fn cycle_repair(&mut self, now: &Instant, packet_buffer: &mut [u8]){
        if self.next_repair_time > *now {
            return;
        }
        self.next_repair_time = *now + Duration::new(1, 0);
        let (account_id, repaired_shards) = match self.accounts.get_repaired_shards() {
            Some(x) => x,
            None => return,
        };
        let msg = Repair::NewShardsAvailable((account_id.clone(), self.peer_id(), repaired_shards));
        for peer in self.accounts.get_all_peers(&account_id){
            if let Some(addr) = self.peer_ids.get_address(&peer){
                self.send(Payload::Repair(msg.clone()), addr, packet_buffer);
            }
        }
    }

    /// Our peer id info is broadcast periodically in case LAN IPs change
    ///
    /// It is currently assumed that ports don't change but IP address may.
    fn cycle_discovery(&mut self, now: &Instant, packet_buffer: &mut [u8]) {
        if self.next_discovery_time > *now {
            return;
        }
        debug!("[{}] Cycle discovery", self.log_id());
        self.next_discovery_time = *now + Duration::new(5, 0);
        let my_peer_id = match self.peer_ids.get_peer_id(&self.peer_id()) {
            Some(x) => x,
            None => {
                error!("Could not find my own peer id.  Is it in peers.json?");
                return;
            }
        };
        let payload = Payload::PeerAddr(my_peer_id);
        let size = payload
            .encode_into(packet_buffer)
            .expect("Failed to encode broadcast packet");
        for (peer_id, peer) in self.peer_ids.iter() {
            if *peer_id == self.peer_id() {
                continue;
            }
            let peer_discovery_port = peer.addr.port() + 10;
            let broadcast_result = self.net.broadcast(&packet_buffer[0..size], peer_discovery_port);
            if let Err(error) = broadcast_result {
                warn!(
                    "[{}] Failed to send broadcast packet on port: {}\nError: {:?}",
                    self.log_id(),
                    peer_discovery_port,
                    error
                );
            }
        }
    }

    fn cycle_dht(&mut self, now: &Instant, _packet_buffer: &mut [u8]) {
        if self.next_dht_update_time > *now {
            return;
        }
        debug!("[{}] Cycle DHT", self.log_id());
        self.next_dht_update_time = *now + Duration::new(5, 0);

        // TODO send next dht query
    }

    /// Route new packets for processing
    ///
    /// Processes all new packets to keep buffers low
    fn cycle_process_payloads_in(&mut self, packet_buffer: &mut [u8], now: &Instant) {
        while let Some((payload, addr)) = self.recv(packet_buffer, now) {
            debug!(
                "[{}] Processing {} from {}",
                self.log_id(),
                payload_to_str(&payload),
                addr
            );
            trace!("[{}] Contents {:?}", self.log_id(), payload);
            match payload {
                Payload::None => {
                    warn!("Got None payload???");
                }
                Payload::Ping => {
                    self.send(Payload::Pong, addr, packet_buffer);
                }
                Payload::Pong => {
                    self.process_pong(addr);
                }
                Payload::VerifyPeer(v) => {
                    self.process_verify_peer(v, packet_buffer);
                }
                Payload::VerifyOverall(v) => {
                    self.process_verify_overall(v, addr, packet_buffer);
                }
                Payload::Clean(clean) => {
                    self.process_clean(clean, packet_buffer);
                }
                Payload::Exit => {
                    info!("[{}] Exiting", self.log_id());
                    self.next_exit_time = Instant::now() + Duration::new(1, 0); // give 1 sec to shutdown
                }
                Payload::Head(head) => {
                    info!("[{}] New head received.  Downloading new shards.", self.log_id());
                    info!("[{}] Head: {}", self.log_id(), head.file_tree_hash[0..8].to_string());
                    self.accounts.new_head(head);
                }
                Payload::Upload(upload) => {
                    self.process_upload(upload);
                }
                Payload::Download(download) => {
                    self.process_download(download, addr, packet_buffer);
                }
                Payload::PeerAddr(peer_addr) => {
                    self.process_peer_addr(peer_addr);
                }
                Payload::SaveChunk(chunk) => {
                    self.process_save_chunk(chunk);
                }
                Payload::RequestChunk(s) => {
                    self.process_request_chunk(s, packet_buffer);
                }
                Payload::Relay(r) => {
                    self.process_relay(r, packet_buffer);
                }
                Payload::Connections(c) => {
                    self.process_connections(c, addr);
                }
                Payload::AccountUpdate(a) => {
                    self.process_account_update(a);
                }
                Payload::RequestAccountUpdate(a) => {
                    self.process_request_account_update(a, addr, packet_buffer);
                }
                Payload::DhtUpdate(u) => {
                    self.process_dht_update(u, addr, packet_buffer);
                }
                Payload::Repair(r) => {
                    self.process_repair(r, addr, packet_buffer);
                }
            }
        }
    }

    fn process_repair(&mut self, repair: Repair, addr: SocketAddr, packet_buffer: &mut [u8]) {
        match repair {
            Repair::Init(account_id) => {
                let peers_to_repair = self.accounts.repair_init(&account_id, &self.peer_id());
                let head = match self.accounts.current_file_tree_hash(&account_id){
                    Some(h) => h,
                    None => {
                        error!("[{}] Failed to send repair query", self.log_id());
                        error!("Could not load current head");
                        return;
                    }
                };
                for peer in peers_to_repair {
                    if let Some(addr) = self.peer_ids.get_address(&peer) {
                        let request = Repair::MissingShardsQuery((account_id.clone(), head.clone()));
                        self.send(Payload::Repair(request), addr, packet_buffer);
                    } else {
                        error!("[{}] Failed to send repair query", self.log_id());
                        error!("Could not find peer addr.  Skipping packet.");
                    }
                }
            }
            Repair::StatusQuery() => {}
            Repair::StatusResponse() => {}
            Repair::MissingShardsQuery((account_id, head_hash)) => {
                let missing_shards = self.accounts.all_missing_shards(&head_hash, &account_id);
                let response = Repair::MissingShardsResponse((account_id.clone(), missing_shards));
                self.send(Payload::Repair(response), addr, packet_buffer);
            }
            Repair::MissingShardsResponse((account_id, shard_hashes)) => {
                self.accounts.repair(&account_id, shard_hashes);
            }
            Repair::NewShardsAvailable((account_id, uploading_peer, shards)) => {
                self.accounts.new_repaired_shards(&account_id, shards, uploading_peer);
            }
        }
    }

    fn process_dht_update(&mut self, update: DhtUpdate, addr: SocketAddr, packet_buffer: &mut [u8]) {
        match update {
            DhtUpdate::Query(peer_id) => {
                let response = DhtUpdate::Response(self.peer_ids.get_n_closest(10, &peer_id));
                let payload = Payload::DhtUpdate(response);
                self.send(payload, addr, packet_buffer);
            }
            DhtUpdate::Response(peer_id_vec) => {
                for pid in peer_id_vec {
                    self.peer_ids.set(pid);
                }
            }
        }
    }

    /// Use pong for uptime calculation
    fn process_pong(&mut self, addr: SocketAddr) {
        if let Some(peer_id) = self.peer_ids.get_peer_id_by_addr(&addr) {
            self.stats.set_acknowledged(&peer_id);
        }
    }

    fn process_peer_addr(&mut self, peer_addr: PeerAddr) {
        if let Some(addr) = self.peer_ids.get_address(&peer_addr.peer_id) {
            if addr == peer_addr.addr {
                // already have this peer id info
                return;
            }
        }
        let peer_id_msg = format!(
            "PeerNum: {}, Addr: {}",
            &peer_addr.peer_id[0..4].to_string(),
            &peer_addr.addr
        );
        info!("[{}] Updating peer connection info.\n{}", self.log_id(), peer_id_msg);
        self.peer_ids.set(peer_addr);
        self.next_reconnect_time = Instant::now(); // update peer connections asap
    }

    fn process_account_update(&mut self, update: AccountUpdate) {
        // Only updates config if account already exists.
        // We don't want to allow new accounts remotely (yet?)
        self.accounts.update_config(update);
    }

    fn process_request_account_update(
        &mut self,
        request: RequestAccountUpdate,
        addr: SocketAddr,
        packet_buffer: &mut [u8],
    ) {
        if let Some(mut account_update) = self.accounts.create_account_update(&request.account) {
            self.accounts.sign(&mut account_update);
            let payload = Payload::AccountUpdate(account_update);
            self.send(payload, addr, packet_buffer);
        }
    }

    fn process_save_chunk(&mut self, chunk: SaveChunk) {
        self.congestion.decrement(chunk.sender_peer_id.clone());
        self.accounts.save_chunk(chunk);
    }

    /// Try to forward packet to next peer
    fn process_relay(&mut self, relay_payload: Relay, packet_buffer: &mut [u8]) {
        if let Ok(payload) = Payload::decode(&relay_payload.payload[..]) {
            if let Some(addr) = self.peer_ids.get_address(&relay_payload.peer_id) {
                trace!("[{}] Forwarding packet to {}", self.log_id(), relay_payload.peer_id);
                trace!("Payload type: {}", payload_to_str(&payload));
                self.send(payload, addr, packet_buffer);
            } else {
                error!("[{}] Relaying packet failed.", self.log_id());
                error!("Could not find peer addr.  Ignoring packet.");
            }
        } else {
            error!("[{}] Relay packet decoding error.  Ignoring packet.", self.log_id());
        }
    }

    /// Clean local fs of old shards
    fn process_clean(&mut self, clean: Clean, packet_buffer: &mut [u8]) {
        if !self.accounts.verify_update_nonce(&clean) {
            error!("[{}] Failed to verify clean payload.  Not cleaning", self.log_id());
            error!("Payload: {:?}", clean);
            return;
        }
        info!("[{}] Cleaning unecessary shards", self.log_id());
        self.accounts.clean_peers_shards(&clean.account, &self.peer_id());
        if clean.init {
            self.clean_all(clean.account.clone(), packet_buffer);
        }
    }

    /// Send clean command to all peers except self
    pub fn clean_all(&mut self, account: String, packet_buffer: &mut [u8]) {
        let mut clean = Clean {
            init: false,
            account,
            signature: Vec::new(),
            nonce: 0,
        };
        self.accounts.sign(&mut clean);
        for (peer_id, peer) in self.peer_ids.clone().iter() {
            if *peer_id == self.peer_id() {
                continue;
            }
            self.send(Payload::Clean(clean.clone()), peer.addr, packet_buffer);
        }
    }

    /// Save list of each peer's connections for relaying purposes
    pub fn process_connections(&mut self, connections: Connections, addr: SocketAddr) {
        let maybe_peer_id = self.peer_ids.get_peer_id_by_addr(&addr);
        if let Some(peer_id) = maybe_peer_id {
            self.peer_connections.insert(peer_id, (10, connections.peer_nums));
        } else {
            warn!("[{}] Adding relay connection failed.", self.log_id());
            warn!("Could not find relay peer by address {:?}", addr);
        }
    }

    /// Verification for all peers in an account
    pub fn process_verify_overall(&mut self, verify_type: VerifyOverall, addr: SocketAddr, packet_buffer: &mut [u8]) {
        match verify_type {
            VerifyOverall::Init(account_key) => {
                self.verify_reset(&account_key);
                let a_str = account_key[0..4].to_string();
                if self.accounts.is_staging(&account_key) {
                    info!(
                        "[{}] Got verification init while staging for account {}",
                        self.log_id(),
                        a_str
                    );
                    info!("Verification will begin once staging is done.");
                    return;
                }
                if self.verify_retry(account_key.clone(), packet_buffer) {
                    info!("[{}] Verification process started for account {}", self.log_id(), a_str);
                } else {
                    let status = VerifyOverall::StatusFailed(account_key.clone());
                    self.send(Payload::VerifyOverall(status), addr, packet_buffer);
                }
            }
            VerifyOverall::StatusRequest(account_key) => {
                let stats = self.accounts.verify_stats(&account_key);
                let payload = VerifyOverall::StatusTransfering(stats);
                self.send(Payload::VerifyOverall(payload), addr, packet_buffer);
                if !self.accounts.is_staging(&account_key) {
                    // Send verify requests to peers.  New verification status info will be
                    // available next StatusRequest from CLI.
                    // If we are staging then verification retries will be done automatically.
                    self.verify_retry(account_key, packet_buffer);
                }
                // TODO never send fail?
            }
            _ => {
                warn!("[{}] Got Verify payload that a peer can't handle.", self.log_id());
            }
        }
    }

    /// Verify each peer has all the shards it should
    pub fn process_verify_peer(&mut self, verify_type: VerifyPeer, packet_buffer: &mut [u8]) {
        match verify_type {
            VerifyPeer::Request(requester_peer_id, account_id, hash) => {
                let success = self.accounts.verify_percent(&account_id, &self.peer_id(), hash.clone());
                let verify_response = VerifyPeer::Status(self.peer_id(), account_id, hash, success);
                if let Some(addr) = self.peer_ids.get_address(&requester_peer_id) {
                    self.send(Payload::VerifyPeer(verify_response), addr, packet_buffer);
                } else {
                    error!(
                        "[{}] Send verification request failed. Could not find peer addr",
                        self.log_id()
                    );
                    error!("Ignoring packet.");
                }
            }
            VerifyPeer::Status(sender_peer_id, account_key, hash, success) => {
                self.accounts
                    .peer_verification(&account_key, sender_peer_id.clone(), &hash, success);
                let sendnum = sender_peer_id[0..4].to_string();
                debug!(
                    "[{}] Verification from peer {}: {}/{}",
                    self.log_id(),
                    sendnum,
                    success.0,
                    success.1
                );
                let stats = self.accounts.verify_stats(&account_key);
                let ver = stats.verified_chunks;
                let tot = stats.total_chunks;
                if ver > 0 && ver == tot {
                    let act = account_key[0..4].to_string();
                    info!("[{}] All peers verified for account {}", self.log_id(), act);
                }
            }
        }
    }

    /// Reset verification to initial state
    ///
    /// All previous verification status is removed
    fn verify_reset(&mut self, account_key: &String) {
        self.accounts.verify_reset(account_key);
    }

    /// Begin/retry shard verification process
    ///
    /// Send verification requests to all peers of this account.
    /// Returns true if verification has started.
    /// All previous verification status is not removed.
    fn verify_retry(&mut self, account_key: String, packet_buffer: &mut [u8]) -> bool {
        let (head_hash, peers_to_verify) = self.accounts.verify_retry(&account_key, self.peer_id());
        if head_hash == String::new() {
            warn!("[{}] Failed to start verification.", self.log_id());
            warn!("Account: {}", account_key);
            return false;
        }
        let mut success = true;
        for peer in peers_to_verify {
            if let Some(addr) = self.peer_ids.get_address(&peer) {
                let request = VerifyPeer::Request(self.peer_id(), account_key.clone(), head_hash.clone());
                self.send(Payload::VerifyPeer(request), addr, packet_buffer);
            } else {
                error!("[{}] Failed to send verification init", self.log_id());
                error!("Could not find peer addr.  Skipping packet.");
                success = false;
            }
        }
        success
    }

    /// Have all peers returned successful verification
    pub fn all_verified(&self, account_key: &str) -> bool {
        let stats = self.accounts.verify_stats(account_key);
        let ver = stats.verified_chunks;
        let tot = stats.total_chunks;
        if ver > 0 && ver == tot {
            return true;
        }
        false
    }

    /// Peer is asking for a chunk of data.  Send it if peer has it
    fn process_request_chunk(&mut self, request: RequestChunk, packet_buffer: &mut [u8]) {
        let addr = match self.peer_ids.get_address(&request.requester_peer_id) {
            Some(a) => a,
            None => {
                error!("[{}] Failed to process chunk request", self.log_id());
                error!("Could not find peer addr.  Ignoring packet.");
                return;
            }
        };
        let mut data = arrayvec::ArrayVec::from([0_u8; crate::tune::CHUNK_SIZE]);
        let (chunk_size, shard_size) =
            self.accounts
                .get_chunk(&request.account, &request.hash, request.chunk_idx, &mut data);
        if chunk_size > 0 {
            let save_chunk = SaveChunk {
                sender_peer_id: self.peer_id(),
                account: request.account,
                hash: request.hash,
                shard_size,
                chunk_idx: request.chunk_idx,
                data,
            };
            self.send(Payload::SaveChunk(save_chunk), addr, packet_buffer);
        } else {
            warn!("[{}] Got request for chunk I don't have.", self.log_id());
            warn!("Request: {:?}\nFrom: {:?}", request, addr);
            //TODO don't attempt repair right away because another peer may have the shard
            //warn!("Attempting repair");
            //self.accounts.repair(&request.account, &request.hash);
        }
    }

    /// Begins the upload process
    ///
    /// Staging is done in parallel thread.  When that is finished notifications will be sent to
    /// all peers.
    pub fn process_upload(&mut self, upload: Upload) {
        if !self.accounts.verify_update_nonce(&upload) {
            error!("[{}] Failed to verify upload payload.  Not uploading", self.log_id());
            error!("Payload: {:?}", upload);
            return;
        }
        info!("[{}] Got upload command.  Beginning staging.", self.log_id());
        self.accounts.begin_staging(&upload.account, self.peer_id());
        self.verify_reset(&upload.account);
    }

    pub fn process_download(&mut self, download: Download, addr: SocketAddr, packet_buffer: &mut [u8]) {
        match download {
            Download::Init(account, partial_folder) => {
                info!("[{}] Beginning download", self.log_id());
                self.accounts.begin_download(&account, &partial_folder);
            }
            Download::RequestStatus(account) => {
                let status = self.accounts.download_status(&account);
                self.send(Payload::Download(status), addr, packet_buffer);
            }
            _ => {}
        }
    }

    /// Try to send quic packet to a peer
    ///
    /// If there is no direct connection we will try to use a relay
    fn send(&mut self, pay: Payload, addr: SocketAddr, packet_buffer: &mut [u8]) {
        debug!(
            "[{}] Send payload {} to peer {}",
            self.log_id(),
            payload_to_str(&pay),
            addr
        );
        if self.net.is_established(addr) {
            let size = match pay.encode_into(packet_buffer) {
                Ok(s) => s,
                Err(e) => {
                    error!("Failed trying to encode payload.  Skipping it.");
                    error!("Payload: {:?}\nError:{:?}", pay, e);
                    return;
                }
            };
            self.net.send_quic_packet(&packet_buffer[0..size], addr);
            return;
        }
        if let Some(peer_id) = self.peer_ids.get_peer_id_by_addr(&addr) {
            if let Some(addr) = self.find_relay(&peer_id) {
                let mut arr = arrayvec::ArrayVec::from([0_u8; crate::tune::PACKET_BUFFER_LEN]);
                let size = pay.encode_into(&mut arr).unwrap();
                arr.truncate(size);
                let relay_payload = Payload::Relay(Relay { peer_id, payload: arr });
                let size = relay_payload.encode_into(packet_buffer).unwrap();
                self.net.send_quic_packet(&packet_buffer[0..size], addr);
            }
        }
    }

    fn find_relay(&self, peer_id: &str) -> Option<SocketAddr> {
        for (relay_peer_id, (_, peers)) in self.peer_connections.iter() {
            for p in peers.iter() {
                if *p != peer_id {
                    continue;
                }
                if let Some(addr) = self.peer_ids.get_address(relay_peer_id) {
                    if self.net.is_established(addr) {
                        return Some(addr);
                    }
                }
            }
        }
        None
    }

    /// Try to receive any network packet
    fn recv(&mut self, packet_buffer: &mut [u8], now: &Instant) -> Option<(Payload, SocketAddr)> {
        let (len, addr) = self.net.recv_any_quic_packet(packet_buffer);
        if len > 0 {
            if let Ok(payload) = Payload::decode(&packet_buffer[0..len]) {
                return Some((payload, addr));
            } else {
                error!("[{}] Quic packet decoding error.  Ignoring packet.", self.log_id());
                return None;
            }
        }

        // only read from broadcast socket seldomly because it has very low data rate
        if self.next_broadcast_read_time > *now {
            return None;
        }
        debug!("[{}] Broadcast read ", self.log_id());
        let (len, addr) = self.net.recv_insecure(packet_buffer);
        if len > 0 {
            if let Ok(payload) = Payload::decode(&packet_buffer[0..len]) {
                return Some((payload, addr));
            } else {
                error!("[{}] Insecure packet decoding error.  Ignoring packet.", self.log_id());
                return None;
            }
        }
        self.next_broadcast_read_time = *now + Duration::new(1, 0);
        return None;
    }

    fn add_account(&mut self, account: String) {
        let account_path = Path::new(&self.sync_path).join(".sib").join(account.to_string());
        self.accounts.add_account(&account_path);
    }

    fn add_master_account(&mut self, account: String, pwd: &str) {
        self.add_account(account.clone());
        self.accounts.set_master_key(&account, pwd);
    }

    fn remove_account(&mut self, account: String) {
        self.accounts.remove_account(account);
    }

    /// Search .sib folder and load all accounts
    fn load_accounts(&mut self) {
        let sib_path = Path::new(&self.sync_path).join(".sib");
        let account_dirs: Vec<PathBuf> = std::fs::read_dir(sib_path)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|x| x.path().is_dir())
            .map(|x| x.path())
            .collect();
        info!("[{}] Found {} accounts:", self.log_id(), account_dirs.len());
        for account_path in account_dirs {
            let account_key = account_path.file_name().unwrap().to_string_lossy();
            info!("[{}] AccountId: {}", self.log_id(), account_key);
            self.accounts.load(&account_path);
        }
    }

    fn load_key(sync_path: &Path) -> Crypto {
        let sib_path = Path::new(&sync_path).join(".sib");
        let seed_path = Path::new(&sib_path).join("seed.json");
        if !seed_path.exists() {
            panic!("Trying to load peer key, but can't find ./sib/seed.json");
        }
        Crypto::load(&sib_path)
    }

    fn save_key(&self) {
        let sib_path = Path::new(&self.sync_path).join(".sib");
        self.key.save(&sib_path);
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.accounts.save();
        let peer_id_path = Path::new(&self.sync_path).join(".sib/peers.json");
        self.peer_ids.save(&peer_id_path);
        self.stats.save(&self.sync_path);
        self.save_key();
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::dht::*;
    use crate::swarm::*;
    use crate::tune::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

    /// Default testing accounts
    fn accnt(pwd: &str) -> String {
        Crypto::new(&pwd).pub_hex()
    }

    fn upload_helper(peer: &mut Peer, account: &AccountId) {
        peer.accounts.begin_staging(&account, peer.peer_id());
    }

    #[test]
    fn transfer_two_accounts() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_transfer_two_accounts", 3);
        swarm.cycle(3);
        let account_key = Crypto::new("password12345");
        let account_id = account_key.pub_hex();
        swarm.peers[0].add_master_account(account_id.clone(), &String::from("password12345"));
        swarm.peers[1].add_master_account(account_id.clone(), &String::from("password12345"));
        swarm.peers[2].add_master_account(account_id.clone(), &String::from("password12345"));
        for p in 0..3 {
            let account_path = Path::new(&std::env::current_dir().unwrap())
                .join("test_peer_transfer_two_accounts")
                .join(String::from("sync") + &p.to_string())
                .join(".sib")
                .join(account_id.clone());
            swarm.peers[p].accounts.add_peer(
                &account_path,
                account_id.clone(),
                Crypto::new("0").pub_hex(),
                "11000000",
            );
            swarm.peers[p].accounts.add_peer(
                &account_path,
                account_id.clone(),
                Crypto::new("1").pub_hex(),
                "00111100",
            );
            swarm.peers[p].accounts.add_peer(
                &account_path,
                account_id.clone(),
                Crypto::new("2").pub_hex(),
                "00001111",
            );
        }
        swarm.cycle(3);

        write("./test_peer_transfer_two_accounts/sync0/test.txt", random_string(0.1))?;
        upload_helper(&mut swarm.peers[0], &account_id.clone());
        swarm.cycle_until_verify(account_id.clone());
        assert!(swarm.peers[0].all_verified(&account_id.clone()));

        Ok(())
    }

    #[test]
    fn add_remove_account() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_add_remove_account", 2);
        swarm.cycle(3);
        swarm.peers[0].remove_account(accnt("hunter2"));
        swarm.cycle(3);
        swarm.peers[0].add_account(accnt("1"));
        swarm.cycle(3);

        Ok(())
    }

    #[test]
    fn relay() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_relay", 3);
        let large_string = random_string(1.0);
        write("./test_peer_relay/sync0/test.txt", large_string)?;

        // give peers 0,2 wrong address to eachother.  They will try to communicate through peer 1
        let dht_val = DhtVal {
            addr: addr("127.0.0.1:1000"),
            last_contact: None,
            in_account: true,
        };
        swarm.peers[0]
            .peer_ids
            .insert_val(Crypto::new(&String::from("2")).pub_hex(), dht_val.clone());
        swarm.peers[2]
            .peer_ids
            .insert_val(Crypto::new(&String::from("0")).pub_hex(), dht_val);

        // give time to make connections and share connection data
        std::thread::sleep(std::time::Duration::from_secs(10));
        swarm.cycle(10);
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[2]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare("./test_peer_relay/sync0", "./test_peer_relay/sync2");
        Ok(())
    }

    #[test]
    fn clean() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_clean", 8);
        write("./test_peer_clean/sync0/test.txt", random_string(0.1))?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[2]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        swarm.peers[0].clean_all(accnt("hunter2"), &mut packet_buffer);
        swarm.cycle(10);
        Ok(())
    }

    #[test]
    fn verify() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_verify", 8);
        write("./test_peer_verify/sync0/test.txt", random_string(0.1))?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let account_id = Crypto::new("hunter2").pub_hex();
        assert!(swarm.peers[0].all_verified(&account_id));
        Ok(())
    }

    #[test]
    fn repair() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_repair", 8);
        write("./test_peer_repair/sync0/test.txt", random_string(0.1))?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let account_id = Crypto::new("hunter2").pub_hex();
        assert!(swarm.peers[0].all_verified(&account_id));
        Ok(())
    }

    #[test]
    fn transfer_many_peers() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_transfer_many_peers", 8);
        write("./test_peer_transfer_many_peers/sync0/test.txt", random_string(1.0))?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[2]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare(
            "./test_peer_transfer_many_peers/sync0",
            "./test_peer_transfer_many_peers/sync2",
        );
        Ok(())
    }

    #[test]
    fn transfer_three_peers() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_transfer_three_peers", 3);
        let large_string = random_string(1.0);
        write("./test_peer_transfer_three_peers/sync0/test.txt", large_string)?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[2]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare(
            "./test_peer_transfer_three_peers/sync0",
            "./test_peer_transfer_three_peers/sync2",
        );
        Ok(())
    }

    #[test]
    fn transfer_several_files() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_transfer_several_files", 2);
        let large_string = random_string(1.0);
        write("./test_peer_transfer_several_files/sync0/test0.txt", &large_string)?;
        write("./test_peer_transfer_several_files/sync0/test1.txt", &large_string)?;
        write("./test_peer_transfer_several_files/sync0/test2.txt", large_string)?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[1]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare(
            "./test_peer_transfer_several_files/sync0",
            "./test_peer_transfer_several_files/sync1",
        );
        Ok(())
    }

    #[test]
    fn transfer_a_lot_of_files() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("transfer_a_lot_of_files", 2);
        for i in 0..310 {
            let fname = String::from("./transfer_a_lot_of_files/sync0/test") + &i.to_string() + ".txt";
            write_random_file(fname, 0.1);
        }
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[1]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare("./transfer_a_lot_of_files/sync0", "./transfer_a_lot_of_files/sync1");
        Ok(())
    }

    #[test]
    fn transfer_small_file() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_transfer_small_file", 2);
        let small_string = random_string(0.1); // 0.1KB
        write("./test_peer_transfer_small_file/sync0/test.txt", &small_string)?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[1]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare(
            "./test_peer_transfer_small_file/sync0",
            "./test_peer_transfer_small_file/sync1",
        );
        Ok(())
    }

    #[test]
    fn two_upload_downloads() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_two_upload_downloads", 2);
        for i in 0..2 {
            let small_string = random_string(0.1); // 0.1KB
            let filename = String::from("./test_peer_two_upload_downloads/sync0/test") + &i.to_string() + ".txt";
            write(filename, &small_string)?;
            upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
            swarm.cycle_until_verify(accnt("hunter2"));
            let partial_folder = String::new();
            swarm.peers[1]
                .accounts
                .begin_download(&accnt("hunter2"), &partial_folder);
            swarm.cycle_until_download();
        }
        tree_compare(
            "./test_peer_two_upload_downloads/sync0",
            "./test_peer_two_upload_downloads/sync1",
        );
        Ok(())
    }

    #[test]
    fn transfer_large_file() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_transfer_large_file", 2);
        let large_string = random_string(1000.0); // 1MB
        write("./test_peer_transfer_large_file/sync0/test.txt", large_string)?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[1]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        tree_compare(
            "./test_peer_transfer_large_file/sync0",
            "./test_peer_transfer_large_file/sync1",
        );
        Ok(())
    }

    #[test]
    fn send_receive_payload() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_send_receive_payload", 2);
        let addr = swarm.peers[0].peer_ids.get_address(&swarm.peers[1].peer_id()).unwrap();
        let pay_out = Payload::Ping;
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        swarm.peers[0].send(pay_out.clone(), addr, &mut packet_buffer);
        swarm.cycle(6);
        Ok(())
    }

    #[test]
    fn ping_pong() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_ping_pong", 2);
        let pay = Payload::Ping;
        let addr = swarm.peers[1].peer_ids.get_address(&swarm.peers[1].peer_id()).unwrap();
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        swarm.peers[0].send(pay, addr, &mut packet_buffer);
        swarm.cycle(1);
        // not really sure how to verify, but last time I tried it worked...
        Ok(())
    }

    // Ensure we stop requesting chunks if there are too manny pending requests
    #[test]
    #[ignore]
    fn congestion() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_congestion", 2);
        let large_string = random_string(10000.0); // 10MB, at 500B per request that is 200 requests
        write("./test_peer_congestion/sync0/test.txt", large_string)?;
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));
        let partial_folder = String::new();
        swarm.peers[1]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle(5); // let first chunk of all shards transfer
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        for _ in 0..50 {
            swarm.peers[1].cycle(&mut packet_buffer);
        }
        let first_in_flight_packets = {
            let (_, val) = swarm.peers[1]
                .congestion
                .in_flight_chunk_requests
                .iter()
                .next()
                .unwrap();
            *val
        };
        swarm.peers[1].cycle(&mut packet_buffer);
        let (_, second_in_flight_packets) = swarm.peers[1]
            .congestion
            .in_flight_chunk_requests
            .iter()
            .next()
            .unwrap();
        assert!(*second_in_flight_packets > 10);
        assert!(*second_in_flight_packets == first_in_flight_packets);
        swarm.cycle_until_download();
        tree_compare("./test_peer_congestion/sync0", "./test_peer_congestion/sync1");
        Ok(())
    }

    // 1. two folders exist
    // 1. partial_folder only selects one
    //    - ensure we only checkout one file
    // 1. do subsequent upload (should be partial)
    // 1. do a full download
    //    - ensure both files are back
    #[test]
    fn partial_folder() -> Result<(), Box<dyn Error>> {
        init_logger();
        let mut swarm = Swarm::new("test_peer_download_partial", 2);
        let path0 = Path::new("./test_peer_download_partial/sync0/folder0/test0.txt");
        let path1 = Path::new("./test_peer_download_partial/sync0/folder1/test1.txt");
        write_random_file(path0, 10.0);
        write_random_file(path1, 10.0);
        upload_helper(&mut swarm.peers[0], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));

        // partial download of folder0
        let partial_folder = String::from("folder0");
        swarm.peers[1]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        let download_path0 = PathBuf::from("./test_peer_download_partial/sync1/folder0/test0.txt");
        let download_path1 = PathBuf::from("./test_peer_download_partial/sync1/folder1/test1.txt");
        assert!(download_path0.exists());
        assert!(!download_path1.exists());

        // partial upload of folder0
        write_random_file(download_path0, 10.0);
        upload_helper(&mut swarm.peers[1], &accnt("hunter2"));
        swarm.cycle_until_verify(accnt("hunter2"));

        // full download
        remove_file(path0).unwrap();
        remove_file(path1).unwrap();
        let partial_folder = String::from("");
        swarm.peers[0]
            .accounts
            .begin_download(&accnt("hunter2"), &partial_folder);
        swarm.cycle_until_download();
        assert!(path0.exists());
        assert!(path1.exists()); // make sure this file still exists
        Ok(())
    }
}
