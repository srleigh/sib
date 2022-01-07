use crate::account::account_config::AccountConfig;
use crate::crypto::Crypto;
use crate::tune::{CHUNK_SIZE, PACKET_BUFFER_LEN};
use crate::util::{AccountId, PeerId, ShardHash};
use arrayvec::ArrayVec;
use log::warn;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;

/// Allows payloads to be signed and verified
// TODO this could likely be a proc_macro
pub trait Signed {
    /// Message to sign as bytes
    ///
    /// If signature is part of the message then should probably set
    /// signature to empty so we don't sign a different signature.
    fn msg(&self) -> Vec<u8>;

    /// Get signature
    fn sig(&self) -> &[u8];

    /// Set signature
    fn set_sig(&mut self, sig: Vec<u8>);

    /// Get nonce for this payload
    fn nonce(&self) -> u64;

    /// Set nonce
    fn set_nonce(&mut self, nonce: u64);

    /// Account must be public key in hex format
    fn account(&self) -> String;

    /// Sign a payload msg with given key
    ///
    /// Sets payload signature
    fn sign(&mut self, crypto: &Crypto) {
        let msg = self.msg();
        assert_eq!(self.account(), crypto.pub_hex());
        let sig = crypto.sign(&msg[..]);
        self.set_sig(sig);
    }

    /// Verify signature and nonce
    ///
    /// Given nonce will be compared with nonce in message to ensure only new messages are
    /// accepted.  Once verified the nonce from this message should be saved as the new nonce
    /// for the account.
    fn verify(&self, last_nonce: u64) -> bool {
        if self.nonce() <= last_nonce {
            warn!("Payload nonce failure.");
            warn!("Message nonce: {}, account nonce: {}", self.nonce(), last_nonce);
            //return false;  // TODO enable when nonces are robust
        }
        let pub_key = data_encoding::BASE32_NOPAD
            .decode(&self.account().as_bytes())
            .expect("Failed to extract public key from account number");
        let msg = self.msg();
        let sig_bytes = self.sig();
        Crypto::verify(&pub_key, &msg, sig_bytes)
    }
}

/// These are all the messages peers can send to eachother
// TODO which of these payloads should be signed?
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum Payload {
    None,
    Ping,
    Pong,
    Exit,
    Upload(Upload),               // Signed
    Download(Download),           // Should be signed
    VerifyPeer(VerifyPeer),       // Should be signed?
    VerifyOverall(VerifyOverall), // Should be signed
    Clean(Clean),                 // Signed
    PeerAddr(PeerAddr),
    SaveChunk(SaveChunk),
    RequestChunk(RequestChunk),
    Head(Head), // Signed
    Relay(Relay),
    Connections(Connections),
    AccountUpdate(AccountUpdate), // Signed
    RequestAccountUpdate(RequestAccountUpdate),
    DhtUpdate(DhtUpdate),
    Repair(Repair),
}

pub fn payload_to_str(payload: &Payload) -> String {
    match payload {
        Payload::None => String::from("None"),
        Payload::Ping => String::from("Ping"),
        Payload::Pong => String::from("Pong"),
        Payload::Exit => String::from("Exit"),
        Payload::Upload(_) => String::from("Upload"),
        Payload::Download(_) => String::from("Download"),
        Payload::VerifyPeer(_) => String::from("VerifyPeer"),
        Payload::VerifyOverall(_) => String::from("VerifyOverall"),
        Payload::Clean(_) => String::from("Clean"),
        Payload::PeerAddr(_) => String::from("PeerAddr"),
        Payload::SaveChunk(_) => String::from("SaveChunk"),
        Payload::RequestChunk(_) => String::from("RequestChunk"),
        Payload::Head(_) => String::from("Head"),
        Payload::Relay(_) => String::from("Relay"),
        Payload::Connections(_) => String::from("Connections"),
        Payload::AccountUpdate(_) => String::from("AccountUpdate"),
        Payload::RequestAccountUpdate(_) => String::from("RequestAccountUpdate"),
        Payload::DhtUpdate(_) => String::from("DhtUpdate"),
        Payload::Repair(_) => String::from("Repair"),
    }
}

/// Tell peer to begin upload for an account
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Upload {
    pub account: AccountId,
    pub signature: Vec<u8>,
    pub nonce: u64,
}

impl Signed for Upload {
    fn msg(&self) -> Vec<u8> {
        let mut my_clone = self.clone();
        my_clone.signature.clear();
        let msg = bincode::serialize(&my_clone).unwrap();
        msg
    }

    fn set_sig(&mut self, sig: Vec<u8>) {
        self.signature = sig;
    }

    fn sig(&self) -> &[u8] {
        &self.signature[..]
    }

    fn nonce(&self) -> u64 {
        self.nonce
    }

    fn set_nonce(&mut self, nonce: u64) {
        self.nonce = nonce;
    }

    fn account(&self) -> String {
        self.account.clone()
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum DhtUpdate {
    /// Ask for nearest keys
    Query(PeerId),
    /// List of PeerAddrs nearest to given one
    Response(Vec<PeerAddr>),
}

/// - RepairInit: Sent by CLI to start repair process
/// - RepairStatusQuery: Sent by CLI to ask for status of repair process
/// - RepairStatusResponse: Sent by peer to update CLI on status of the repair
/// - RepairMissingShardsQuery: Ask all peers for any missing shards
/// - RepairMissingShardsResponse: List of all missing shards
/// - RepairNewShardsAvailable: List of newly recovered shards available for peer to download
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum Repair {
    Init(AccountId),
    StatusQuery(),
    StatusResponse(),
    MissingShardsQuery((AccountId, ShardHash)),
    MissingShardsResponse((AccountId, Vec<ShardHash>)),
    NewShardsAvailable((AccountId, PeerId, Vec<ShardHash>)),
}

/// Request account configuration
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct RequestAccountUpdate {
    pub account: AccountId,
}

/// New configuration for an account
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct AccountUpdate {
    pub account: AccountId,
    pub config: AccountConfig,
    pub signature: Vec<u8>,
    pub nonce: u64,
}

impl Signed for AccountUpdate {
    fn msg(&self) -> Vec<u8> {
        let mut my_clone = self.clone();
        my_clone.signature.clear();
        let msg = bincode::serialize(&my_clone).unwrap();
        msg
    }

    fn set_sig(&mut self, sig: Vec<u8>) {
        self.signature = sig;
    }

    fn sig(&self) -> &[u8] {
        &self.signature[..]
    }

    fn nonce(&self) -> u64 {
        self.nonce
    }

    fn set_nonce(&mut self, nonce: u64) {
        self.nonce = nonce;
    }

    fn account(&self) -> String {
        self.account.clone()
    }
}

/// List of peers we are connected with
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Connections {
    pub peer_nums: Vec<String>,
}

/// Relay message to another peer
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Relay {
    pub peer_id: PeerId,
    pub payload: ArrayVec<[u8; PACKET_BUFFER_LEN]>,
}

/// Command to remove all shards of an account not belonging to head
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Clean {
    pub init: bool,
    pub account: AccountId,
    pub signature: Vec<u8>,
    pub nonce: u64,
}

impl Signed for Clean {
    fn msg(&self) -> Vec<u8> {
        let mut my_clone = self.clone();
        my_clone.signature.clear();
        let msg = bincode::serialize(&my_clone).unwrap();
        msg
    }

    fn set_sig(&mut self, sig: Vec<u8>) {
        self.signature = sig;
    }

    fn sig(&self) -> &[u8] {
        &self.signature[..]
    }

    fn nonce(&self) -> u64 {
        self.nonce
    }

    fn set_nonce(&mut self, nonce: u64) {
        self.nonce = nonce;
    }

    fn account(&self) -> String {
        self.account.clone()
    }
}

/// Upload new head file to peer
///
/// Peers will start requesting file tree and any containing
/// shards they shall store
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct Head {
    pub account: String,
    pub file_tree_hash: ShardHash,
    pub file_tree_size: u64,
    // Which peer uploaded this head initially
    pub uploading_peer: String,
    // What percent of a full upload is this. Full upload is value 10000.
    pub partial_centi_percent: u16,
    pub signature: Vec<u8>,
    pub nonce: u64,
}

impl Signed for Head {
    fn msg(&self) -> Vec<u8> {
        let mut my_clone = self.clone();
        my_clone.signature.clear();
        let msg = bincode::serialize(&my_clone).unwrap();
        msg
    }

    fn set_sig(&mut self, sig: Vec<u8>) {
        self.signature = sig;
    }

    fn sig(&self) -> &[u8] {
        &self.signature[..]
    }

    fn nonce(&self) -> u64 {
        self.nonce
    }

    fn set_nonce(&mut self, nonce: u64) {
        self.nonce = nonce;
    }

    fn account(&self) -> String {
        self.account.clone()
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct PeerAddr {
    pub peer_id: PeerId,
    pub addr: SocketAddr,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum Download {
    /// Start downloading this account.
    /// String is folder for partial checkout, or empty for full checkout.
    Init(AccountId, String),
    /// CLI requests status of download
    RequestStatus(AccountId),
    StatusNotStarted,
    /// (chunks verified, total chunks)
    StatusDownloading(i64, i64),
    /// (bytes checked out, total bytes)
    StatusCheckout(i64, i64),
    StatusDone,
    StatusFailed,
}

/// Verify shards for one peer
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum VerifyPeer {
    /// Request a peer to verify local shards
    /// PeerId:     Requester peer_id
    /// AccountId:  Account to verify
    /// ShardHash:   Head hash to verify
    Request(PeerId, AccountId, ShardHash),
    /// Respond to a request whether local shards have been verified or not
    /// PeerId:     Sender peer_id
    /// AccountId:  Account to verify
    /// ShardHash:   Head hash that was verified
    /// (i64, i64):  (Number of chunks verified, Total number of chunks)
    Status(PeerId, AccountId, ShardHash, (i64, i64)),
}

/// Overall verification for all peers in an account
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub enum VerifyOverall {
    /// Start verification process
    /// Normally sent from CLI to local peer
    Init(AccountId),
    /// Request overall verification status
    StatusRequest(AccountId),
    /// Sent back to CLI if verification is still in progress
    StatusTransfering(VerifyOverallStatusTransfering),
    StatusFailed(AccountId),
    StatusNotStarted(AccountId),
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct VerifyOverallStatusTransfering {
    pub account: AccountId,
    pub verified_chunks: i64,
    pub total_chunks: i64,
    pub peer_stats: HashMap<PeerId, i16>, // Percentage stored for each peer
    // Percentage of each shard stored (highest percentage if multiple peers store it)
    pub shard_stats: Vec<i16>,
}

impl VerifyOverallStatusTransfering {
    /// Status to return when insufficient data is available to calculate
    pub fn insufficient_data(account: AccountId) -> VerifyOverallStatusTransfering {
        VerifyOverallStatusTransfering {
            account,
            verified_chunks: 0,
            total_chunks: -1,
            peer_stats: HashMap::new(),
            shard_stats: Vec::new(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct SaveChunk {
    pub sender_peer_id: PeerId, // used for congestion control
    pub account: String,
    pub hash: ShardHash,
    pub shard_size: u64,
    pub chunk_idx: u64,
    pub data: ArrayVec<[u8; CHUNK_SIZE]>,
    //pub data: Vec<u8>, // serde can't do arrays??
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Clone)]
pub struct RequestChunk {
    pub account: String,
    pub requester_peer_id: PeerId,
    pub hash: ShardHash,
    pub chunk_idx: u64,
}

impl RequestChunk {
    pub fn new(account: String, requester_peer_id: PeerId, hash: ShardHash, chunk_idx: u64) -> RequestChunk {
        RequestChunk {
            account,
            requester_peer_id,
            hash,
            chunk_idx,
        }
    }
}

impl Payload {
    pub fn encode_into(&self, buf: &mut [u8]) -> std::result::Result<usize, Box<bincode::ErrorKind>> {
        let size = bincode::serialized_size(&self).unwrap() as usize;
        if let Err(e) = bincode::serialize_into(buf, &self) {
            return Err(e);
        }
        Ok(size)
    }

    pub fn decode(raw: &[u8]) -> std::result::Result<Payload, Box<bincode::ErrorKind>> {
        bincode::deserialize(&raw)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;

    #[test]
    fn encode_decode() -> Result<(), Box<dyn Error>> {
        let p_in = Payload::Ping {};
        let mut packet_buffer = [0_u8; PACKET_BUFFER_LEN];
        let size = p_in.encode_into(&mut packet_buffer).unwrap();
        let p_out = Payload::decode(&packet_buffer[0..size]).unwrap();
        assert_eq!(p_in, p_out);
        Ok(())
    }

    #[test]
    fn sign_head() -> Result<(), Box<dyn Error>> {
        let crypto = Crypto::new("hunter2");
        let account = crypto.pub_hex();
        let file_tree_hash = String::from("456");
        let file_tree_size = 1;
        let uploading_peer = String::from("1");
        let partial_centi_percent = 10_000;
        let signature = [1, 2, 3].to_vec();
        let nonce = 5_u64;
        let mut head = Head {
            account,
            file_tree_hash,
            file_tree_size,
            uploading_peer,
            partial_centi_percent,
            signature,
            nonce,
        };
        assert!(!head.verify(4)); // signature fail
        head.sign(&crypto);
        //assert!(!head.verify(6)); // nonce fail  TODO enable once nonce fixed
        assert!(head.verify(4));
        Ok(())
    }
}
