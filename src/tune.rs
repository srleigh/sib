/// This file has the main tunable parameters of the whole program

/// Network
/// -------

/// Size of chunks of data that will be transfered over network [bytes]
pub const CHUNK_SIZE: usize = 1024 * 16;

/// Special buffer used to send/receive network packets without
/// paying to reinitialize.  All payloads must be smaller than this
/// or they will be dropped.  Biggest payloads are normally chunk
/// transfers.
pub const PACKET_BUFFER_LEN: usize = CHUNK_SIZE * 2;

/// Number of chunk requests in flight before peer is considered congested
pub const NUM_REQUESTS_CONGESTED: u32 = 500;

/// Files will be concatenated together until they reach this size before encoding.
/// This reduces fractional overhead of storing many small files.
pub const MIN_ENCODING_BYTES: u64 = 1024 * 1024 * 8;

pub const MAX_UDP_QUEUE_LENGTH: usize = 32;


/// Encoding
/// --------

/// Number of data shards for RS Encoding
pub const DATA_SHARDS: usize = 4;

/// Number of parity shards for RS Encoding
pub const PARITY_SHARDS: usize = 4;

/// Number of total shards for RS Encoding
pub const NUM_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;

/// Only encode/decode shards of max this size.  Any larger shards will be encoded/decoded in multiple
/// steps to reduce RAM usage. [bytes]
pub const MAX_ENCODING_SHARD_SIZE: usize = 1024 * 8;

/// Max bytes of a file to encode/decode at once (to save RAM).
pub const MAX_ENCODING_SECTION_SIZE: usize = MAX_ENCODING_SHARD_SIZE * DATA_SHARDS;



/// Encryption
/// ----------

/// Encryption tag length
/// Not really tunabled because fixed by encryption algorithm, but other tunable params depend it
pub const TAG_LEN: usize = 16;

/// Encryption nonce length
/// Not really tunabled because fixed by encryption algorithm, but other tunable params depend it
pub const NONCE_LEN: usize = 12;

/// Maximum size of encrypted block of data
pub const ENCRYPTED_BLOCK_SIZE: usize = 1024 * 32;

/// Max amount of data to encrypt at once.
/// RAM usage during encryption/decryption will be about this many bytes.
pub const MAX_ENCRYPTION_BYTES: usize = ENCRYPTED_BLOCK_SIZE - TAG_LEN - NONCE_LEN;

