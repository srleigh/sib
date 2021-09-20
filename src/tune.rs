/// This file has the main tunable parameters of the whole program

/// --- General ---
pub const MEGA_BYTE: usize = 1024 * 1024;

/// --- Network ---

/// Size of chunks of data that will be transfered over network [bytes]
pub const CHUNK_SIZE: usize = 1024 * 16;

/// Special buffer used to send/receive network packets without
/// paying to reinitialize.  All payloads must be smaller than this
/// or they will be dropped.  Biggest payloads are normally chunk
/// transfers.
pub const PACKET_BUFFER_LEN: usize = CHUNK_SIZE * 2;

/// Number of chunk requests in flight before peer is considered congested
pub const NUM_REQUESTS_CONGESTED: u32 = 500;

pub const MAX_UDP_QUEUE_LENGTH: usize = 32;

/// Mimimum amount of new data we should use for a partial head
/// Used while staging.  Smaller value can reduce then extra HD space
/// needed for an upload.  Larger value means fewer partial heads
/// need to be transfered to reduce latency issues.
pub const MIN_PARTIAL_HEAD_SIZE: u64 = (MEGA_BYTE * 128) as u64;

/// --- Encoding ---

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

/// Files will be concatenated together until they reach this size before encoding.
/// This reduces fractional overhead of storing many small files.
pub const MIN_ENCODING_BYTES: u64 = (MEGA_BYTE * 8) as u64;

/// --- Local Files ---

/// Size of file read/write buffers
/// Especially important for HDDs to avoid excessive seeking.
/// Can have big impact on RAM because encoding uses threads * shards number of file buffers which
/// is (12 * 8) on my machine.
pub const FILE_BUFFER_SIZE: usize = MEGA_BYTE * 4;
