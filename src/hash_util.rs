use blake2::{Blake2b, Digest};
use data_encoding::BASE32_NOPAD;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read};

pub type Hash = String; // General hash

/// Compute a cryptgraphic hash of a file
///
/// Very low RAM usage because file is streamed.
/// Currently uses Blake2.
pub fn hash_file(file: &File) -> Hash {
    let mut input = BufReader::with_capacity(crate::tune::FILE_BUFFER_SIZE, file);
    let mut hasher = Blake2b::new();
    let mut buf = [0_u8; 1024 * 4];
    loop {
        let bytes_read = input.read(&mut buf).unwrap();
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buf[0..bytes_read]);
    }
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

pub fn hash_slice(data: &[u8]) -> Hash {
    let mut hasher = Blake2b::new();
    hasher.update(data);
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

pub fn hash_strings(strs: &Vec<String>) -> Hash {
    let mut hasher = Blake2b::new();
    for s in strs {
        hasher.update(s);
    }
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

/// Compute a hash while writing to a file
///
/// Can save one disk access (no need to re-read whole file to compute hash)
pub struct HashingFileWriter {
    buf_writer: BufWriter<File>,
    hasher: Blake2b,
}

impl HashingFileWriter {
    pub fn new(file: File) -> HashingFileWriter {
        let buf_writer = BufWriter::with_capacity(crate::tune::FILE_BUFFER_SIZE, file);
        HashingFileWriter {
            buf_writer,
            hasher: Blake2b::new(),
        }
    }

    pub fn finalize_hash(self) -> Hash {
        let hash_arr = self.hasher.finalize();
        BASE32_NOPAD.encode(&hash_arr[..])
    }
}

impl std::io::Write for HashingFileWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.hasher.update(buf);
        self.buf_writer.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.buf_writer.flush()
    }
}
