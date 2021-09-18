use blake2::{Blake2b, Digest};
use data_encoding::BASE32_NOPAD;
use std::io::{Read, BufReader};
use std::fs::File;


/// Compute a cryptgraphic hash of a file
///
/// Very low RAM usage because file is streamed
/// Currently uses Blake2
pub fn hash_file(file: &File) -> String {
    let mut input = BufReader::new(file);
    let mut hasher = Blake2b::new();
    let mut buf = [0_u8; 1024];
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

pub fn hash_slice(data: &[u8]) -> String {
    let mut hasher = Blake2b::new();
    hasher.update(data);
    let result_arr = hasher.finalize();
    BASE32_NOPAD.encode(&result_arr[..])
}

pub fn hash_strings(strs: &Vec<String>) -> String {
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
pub struct HashingFileWriter<'a> {
    file: &'a File,
    hasher: Blake2b,
}

impl std::io::Write for HashingFileWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.file.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
