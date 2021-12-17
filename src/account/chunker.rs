use crate::tune::CHUNK_SIZE;
use log::error;
use std::fs::{create_dir_all, read, File};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Maintains the transfer status of a file in chunks
///
/// Allows resuming downloads/uploads
pub struct Chunker {
    chunks: Vec<u8>,
    // Keep track of whether this shard's contents has been verified to match its hash.
    // Store this because it is expensive to compute.
    hash_verified: bool,
    path: PathBuf, // Path to chunk file
}

impl Chunker {
    pub fn new(size: usize, path: &Path) -> Chunker {
        let mut chunk_path = PathBuf::from(path);
        chunk_path.pop();
        chunk_path.push(Chunker::get_shard_file_name(path) + "_c");
        if chunk_path.exists() {
            Chunker::from_path(&chunk_path)
        } else {
            let _ = create_dir_all(path.parent().unwrap());
            Chunker {
                chunks: vec![0; Chunker::bytes_to_chunks(size)],
                hash_verified: false,
                path: PathBuf::from(chunk_path),
            }
        }
    }

    /// Extract shard file name from a path
    fn get_shard_file_name(path: &Path) -> String {
        let shard_file_name = path
            .file_name()
            .expect(&format!("No file found at chunk path {:?}", path))
            .to_str()
            .expect(&format!("Can't extract shard file name {:?}", path));
        let mut shard_file_name: String = shard_file_name.parse().expect("Could not convert blob name to string");
        while shard_file_name.ends_with("_c") {
            let _ = shard_file_name.split_off(shard_file_name.len() - 2);
        }
        shard_file_name
    }

    pub fn chunk_file_exists(path: &Path) -> bool {
        let mut chunk_path = PathBuf::from(path);
        chunk_path.pop();
        chunk_path.push(Chunker::get_shard_file_name(path) + "_c");
        return chunk_path.exists();
    }

    /// Load Chunker from file
    pub fn from_path(path: &Path) -> Chunker {
        let mut chunks: Vec<u8> = read(&path).expect("Could not read chunk file");
        let hash_verified;
        if let Some(last_byte) = chunks.pop() {
            hash_verified = last_byte > 0;
        } else {
            error!("Tried to load chunk file, but data was too short");
            hash_verified = false;
        }
        Chunker {
            chunks,
            hash_verified,
            path: PathBuf::from(path),
        }
    }

    /// How many chunks are required to store given number of bytes
    fn bytes_to_chunks(len_bytes: usize) -> usize {
        (len_bytes + CHUNK_SIZE - 1) / CHUNK_SIZE
    }

    pub fn set(&mut self, chunk_idx: u64) {
        self.chunks[chunk_idx as usize] = 1;
    }

    pub fn set_all(&mut self) {
        self.chunks = self.chunks.iter().map(|_| 1).collect();
    }

    pub fn reset(&mut self, chunk_idx: u64) {
        self.chunks[chunk_idx as usize] = 0;
    }

    pub fn get(&self, chunk_idx: u64) -> bool {
        self.chunks[chunk_idx as usize] == 1
    }

    pub fn is_hash_verified(&self) -> bool {
        return self.hash_verified;
    }

    pub fn set_hash_verified(&mut self) {
        self.hash_verified = true;
    }

    pub fn clear_hash_verified(&mut self) {
        self.hash_verified = false;
    }

    pub fn all_received(&self) -> bool {
        self.chunks.iter().filter(|x| (**x == 0)).count() == 0
    }

    pub fn fraction_chunks_received(&self) -> (u64, u64) {
        let received = self.chunks.iter().filter(|x| (**x != 0)).count() as u64;
        let total = self.get_size();
        (received, total)
    }

    pub fn get_size(&self) -> u64 {
        self.chunks.len() as u64
    }

    pub fn flush(&self) {
        let mut data_to_write = self.chunks.clone();
        if self.hash_verified {
            data_to_write.push(1_u8);
        } else {
            data_to_write.push(0_u8);
        }

        let mut f = match File::create(&self.path) {
            Ok(f) => f,
            Err(e) => {
                error!("Could not create chunk file.\nPath: {:?}\nError: {:?}", self.path, e);
                return;
            }
        };
        if let Err(e) = f.write_all(&data_to_write) {
            error!("Could not write chunk file.\nPath: {:?}\nError: {:?}", self.path, e);
            return;
        }
        if let Err(e) = f.sync_all() {
            error!("Could not sync chunk file.\nPath: {:?}\nError: {:?}", self.path, e);
            return;
        }
    }
}

impl Drop for Chunker {
    fn drop(&mut self) {
        self.flush();
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::util::*;
    use std::error::Error;
    use std::fs::*;

    #[test]
    fn get_set() -> Result<(), Box<dyn Error>> {
        init_logger();
        let p = Path::new("./test_chunker_get_set/1234");
        let _ = remove_dir_all(p.parent().unwrap());
        let mut c = Chunker::new(10 * CHUNK_SIZE, &p);
        assert!(!c.get(3), "Chunk was received when it should not have been");
        c.set(3);
        assert!(c.get(3));
        drop(c);
        remove_dir_all(p.parent().unwrap())?;
        Ok(())
    }
}
