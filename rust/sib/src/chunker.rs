use crate::util::CHUNK_SIZE;
use std::fs::{create_dir_all, read, remove_dir_all, write, File};
use std::path::{Path, PathBuf};

pub struct Chunker {
    chunks: Vec<u8>,
    path: PathBuf,
}

impl Chunker {
    pub fn new(size: usize, path: &Path) -> Chunker {
        if path.exists() {
            Chunker::from_path(path)
        } else {
            Chunker {
                chunks: vec![0; size],
                path: PathBuf::from(path),
            }
        }
    }

    pub fn from_path(path: &Path) -> Chunker {
        let chunks: Vec<u8> = read(&path).expect("Could not read chunk file");
        Chunker {
            chunks,
            path: PathBuf::from(path),
        }
    }

    pub fn set(&mut self, shard_size: u64, chunk_offset: u64) {
        let total_chunks = (CHUNK_SIZE as u64 - 1_u64 + shard_size) / CHUNK_SIZE as u64;
        self.chunks.resize(total_chunks as usize, 0);
        self.chunks[chunk_offset as usize] = 1;
    }

    pub fn reset(&mut self, chunk_offset: u64) {
        self.chunks[chunk_offset as usize] = 0;
    }

    pub fn get(&self, chunk_offset: u64) -> bool {
        self.chunks[chunk_offset as usize] == 1
    }

    pub fn flush(&self) {
        write(&self.path, &self.chunks).expect("Could not write chunk file");
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::create_dir_all;

    #[test]
    fn get_set() -> Result<(), Box<dyn Error>> {
        let p = Path::new("./temp_chunker_get_set");
        let mut c = Chunker::new(5, &p);
        assert!(!c.get(3));
        c.set(1024, 3);
        assert!(c.get(3));
        Ok(())
    }
}
