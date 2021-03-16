use crate::tune::CHUNK_SIZE;
use log::{debug, error, info, trace, warn};
use std::fs::{create_dir_all, read, remove_dir_all, write, File};
use std::path::{Path, PathBuf};

pub struct Chunker {
    chunks: Vec<u8>,
    path: PathBuf,
}

impl Chunker {
    pub fn new(size: usize, path: &Path) -> Chunker {
        let mut chunk_path = PathBuf::from(path);
        chunk_path.pop();
        chunk_path.push(Chunker::get_blob_file_name(path) + "_c");
        if chunk_path.exists() {
            Chunker::from_path(&chunk_path)
        } else {
            let _ = create_dir_all(path.parent().unwrap());
            Chunker {
                chunks: vec![0; Chunker::bytes_to_chunks(size)],
                path: PathBuf::from(chunk_path),
            }
        }
    }

    pub fn get_blob_file_name(path: &Path) -> String {
        let blob_file_name = path
            .file_name()
            .expect(&format!("No file found at chunk path {:?}", path))
            .to_str()
            .expect(&format!("Can't extract blob file name {:?}", path));
        let mut blob_file_name: String = blob_file_name.parse().expect("Could not convert blob name to string");
        while blob_file_name.ends_with("_c") {
            let _ = blob_file_name.split_off(blob_file_name.len() - 2);
        }
        blob_file_name
    }

    pub fn chunk_file_exists(path: &Path) -> bool {
        let mut chunk_path = PathBuf::from(path);
        chunk_path.pop();
        chunk_path.push(Chunker::get_blob_file_name(path) + "_c");
        return chunk_path.exists();
    }

    pub fn from_path(path: &Path) -> Chunker {
        let chunks: Vec<u8> = read(&path).expect("Could not read chunk file");
        Chunker {
            chunks,
            path: PathBuf::from(path),
        }
    }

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
        match write(&self.path, &self.chunks) {
            Err(e) => {
                error!("{:?}Could not write chunk file {:?}", e, self.path)
            }
            _ => {}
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
    use std::fs::create_dir_all;

    #[test]
    fn get_set() -> Result<(), Box<dyn Error>> {
        init_logger();
        let p = Path::new("./test_chunker_get_set/1234");
        let _ = remove_dir_all(p.parent().unwrap());
        let mut c = Chunker::new(10*CHUNK_SIZE, &p);
        assert!(!c.get(3), "Chunk was received when it should not have been");
        c.set(3);
        assert!(c.get(3));
        drop(c);
        remove_dir_all(p.parent().unwrap())?;
        Ok(())
    }
}
