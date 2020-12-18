use crate::chunker::Chunker;
use crate::util::sha256_hash;
use std::fs::{create_dir_all, remove_dir_all, File, read};
use std::path::{Path, PathBuf};
use std::collections::HashMap;
extern crate hex;


pub struct Blob {
    path: PathBuf,
    chunk: Chunker,
    file: Option<File>,
}

impl Blob {
    pub fn new(path: &Path) -> Blob {
        Blob {
            path: PathBuf::from(path),
            chunk: Chunker::new(0),
            file: None,
        }
    }

    pub fn open(&mut self) {
        match File::open(&self.path) {
            Ok(f) => self.file = Some(f),
            Err(_) => panic!("Could not open blob file: {}", self.path.to_str().unwrap()),
        };
    }

    pub fn close(&mut self) {
        self.file = None;
    }
}

pub struct Blobs{
    blobs: HashMap<PathBuf, Blob>,
}

impl Blobs {
    pub fn new() -> Blobs {
        Blobs {blobs: HashMap::new()}
    }
    
    pub fn stage(&self, path: &Path) -> (String, usize, Vec<String>) {
        let mut file_contents: Vec<u8>= read(path).expect("Failed to read path while staging blob");
        let size = file_contents.len();
        let hash = sha256_hash(&file_contents);
        file_contents.extend(vec![0;size%4]);  // pad with 0 so chunks are all same size
        let chunk_hashes :Vec<String> = file_contents.chunks(4).map(|x| sha256_hash(&x)).collect();
        (hash, size, chunk_hashes)
    }
}


#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::result::Result;
    use std::fs::*;

    #[test]
    fn open_close() -> Result<(), Box<dyn Error>> {
        let p = Path::new("./temp_blob_open_close/test.txt");
        create_dir_all(p.parent().ok_or("")?)?;
        File::create(p).expect("");
        let mut b = Blob::new(&p);
        b.open();
        b.close();
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }

    #[test]
    fn stage() -> Result<(), Box<dyn Error>> {
        let b = Blobs::new();
        let p = Path::new("./temp_blobs_stage/test.txt");
        create_dir_all(p.parent().ok_or("")?)?;
        write(p, "testing123")?;
        let hash = b.stage(p);
        println!("hash: {:?}", hash);
        remove_dir_all(p.parent().ok_or("")?)?;
        Ok(())
    }
}
