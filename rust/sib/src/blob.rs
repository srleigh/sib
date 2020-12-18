use crate::chunker::Chunker;
use crate::reed_solomon::RSEnoder;
use crate::util::sha256_hash;
use std::collections::HashMap;
use std::fs::{create_dir_all, read, remove_dir_all, write, File};
use std::path::{Path, PathBuf};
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

pub struct Blobs {
    blobs: HashMap<PathBuf, Blob>,
}

impl Blobs {
    pub fn new() -> Blobs {
        Blobs {
            blobs: HashMap::new(),
        }
    }

    /// Compress, encrypt, encode, and move to stage_path
    pub fn stage(&self, in_path: &Path, stage_path: &Path) -> (usize, Vec<String>) {
        let mut file_contents: Vec<u8> =
            read(in_path).expect("Failed to read path while staging blob");
        let size = file_contents.len();
        file_contents.extend(vec![0; size % 4]); // pad with 0 so chunks are all same size
        let rs_encoder = RSEnoder::new();
        let encoded_shards = rs_encoder.encode(&file_contents);
        let shard_hashes = encoded_shards
            .iter()
            .map(|x| {
                let hash = sha256_hash(x);
                let mut shard_path = PathBuf::from(stage_path);
                shard_path.push(&hash);
                write(&shard_path, x).expect("Failed to write shard to file");
                hash
            })
            .collect();
        (size, shard_hashes)
    }

    pub fn checkout(&self, sync_path: &Path, hash: String, size: usize,
                    shard_hashes: Vec<String>, out_paths: Vec<PathBuf>) {
        let mut store_path = PathBuf::from(sync_path);
        store_path.push(".sib/store");
        let rs_encoder = RSEnoder::new();
        let shards = shard_hashes.iter().map(|hash|{
            let mut shard_path = PathBuf::from(&store_path);
            shard_path.push(hash);
            read(shard_path).expect("Failed reading shard file")
        }).collect();
        let mut decoded_file = rs_encoder.decode(&shards);
        decoded_file.resize(size, 0);
        assert!(sha256_hash(&decoded_file) == hash, "Decoded file does not match encoded file");
        for p in out_paths{
            let mut out_path_absolute = PathBuf::from(sync_path);
            out_path_absolute.push(p);
            write(out_path_absolute, &decoded_file).expect("Failed to write decoded file");
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::error::Error;
    use std::fs::*;
    use std::result::Result;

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
        let p_in = Path::new("./temp_blobs_stage/test.txt");
        let p_stage = Path::new("./temp_blobs_stage");
        create_dir_all(p_in.parent().ok_or("")?)?;
        write(p_in, "testing123")?;
        let hash = b.stage(p_in, p_stage);
        println!("hash: {:?}", hash);
        remove_dir_all(p_in.parent().ok_or("")?)?;
        Ok(())
    }
}
